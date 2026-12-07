"""Writing to Silver with Delta MERGE.

SCD Type 1 = keep only the latest version of each row (history is overwritten).
SCD Type 2 = keep every version, each with the time range it was true for.

Both are IDEMPOTENT: running the same batch twice gives the same table. That is
what makes retries and the look-back window safe.
"""
from delta.tables import DeltaTable
from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F

from .transforms import latest_per_key


def _key_condition(keys, extra=()):
    return " AND ".join(f"t.{k} = s.{k}" for k in list(keys) + list(extra))


# ------------------------------------------------------------------- SCD 1
def scd1_frame(batch: DataFrame, keys: list) -> DataFrame:
    """What SCD1 writes: the newest row per key, stamped with the load time."""
    return latest_per_key(batch, keys).withColumn("_silver_loaded_at", F.current_timestamp())


def merge_scd1(spark, path: str, batch: DataFrame, keys: list) -> None:
    """Upsert: update a key if the incoming row is NEWER, insert it if it's new.

    The `s.updated_at > t.updated_at` condition means an old or repeated row can
    never overwrite a newer one, so the merge is safe to re-run.
    """
    (DeltaTable.forPath(spark, path).alias("t")
        .merge(scd1_frame(batch, keys).alias("s"), _key_condition(keys))
        .whenMatchedUpdateAll(condition="s.updated_at > t.updated_at")
        .whenNotMatchedInsertAll()
        .execute())


# ------------------------------------------------------------------- SCD 2
def scd2_frame(batch: DataFrame, existing: DataFrame, cfg: dict) -> DataFrame:
    """Rebuild the version history of every key that appears in this batch.

    batch     cleaned landing rows (may hold SEVERAL changes per key)
    existing  current Silver rows (or None on the first run)

    Steps, per key:
      1. every version = existing Silver versions + new landing rows
      2. sort by time; drop a new row if the tracked columns did not change
      3. valid_to = the next version's valid_from; the last one is current
    """
    keys, track, sk = cfg["keys"], cfg["track"], cfg["sk"]
    data_cols = [c for c in cfg["columns"] if c != "updated_at"]

    new = (batch.select(*data_cols, F.col("updated_at").alias("valid_from"))
                .dropDuplicates(keys + ["valid_from"])
                .withColumn("_existing", F.lit(False)))
    versions = new
    if existing is not None:
        touched = new.select(*keys).distinct()
        old = (existing.join(touched, keys, "left_semi")
                       .select(*data_cols, "valid_from")
                       .withColumn("_existing", F.lit(True)))
        versions = old.unionByName(new)
        # The look-back re-reads rows already in Silver: keep the existing copy.
        same = Window.partitionBy(*keys, "valid_from").orderBy(F.col("_existing").desc())
        versions = versions.withColumn("_rn", F.row_number().over(same)).filter("_rn = 1").drop("_rn")

    by_time = Window.partitionBy(*keys).orderBy("valid_from")
    # One hash of the tracked columns makes "did anything change?" one comparison.
    # coalesce: NULL would otherwise vanish from concat_ws and hide a change.
    attr_hash = F.sha2(F.concat_ws("||", *[F.coalesce(F.col(c).cast("string"), F.lit("<null>"))
                                          for c in track]), 256)
    versions = (versions.withColumn("_hash", attr_hash)
                        .withColumn("_prev_hash", F.lag("_hash").over(by_time))
                        # Existing versions always stay (MERGE never deletes them).
                        .filter(F.col("_existing") | F.col("_prev_hash").isNull()
                                | (F.col("_hash") != F.col("_prev_hash"))))

    return (versions
            .withColumn("valid_to", F.lead("valid_from").over(by_time))
            .withColumn("is_current", F.col("valid_to").isNull())
            # Surrogate key: one id per VERSION. Deterministic (hash of key + time),
            # so re-running produces the same id. Gold facts will point at this.
            .withColumn(sk, F.xxhash64(*keys, "valid_from"))
            .withColumn("_silver_loaded_at", F.current_timestamp())
            .select(sk, *data_cols, "valid_from", "valid_to", "is_current", "_silver_loaded_at"))


def merge_scd2(spark, path: str, batch: DataFrame, cfg: dict) -> None:
    """MERGE the rebuilt history on (key, valid_from):
    - a version that already exists only gets its valid_to / is_current updated
      (this is how the old "current" row gets closed)
    - a version that doesn't exist yet is inserted
    """
    target = DeltaTable.forPath(spark, path)
    staged = scd2_frame(batch, target.toDF(), cfg)
    (target.alias("t")
        .merge(staged.alias("s"), _key_condition(cfg["keys"], ["valid_from"]))
        .whenMatchedUpdate(
            condition="NOT (t.valid_to <=> s.valid_to)",       # <=> is NULL-safe equals
            set={"valid_to": "s.valid_to", "is_current": "s.is_current",
                 "_silver_loaded_at": "s._silver_loaded_at"})
        .whenNotMatchedInsertAll()
        .execute())
