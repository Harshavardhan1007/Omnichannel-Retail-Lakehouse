"""Landing -> Silver: clean, type, de-duplicate and (for dimensions) keep history.

For each table in config/silver.yml:
  1. read landing rows changed since the last Silver watermark (minus a look-back)
  2. clean: rename, cast to the explicit schema, trim, fix values, drop null keys
  3. write to s3://<bucket>/silver/oltp/<entity>/ :
       first run / --full-refresh -> overwrite the table from all landing data
       later runs                 -> Delta MERGE (SCD1 upsert or SCD2 history)
  4. log the run + new watermark in ops.silver_runs

Run it:
    python -m src.silver.run_silver --table orders
    python -m src.silver.run_silver --table all
    python -m src.silver.run_silver --table customers --full-refresh
"""
import argparse
import os
import uuid

import yaml
from delta.tables import DeltaTable
from dotenv import load_dotenv
from pyspark.sql import functions as F

from ..ingestion.spark_session import get_spark
from . import runlog
from .scd import merge_scd1, merge_scd2, scd1_frame, scd2_frame
from .transforms import clean, drop_null_keys


def load_config():
    with open("config/silver.yml") as f:
        return yaml.safe_load(f)


def last_commit_metrics(spark, path):
    """Delta records what every write did; read the latest commit's numbers."""
    m = DeltaTable.forPath(spark, path).history(1).collect()[0]["operationMetrics"]
    if "numTargetRowsInserted" in m:                         # a MERGE
        return int(m["numTargetRowsInserted"]), int(m["numTargetRowsUpdated"])
    return int(m.get("numOutputRows", 0)), 0                 # an overwrite


def process(spark, cfg, bucket, lookback_minutes, full_refresh):
    entity, keys = cfg["entity"], cfg["keys"]
    run_id = str(uuid.uuid4())
    landing = f"s3a://{bucket}/landing/oltp/{entity}/"
    silver = f"s3a://{bucket}/silver/oltp/{entity}/"

    exists = DeltaTable.isDeltaTable(spark, silver)
    mode = "merge" if (exists and not full_refresh) else "full_refresh"
    watermark, last_version = runlog.get_state(entity) if mode == "merge" else (None, None)

    # Cheap check first: every write to a Delta table creates a new version.
    # Same version as last time = landing has not changed = skip the read.
    landing_version = DeltaTable.forPath(spark, landing).history(1).collect()[0]["version"]
    if mode == "merge" and landing_version == last_version:
        runlog.record(entity, run_id, "SUCCESS", mode, 0, 0, 0, watermark, landing_version)
        print(f"{entity}: landing unchanged (version {landing_version}), skipped")
        return

    raw = spark.read.format("delta").load(landing)
    if watermark is not None:
        # Re-read a little overlap; MERGE is idempotent so duplicates are harmless.
        since = F.lit(watermark) - F.expr(f"INTERVAL {lookback_minutes} MINUTES")
        raw = raw.filter(F.col("updated_at") > since)

    cleaned = clean(raw, cfg).cache()
    batch = drop_null_keys(cleaned, keys).cache()
    rows = batch.count()
    dropped = cleaned.count() - rows
    print(f"{entity}: {mode}, since={watermark}, {rows:,} landing rows"
          + (f", {dropped:,} dropped (null key)" if dropped else ""))

    if rows == 0:
        runlog.record(entity, run_id, "SUCCESS", mode, 0, 0, 0, watermark, landing_version)
        print("  nothing new")
        return

    batch_max = batch.agg(F.max("updated_at")).collect()[0][0]
    new_wm = max(batch_max, watermark) if watermark else batch_max

    scd2 = cfg.get("scd") == 2
    if mode == "merge":
        if scd2:
            merge_scd2(spark, silver, batch, cfg)
        else:
            merge_scd1(spark, silver, batch, keys)
    else:
        out = scd2_frame(batch, None, cfg) if scd2 else scd1_frame(batch, keys)
        (out.write.format("delta").mode("overwrite")
            .option("overwriteSchema", "true").save(silver))

    inserted, updated = last_commit_metrics(spark, silver)
    batch.unpersist()
    cleaned.unpersist()
    runlog.record(entity, run_id, "SUCCESS", mode, rows, inserted, updated, new_wm, landing_version)
    print(f"  ✅ inserted {inserted:,}, updated {updated:,}; watermark now {new_wm}")


def main():
    load_dotenv()
    p = argparse.ArgumentParser(description="Build the Silver layer from landing.")
    p.add_argument("--table", required=True, help="an entity from silver.yml, or 'all'")
    p.add_argument("--full-refresh", action="store_true",
                   help="rebuild the table(s) from ALL landing data (overwrite)")
    args = p.parse_args()

    conf = load_config()
    tables = conf["tables"]
    if args.table != "all":
        tables = [t for t in tables if t["entity"] == args.table]
        if not tables:
            raise SystemExit(f"'{args.table}' is not in config/silver.yml")

    runlog.ensure_table()
    bucket = os.environ["S3_LAKE_BUCKET"]
    lookback = conf["settings"]["lookback_minutes"]
    spark = get_spark(app_name=f"silver-{args.table}")

    failed = []
    for cfg in tables:
        try:
            process(spark, cfg, bucket, lookback, args.full_refresh)
        except Exception as e:      # log it, carry on with the other tables
            runlog.record(cfg["entity"], str(uuid.uuid4()), "FAILED", error=str(e)[:2000])
            print(f"  ❌ {cfg['entity']} failed: {e}")
            failed.append(cfg["entity"])
    spark.stop()

    if failed:
        # Non-zero exit -> Airflow marks the task failed (and retries it).
        raise SystemExit(f"Silver failed for: {', '.join(failed)}")
    print(f"\n✅ Silver done: {len(tables)} table(s).")


if __name__ == "__main__":
    main()
