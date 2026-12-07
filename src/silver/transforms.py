"""Cleaning + typing: turns raw landing rows into well-typed Silver rows.

Everything here is driven by one table's entry in config/silver.yml.
"""
from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F

# Named cleaning rules that a column can ask for in silver.yml (rules: {col: name}).
# Each takes a Column and returns a Column.
RULES = {
    "lower": lambda c: F.lower(c),
    "upper": lambda c: F.upper(c),
    # Olist zip prefixes are 5-digit codes like "01310". Loading the CSV into an
    # INTEGER column dropped the leading zero (01310 -> 1310). Put it back.
    "zip5": lambda c: F.lpad(c.cast("string"), 5, "0"),
}


def clean(df: DataFrame, cfg: dict) -> DataFrame:
    """rename -> cast to the explicit schema -> trim strings -> column rules."""
    for old, new in cfg.get("rename", {}).items():
        df = df.withColumnRenamed(old, new)

    out = []
    for name, dtype in cfg["columns"].items():
        col = F.col(name).cast(dtype)
        if dtype == "string":
            col = F.trim(col)
            col = F.when(col == "", None).otherwise(col)     # '' means "no value"
        rule = cfg.get("rules", {}).get(name)
        if rule:
            col = RULES[rule](col)
        out.append(col.alias(name))
    # Selecting exactly the configured columns = the explicit schema. A new
    # column appearing in the source does not leak into Silver by accident.
    return df.select(*out)


def drop_null_keys(df: DataFrame, keys: list) -> DataFrame:
    """A row without its primary key can't be merged; drop it."""
    cond = F.lit(True)
    for k in keys:
        cond = cond & F.col(k).isNotNull()
    return df.filter(cond)


def latest_per_key(df: DataFrame, keys: list) -> DataFrame:
    """De-duplicate: keep only the newest version (highest updated_at) of each key.

    Landing is append-only, so an order that went created -> approved -> shipped
    appears 3 times. row_number() over each key, newest first, keeps row 1.
    """
    w = Window.partitionBy(*keys).orderBy(F.col("updated_at").desc())
    return df.withColumn("_rn", F.row_number().over(w)).filter("_rn = 1").drop("_rn")
