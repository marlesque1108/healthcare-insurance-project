# Databricks notebook source
# MAGIC %md
# MAGIC # _common - shared settings and helpers
# MAGIC Loaded by the other notebooks with `%run ./_common`. Keep it in the same folder.
# MAGIC * widgets: `storage_account` (from outputs.json), `catalog` (default `hip`), `ingest_date` (empty = latest)
# MAGIC * `lake()`, `tbl()`: paths and three-part table names
# MAGIC * `read_bronze()`, `write_table()`, `merge_table()`, `apply_dq()`: the only places that touch storage

# COMMAND ----------
from pyspark.sql import functions as F, DataFrame, Window
from delta.tables import DeltaTable

dbutils.widgets.text("storage_account", "")
dbutils.widgets.text("catalog", "hip")
dbutils.widgets.text("ingest_date", "")

ACCT = dbutils.widgets.get("storage_account")
CATALOG = dbutils.widgets.get("catalog")
assert ACCT, "Set the storage_account widget (see outputs.json)"

# Synapse serverless SQL cannot read Delta tables that use deletion vectors
spark.conf.set("spark.databricks.delta.properties.defaults.enableDeletionVectors", "false")


def lake(container: str) -> str:
    return f"abfss://{container}@{ACCT}.dfs.core.windows.net"


def tbl(schema: str, name: str) -> str:
    return f"{CATALOG}.{schema}.{name}"


def latest_partition(source: str) -> str:
    parts = [p.name.rstrip("/").split("=")[1] for p in dbutils.fs.ls(f"{lake('bronze')}/{source}/")
             if p.name.startswith("ingest_date=")]
    return max(parts)


INGEST_DATE = dbutils.widgets.get("ingest_date") or latest_partition("claims")


def read_bronze(source: str, file: str) -> DataFrame:
    """One CSV from today's (or the chosen) bronze partition, all columns as strings, plus lineage columns."""
    path = f"{lake('bronze')}/{source}/ingest_date={INGEST_DATE}/{file}"
    return (spark.read.option("header", True).option("escape", '"').csv(path)
            .withColumn("_ingest_date", F.lit(INGEST_DATE).cast("date"))
            .withColumn("_source_file", F.col("_metadata.file_path")))


def _zone(schema: str) -> str:
    return "gold" if schema == "gold" else "silver"


def write_table(df: DataFrame, schema: str, name: str):
    """Full refresh of an external Delta table (reference data, derived and gold tables)."""
    (df.write.format("delta").mode("overwrite").option("overwriteSchema", "true")
       .option("path", f"{lake(_zone(schema))}/{name}").saveAsTable(tbl(schema, name)))


def merge_table(df: DataFrame, schema: str, name: str, keys: list):
    """Idempotent upsert on business keys: re-running a day never creates duplicates."""
    df = df.withColumn("_updated_ts", F.current_timestamp())
    if not spark.catalog.tableExists(tbl(schema, name)):
        df.write.format("delta").option("path", f"{lake(_zone(schema))}/{name}").saveAsTable(tbl(schema, name))
        return
    cond = " AND ".join(f"t.{k} = s.{k}" for k in keys)
    (DeltaTable.forName(spark, tbl(schema, name)).alias("t").merge(df.alias("s"), cond)
        .whenMatchedUpdateAll().whenNotMatchedInsertAll().execute())


spark.sql(f"""CREATE TABLE IF NOT EXISTS {tbl('ops', 'dq_results')} (
    run_ts TIMESTAMP, ingest_date DATE, table_name STRING, rule STRING, failed_rows BIGINT, total_rows BIGINT)""")


def apply_dq(name: str, df: DataFrame, rules: dict) -> DataFrame:
    """Evaluate SQL rules, log one row per rule to ops.dq_results, quarantine failures, return passing rows."""
    df = df.cache()
    total = df.count()
    results = [(rule, df.filter(f"NOT coalesce({expr}, false)").count()) for rule, expr in rules.items()]
    (spark.createDataFrame(results, "rule string, failed_rows long")
        .select(F.current_timestamp().alias("run_ts"), F.lit(INGEST_DATE).cast("date").alias("ingest_date"),
                F.lit(name).alias("table_name"), "rule", "failed_rows", F.lit(total).cast("long").alias("total_rows"))
        .write.mode("append").saveAsTable(tbl("ops", "dq_results")))
    passed = " AND ".join(f"coalesce({e}, false)" for e in rules.values())
    bad = df.filter(f"NOT ({passed})")
    if bad.limit(1).count():
        bad.write.mode("append").format("delta").save(f"{lake('silver')}/_quarantine/{name}")
    print(f"{name}: {total} rows, failures {dict(results)}")
    return df.filter(passed)


print(f"catalog={CATALOG}  storage_account={ACCT}  ingest_date={INGEST_DATE}")
