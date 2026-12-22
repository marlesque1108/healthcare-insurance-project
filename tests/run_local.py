"""Run the Databricks notebooks locally with PySpark 3.5 to test the logic and produce the answer key.

The notebooks run unchanged, cell by cell. `%run ./_common` is replaced by a local stand-in with the same
helpers, backed by in-memory Spark tables instead of Unity Catalog and ADLS, so no Azure is needed.

Usage (PySpark 3.5 + Java 8/11/17):
    python tests/run_local.py <landing_dir> <work_dir> [notebook ...]
"""
import os
import shutil
import sys
import time
from pathlib import Path

INGEST_DATE = "2026-01-31"
ROOT = Path(__file__).resolve().parents[1]


class Widgets:
    def __init__(self, values):
        self.values = dict(values)

    def text(self, name, default="", label=None):
        self.values.setdefault(name, default)

    def get(self, name):
        return self.values[name]


class FS:
    def ls(self, path):
        class Item:
            def __init__(self, name):
                self.name = name
        return [Item(n + "/") for n in sorted(os.listdir(path)) if os.path.isdir(os.path.join(path, n))]


class DBUtils:
    def __init__(self, values):
        self.widgets, self.fs = Widgets(values), FS()


LOCAL_COMMON = r'''
from pyspark.sql import functions as F, DataFrame, Window
dbutils.widgets.text("storage_account", "")
dbutils.widgets.text("catalog", "hip")
dbutils.widgets.text("ingest_date", "")
ACCT = dbutils.widgets.get("storage_account"); CATALOG = dbutils.widgets.get("catalog")
assert ACCT, "Set the storage_account widget (see outputs.json)"

def lake(container): return f"{LAKE_ROOT}/{container}"
def tbl(schema, name): return f"{schema}__{name}"
def latest_partition(source):
    return max(p.name.rstrip("/").split("=")[1] for p in dbutils.fs.ls(f"{lake('bronze')}/{source}") if p.name.startswith("ingest_date="))
INGEST_DATE = dbutils.widgets.get("ingest_date") or latest_partition("claims")

def read_bronze(source, file):
    path = f"{lake('bronze')}/{source}/ingest_date={INGEST_DATE}/{file}"
    return (spark.read.option("header", True).option("escape", '"').csv(path)
            .withColumn("_ingest_date", F.lit(INGEST_DATE).cast("date"))
            .withColumn("_source_file", F.col("_metadata.file_path")))

def _store(df, name):
    df = df.localCheckpoint(eager=True)
    df.createOrReplaceTempView(name)
    STORE[name] = df

def write_table(df, schema, name):
    _store(df, tbl(schema, name))

def merge_table(df, schema, name, keys):
    df = df.withColumn("_updated_ts", F.current_timestamp())
    t = tbl(schema, name)
    if t in STORE:
        old = STORE[t]
        df = old.join(df.select(*keys), keys, "left_anti").unionByName(df)
    _store(df, t)

def apply_dq(name, df, rules):
    df = df.cache()
    total = df.count()
    results = [(rule, df.filter(f"NOT coalesce({expr}, false)").count()) for rule, expr in rules.items()]
    DQ.extend((INGEST_DATE, name, r, f, total) for r, f in results)
    values = ", ".join(f"('{d}', '{t}', '{r}', {f}L, {n}L)" for d, t, r, f, n in DQ)   # no Python worker needed
    spark.sql(f"SELECT * FROM VALUES {values} AS dq(ingest_date, table_name, rule, failed_rows, total_rows)") \
         .createOrReplaceTempView(tbl("ops", "dq_results"))
    passed = " AND ".join(f"coalesce({e}, false)" for e in rules.values())
    print(f"{name}: {total} rows, failures {dict(results)}")
    return df.filter(passed)
'''


def run_notebook(path, g):
    src = Path(path).read_text(encoding="utf-8")
    cells = src.split("# COMMAND ----------")
    for i, cell in enumerate(cells):
        if "# MAGIC %run ./_common" in cell:
            exec(compile(LOCAL_COMMON, "_common(local)", "exec"), g)
            continue
        code = "\n".join(l for l in cell.splitlines() if not l.startswith("# MAGIC"))
        if code.strip():
            exec(compile(code, f"{Path(path).name}[cell {i}]", "exec"), g)


def main():
    landing, work = Path(sys.argv[1]), Path(sys.argv[2])
    notebooks = sys.argv[3:] or ["01_bronze_to_silver.py", "02_silver_to_gold.py"]
    bronze = work / "bronze"
    if not bronze.exists():                       # simulate Data Factory: landing/<source> -> bronze/<source>/ingest_date=
        for src in landing.iterdir():
            shutil.copytree(src, bronze / src.name / f"ingest_date={INGEST_DATE}")
    os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
    if os.name == "nt" and not os.environ.get("HADOOP_HOME"):   # reads only; no native Hadoop needed
        (work / "hadoop" / "bin").mkdir(parents=True, exist_ok=True)
        os.environ["HADOOP_HOME"] = str(work / "hadoop")
    from pyspark.sql import SparkSession
    spark = (SparkSession.builder.master("local[1]").appName("hip-local")
             .config("spark.driver.memory", os.environ.get("HIP_DRIVER_MEMORY", "450m"))
             .config("spark.driver.extraJavaOptions", "-XX:ReservedCodeCacheSize=48m -XX:MaxMetaspaceSize=192m -Xss512k -XX:+UseSerialGC -XX:TieredStopAtLevel=1 -XX:CICompilerCount=1")
             .config("spark.sql.shuffle.partitions", "2")
             .config("spark.sql.execution.arrow.pyspark.enabled", "true")      # pandas <-> Spark without Python workers
             .config("spark.sql.execution.arrow.pyspark.fallback.enabled", "false")
             .config("spark.ui.enabled", "false").config("spark.sql.session.timeZone", "UTC")
             .config("spark.local.dir", str(work / "tmp")).getOrCreate())
    spark.sparkContext.setLogLevel("ERROR")

    # Windows-only: Spark's whole-file text reader needs native Hadoop. Read small files in Python instead.
    from pyspark.sql.readwriter import DataFrameReader
    _orig_text = DataFrameReader.text

    def _text(self, paths, wholetext=False, **kw):
        if not (wholetext and os.name == "nt"):
            return _orig_text(self, paths, wholetext=wholetext, **kw)

        class Row:
            def __init__(self, value):
                self.value = value

        class Rows:
            def __init__(self, rows):
                self.rows = rows

            def collect(self):
                return self.rows
        folder = Path(paths)
        return Rows([Row(f.read_text(encoding="utf-8")) for f in sorted(folder.iterdir()) if f.is_file()])
    DataFrameReader.text = _text

    def display(df, n=60):
        df.show(n, truncate=False)

    g = dict(spark=spark, dbutils=DBUtils({"storage_account": "localtest", "catalog": "hip"}), display=display,
             LAKE_ROOT=str(work).replace("\\", "/"), STORE={}, DQ=[], __name__="__notebook__")
    for nb in notebooks:
        t = time.time()
        print(f"\n=================== {nb}")
        run_notebook(ROOT / "databricks" / nb, g)
        print(f"=================== {nb} finished in {time.time() - t:.0f}s")
    return g


if __name__ == "__main__":
    main()
