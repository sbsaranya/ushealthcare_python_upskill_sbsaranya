"""Spark smoke test for us-healthcare-de (run from the project root).

    python tools/spark_smoke_test.py

1. Starts a local SparkSession.
2. Reads today's exported plan.parquet and prints ONLY its schema and row count (no data values).
3. Writes a tiny made-up DataFrame (no real data) to data/tmp/spark_smoke/ and reads it back.
   Step 3 is the one that needs winutils.exe on Windows.
"""
import os
import sys
from datetime import date
from pathlib import Path

from pyspark.sql import SparkSession

ROOT = Path(__file__).resolve().parents[1]
PLAN = ROOT / "data" / "export" / "payer" / "plan" / f"export_date={date.today():%Y-%m-%d}" / "plan.parquet"
OUT = ROOT / "data" / "tmp" / "spark_smoke"

os.environ["PYSPARK_PYTHON"] = sys.executable   # use this project's Python for workers (see iceberg-setup)
spark = (SparkSession.builder
         .appName("smoke-test")
         .master("local[2]")
         .config("spark.ui.enabled", "false")
         .config("spark.sql.session.timeZone", "UTC")
         .getOrCreate())
spark.sparkContext.setLogLevel("ERROR")
print(f"STEP 1 OK  Spark {spark.version} started")

try:
    if not PLAN.exists():
        print(f"STEP 2 SKIP  {PLAN.relative_to(ROOT).as_posix()} not found (run the exporter first)")
    else:
        df = spark.read.parquet(PLAN.as_posix())
        df.printSchema()
        print(f"STEP 2 OK  read plan.parquet: {df.count()} rows, {len(df.columns)} columns")

    test = spark.createDataFrame([(1, "alpha"), (2, "beta"), (3, "gamma")], "id INT, label STRING")
    test.write.mode("overwrite").parquet(OUT.as_posix())
    back = spark.read.parquet(OUT.as_posix()).count()
    print(f"STEP 3 OK  wrote and read back {back} test rows in {OUT.relative_to(ROOT).as_posix()}")
    print("SMOKE TEST: PASS")
    code = 0
except Exception as exc:
    first_line = str(exc).strip().splitlines()[0] if str(exc).strip() else type(exc).__name__
    print(f"SMOKE TEST: FAIL  {type(exc).__name__}: {first_line[:300]}")
    code = 1
finally:
    spark.stop()
sys.exit(code)
