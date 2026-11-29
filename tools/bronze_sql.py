"""Query the local Bronze layer with Spark SQL - for looking at the data on YOUR machine only.

Every Bronze dataset is registered as a temporary view with its own name (account, plan, member, ...).

    python tools/bronze_sql.py "SELECT * FROM plan"
    python tools/bronze_sql.py "SELECT BENEFIT_PLAN_ID, PLAN_NAME, DEDUCTIBLE_INDIVIDUAL_AMT FROM plan"
    python tools/bronze_sql.py "SELECT export_date, COUNT(*) AS n FROM member_enrollment GROUP BY export_date"
    python tools/bronze_sql.py "DESCRIBE plan"
    python tools/bronze_sql.py "SHOW TABLES"
    python tools/bronze_sql.py "SELECT * FROM member" --rows 50

The output contains real (unmasked) values. Do not paste it into chats, tickets, GitHub or LinkedIn.
Only SELECT, DESCRIBE and SHOW statements are allowed; nothing is written.
"""
import argparse
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src" / "common"))

from spark_session import get_spark, load_pipeline_config, resolve_path  # noqa: E402

ALLOWED = ("select", "with", "describe", "desc", "show")

parser = argparse.ArgumentParser(description="Run a read-only Spark SQL query over the local Bronze layer.")
parser.add_argument("sql", help='query in double quotes, e.g. "SELECT * FROM plan"')
parser.add_argument("--rows", type=int, default=20, help="rows to show (default 20)")
args = parser.parse_args()

if not args.sql.strip().lower().startswith(ALLOWED):
    sys.exit("Only SELECT, WITH, DESCRIBE and SHOW are allowed.")

cfg = load_pipeline_config()
bronze = Path(resolve_path(f"{cfg['paths']['lake_root']}/bronze"))
spark = get_spark("bronze-sql", cfg)
try:
    names = sorted(p.name for p in bronze.iterdir() if p.is_dir() and not p.name.startswith(("_", ".")))
    for name in names:
        spark.read.option("mergeSchema", "true").parquet(resolve_path((bronze / name).as_posix())) \
            .createOrReplaceTempView(name)
    spark.sql(args.sql).show(args.rows, truncate=False)
except Exception as exc:
    first = (str(exc).strip().splitlines() or [""])[0]
    print(f"Query failed: {type(exc).__name__}: {first[:300]}")
finally:
    spark.stop()
