"""Print the distinct ingest_ts values (in UTC) held in Bronze for one dataset. No member data is printed.

    python tools/check_ingest_ts.py            # default dataset: plan
    python tools/check_ingest_ts.py account
"""
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src" / "common"))

from spark_session import get_spark, load_pipeline_config, resolve_path  # noqa: E402

dataset = sys.argv[1] if len(sys.argv) > 1 else "plan"
cfg = load_pipeline_config()
spark = get_spark("check", cfg)
try:
    path = resolve_path(f"{cfg['paths']['lake_root']}/bronze/{dataset}")
    rows = (spark.read.parquet(path)
            .selectExpr("cast(export_date as string) as export_date",
                        "date_format(ingest_ts, 'yyyy-MM-dd HH:mm:ss') as ingest_ts_utc")
            .distinct().orderBy("export_date").collect())
    for r in rows:
        print(f"{dataset}: export_date={r['export_date']}  ingest_ts_utc={r['ingest_ts_utc']}")
finally:
    spark.stop()
