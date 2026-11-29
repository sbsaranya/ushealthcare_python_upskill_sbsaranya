"""Shared Spark helpers for the lake layers (Bronze, Silver, Gold).

Reads config/pipeline.yaml and builds one configured SparkSession. No data access here.
"""
from pathlib import Path

import yaml

PROJECT_ROOT = Path(__file__).resolve().parents[2]
PIPELINE_CONFIG = PROJECT_ROOT / "config" / "pipeline.yaml"
SPARK_KEYS = ("master", "app_name_prefix", "shuffle_partitions", "session_time_zone")


def load_pipeline_config(path: Path = PIPELINE_CONFIG) -> dict:
    """Read config/pipeline.yaml and check the keys the lake layers need; SystemExit if wrong."""
    try:
        with open(path, "r", encoding="utf-8-sig") as fh:
            cfg = yaml.safe_load(fh)
    except (OSError, yaml.YAMLError, UnicodeDecodeError) as exc:
        raise SystemExit(f"ERROR: cannot read {Path(path).name}: {type(exc).__name__}")
    if not isinstance(cfg, dict):
        raise SystemExit("ERROR: pipeline.yaml must be a mapping at the top level.")
    paths, spark = cfg.get("paths"), cfg.get("spark")
    if not isinstance(paths, dict) or not paths.get("export_root") or not paths.get("lake_root"):
        raise SystemExit("ERROR: pipeline.yaml needs paths.export_root and paths.lake_root.")
    if not isinstance(spark, dict):
        raise SystemExit("ERROR: pipeline.yaml needs a 'spark' section.")
    missing = [k for k in SPARK_KEYS if spark.get(k) in (None, "")]
    if missing:
        raise SystemExit(f"ERROR: pipeline.yaml spark section is missing: {', '.join(missing)}")
    return cfg


def resolve_path(text: str) -> str:
    """Project-relative path -> absolute local path (forward slashes); s3:// and s3a:// stay unchanged."""
    text = str(text)
    if text.startswith(("s3://", "s3a://")):
        return text
    path = Path(text)
    if not path.is_absolute():
        path = PROJECT_ROOT / path
    return path.resolve().as_posix()


def get_spark(app_suffix: str, cfg: dict):
    """Create (or reuse) the SparkSession with the pipeline settings; master is set only if no session is active."""
    from pyspark.sql import SparkSession

    spark_cfg = cfg["spark"]
    builder = SparkSession.builder.appName(f"{spark_cfg['app_name_prefix']}-{app_suffix}")
    if SparkSession.getActiveSession() is None:
        builder = builder.master(spark_cfg["master"])
    spark = (builder
             .config("spark.sql.session.timeZone", spark_cfg["session_time_zone"])
             .config("spark.sql.shuffle.partitions", str(spark_cfg["shuffle_partitions"]))
             .config("spark.sql.sources.partitionOverwriteMode", "dynamic")
             .config("spark.ui.enabled", "false")
             .config("spark.sql.parquet.compression.codec", "snappy")
             .getOrCreate())
    spark.sparkContext.setLogLevel("ERROR")
    return spark
