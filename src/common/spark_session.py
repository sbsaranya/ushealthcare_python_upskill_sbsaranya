"""Shared Spark helpers for the lake layers (Bronze, Silver, Gold).

Reads config/pipeline.yaml and builds one configured SparkSession. No data access here.
Also: (1) local runs start Spark workers with the same Python that runs the script (overrides an
inherited PYSPARK_PYTHON for this process only), and (2) if pipeline.yaml has an `iceberg` section,
the Iceberg runtime and the catalog (default name `lake`, Hadoop catalog) are configured.
"""
import logging
import os
import re
import sys
import platform
from pathlib import Path

import yaml

log = logging.getLogger(__name__)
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
    if "iceberg" in cfg:
        _check_iceberg_section(cfg["iceberg"])
    return cfg


def _check_iceberg_section(ice) -> None:
    """Check the optional `iceberg` section of pipeline.yaml; SystemExit with a one-line message if wrong."""
    if not isinstance(ice, dict):
        raise SystemExit("ERROR: pipeline.yaml iceberg section must be a mapping.")
    catalog = ice.get("catalog")
    if not isinstance(catalog, str) or not re.fullmatch(r"[A-Za-z0-9_]+", catalog):
        raise SystemExit("ERROR: pipeline.yaml iceberg.catalog must be letters, digits and _ only.")
    if ice.get("catalog_type") != "hadoop":
        raise SystemExit(f"ERROR: pipeline.yaml iceberg.catalog_type '{ice.get('catalog_type')}' "
                         "is not supported yet (only 'hadoop')")
    if not isinstance(ice.get("warehouse"), str) or not ice["warehouse"].strip():
        raise SystemExit("ERROR: pipeline.yaml iceberg.warehouse must be a non-empty string.")
    fv = ice.get("format_version")
    if isinstance(fv, bool) or fv != 2 or not isinstance(fv, int):
        raise SystemExit("ERROR: pipeline.yaml iceberg.format_version must be the integer 2.")
    if ice.get("local_jar") is not None and not isinstance(ice["local_jar"], str):
        raise SystemExit("ERROR: pipeline.yaml iceberg.local_jar must be a string.")


def resolve_path(text: str) -> str:
    """Project-relative path -> absolute local path (forward slashes); s3:// and s3a:// stay unchanged."""
    text = str(text)
    if text.startswith(("s3://", "s3a://")):
        return text
    path = Path(text)
    if not path.is_absolute():
        path = PROJECT_ROOT / path
    return path.resolve().as_posix()


def resolve_uri(text: str) -> str:
    """Like resolve_path but returns a real URI (file:///C:/...) for local paths; s3:// and s3a:// unchanged."""
    text = str(text)
    if text.startswith(("s3://", "s3a://")):
        return text
    path = Path(text)
    if not path.is_absolute():
        path = PROJECT_ROOT / path
    return path.resolve().as_uri()


def iceberg_catalog(cfg: dict) -> str:
    """Return the Iceberg catalog name from pipeline.yaml; SystemExit if there is no iceberg section."""
    if "iceberg" not in cfg:
        raise SystemExit("ERROR: pipeline.yaml has no iceberg section")
    return cfg["iceberg"]["catalog"]


def get_spark(app_suffix: str, cfg: dict):
    """Create (or reuse) the SparkSession with the pipeline settings; master, worker Python and Iceberg jar (driver class path) only if no session is active."""
    from pyspark.sql import SparkSession

    spark_cfg = cfg["spark"]
    local_run = SparkSession.getActiveSession() is None
    if local_run:
        inherited = os.environ.get("PYSPARK_PYTHON")
        if inherited and Path(inherited) != Path(sys.executable):
            log.info("PYSPARK_PYTHON overridden for this run: workers use this project's Python %s",
                     platform.python_version())
        os.environ["PYSPARK_PYTHON"] = sys.executable
        os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable
    builder = SparkSession.builder.appName(f"{spark_cfg['app_name_prefix']}-{app_suffix}")
    if local_run:
        builder = builder.master(spark_cfg["master"])
    ice = cfg.get("iceberg")
    if ice:
        if local_run:
            if ice.get("local_jar"):
                jar = Path(resolve_path(ice["local_jar"]))
                if not jar.is_file():
                    try:
                        shown = jar.relative_to(PROJECT_ROOT.resolve()).as_posix()
                    except ValueError:
                        shown = jar.as_posix()
                    raise SystemExit(f"ERROR: Iceberg jar not found: {shown}. "
                                     "Download it into jars/ (see iceberg-setup skill).")
                # Plain path via driver class path (not spark.jars): spark.jars copies the jar to %TEMP%,
                # which Windows keeps locked at shutdown (ShutdownHookManager ERROR, ~46 MB left behind).
                builder = builder.config("spark.driver.extraClassPath", resolve_path(ice["local_jar"]))
            builder = builder.config("spark.sql.extensions",
                                     "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
        cat = ice["catalog"]
        builder = (builder
                   .config(f"spark.sql.catalog.{cat}", "org.apache.iceberg.spark.SparkCatalog")
                   .config(f"spark.sql.catalog.{cat}.type", "hadoop")
                   .config(f"spark.sql.catalog.{cat}.warehouse", resolve_uri(ice["warehouse"])))
    spark = (builder
             .config("spark.sql.session.timeZone", spark_cfg["session_time_zone"])
             .config("spark.sql.shuffle.partitions", str(spark_cfg["shuffle_partitions"]))
             .config("spark.sql.sources.partitionOverwriteMode", "dynamic")
             .config("spark.ui.enabled", "false")
             .config("spark.sql.parquet.compression.codec", "snappy")
             .getOrCreate())
    spark.sparkContext.setLogLevel("ERROR")
    return spark
