"""Silver layer I/O: configuration loading and reading Bronze partitions (no cleaning here).

Used by silver_build.py and the tests. Never prints data values.
"""
import re
import sys
from pathlib import Path

import yaml

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "common"))
sys.path.insert(0, str(Path(__file__).resolve().parent))

from spark_session import PROJECT_ROOT, resolve_path  # noqa: E402

RULES_CONFIG = PROJECT_ROOT / "config" / "silver_rules.yaml"
DATASETS_CONFIG = PROJECT_ROOT / "config" / "datasets.yaml"

PART_A = ["product", "plan", "account", "account_plan", "transaction_code"]
LINEAGE = ["ingest_run_id", "ingest_ts", "export_run_id", "source_path", "export_date"]
# SQL Server audit columns (added by sqlserver_loader.py, carried through export and Bronze). They change on
# every reload, so they are lineage, not business data: never cleaned, never hashed, kept for traceability.
SOURCE_AUDIT = ["LOAD_RUN_ID", "LOAD_TS", "SOURCE_FILE"]
NON_BUSINESS = LINEAGE + SOURCE_AUDIT
REQUIRED_RULE_SECTIONS = ("settings", "clean", "derive", "business", "rules")
_DATE_FOLDER = re.compile(r"^export_date=(\d{4}-\d{2}-\d{2})$")


def _load_yaml(path: Path, label: str) -> dict:
    """Read a YAML file as UTF-8 into a dict; SystemExit with a short message if it cannot be read."""
    try:
        with open(path, "r", encoding="utf-8-sig") as fh:
            data = yaml.safe_load(fh)
    except (OSError, yaml.YAMLError, UnicodeDecodeError) as exc:
        raise SystemExit(f"ERROR: {label}: cannot read {Path(path).name}: {type(exc).__name__}")
    if not isinstance(data, dict):
        raise SystemExit(f"ERROR: {label}: {Path(path).name} must be a mapping at the top level.")
    return data


def load_silver_rules(path: Path = RULES_CONFIG) -> dict:
    """Load config/silver_rules.yaml and check version and sections. T-SQL: none (config file)."""
    rules = _load_yaml(path, "silver_rules.yaml")
    if rules.get("version") != 1:
        raise SystemExit(f"ERROR: silver_rules.yaml version must be 1 (found {rules.get('version')!r}).")
    missing = [s for s in REQUIRED_RULE_SECTIONS if s not in rules]
    if missing:
        raise SystemExit(f"ERROR: silver_rules.yaml is missing section(s): {', '.join(missing)}")
    return rules


def load_datasets_config(path: Path = DATASETS_CONFIG) -> dict:
    """Load config/datasets.yaml (keys: defaults, datasets). T-SQL: none (config file)."""
    cfg = _load_yaml(path, "datasets.yaml")
    if not isinstance(cfg.get("datasets"), dict):
        raise SystemExit("ERROR: datasets.yaml has no 'datasets' section.")
    return cfg


def sensitive_columns(ds_cfg: dict, defaults: dict) -> set:
    """Sensitive columns of a dataset = defaults.sensitive_columns UNION the dataset's own list."""
    return set(defaults.get("sensitive_columns") or []) | set(ds_cfg.get("sensitive_columns") or [])


def _bronze_folder(cfg: dict, dataset: str) -> Path:
    """Local folder <lake_root>/bronze/<dataset>; s3:// roots are not supported yet."""
    lake_root = str(cfg["paths"]["lake_root"])
    if lake_root.startswith(("s3://", "s3a://")):
        raise SystemExit("ERROR: Silver reads Bronze with local file access; s3:// is not supported yet.")
    return Path(resolve_path(lake_root)) / "bronze" / dataset


def bronze_dates(cfg: dict, dataset: str) -> list:
    """Sorted export dates (YYYY-MM-DD) found as export_date=<date> folders. T-SQL: SELECT DISTINCT export_date ORDER BY 1."""
    folder = _bronze_folder(cfg, dataset)
    if not folder.is_dir():
        return []
    dates = []
    for child in folder.iterdir():
        if child.name.startswith(("_", ".")) or not child.is_dir():
            continue
        match = _DATE_FOLDER.match(child.name)
        if match:
            dates.append(match.group(1))
    return sorted(dates)


def latest_common_date(cfg: dict, datasets: list) -> str:
    """Newest export date present in Bronze for ALL given datasets; SystemExit if there is none."""
    common = None
    for name in datasets:
        found = set(bronze_dates(cfg, name))
        common = found if common is None else common & found
    if not common:
        raise SystemExit(f"ERROR: no Bronze export_date found for all of: {', '.join(datasets)}")
    return max(common)


def read_bronze(spark, cfg: dict, dataset: str, export_date: str):
    """Read one Bronze partition; basePath keeps export_date as a column. T-SQL: SELECT * FROM bronze.<ds> WHERE export_date = @d."""
    base = _bronze_folder(cfg, dataset)
    part = base / f"export_date={export_date}"
    if not part.is_dir():
        raise SystemExit(f"ERROR: Bronze partition not found: {part.as_posix()}")
    return (spark.read.option("basePath", resolve_path(base.as_posix()))
            .parquet(resolve_path(part.as_posix())))


def as_of_date(rules: dict, export_date: str) -> str:
    """The 'today' for status rules: settings.as_of_date_override if set, else the export date."""
    override = (rules.get("settings") or {}).get("as_of_date_override")
    return str(override) if override else str(export_date)
