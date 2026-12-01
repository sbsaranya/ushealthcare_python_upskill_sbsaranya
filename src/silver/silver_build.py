"""Silver build (v0.2): `plan` dry run - read Bronze, CLEAN + DERIVE + DEDUPLICATE in memory, print counts. Writes nothing.

    python src/silver/silver_build.py plan                          # latest Bronze date common to the 5 datasets
    python src/silver/silver_build.py plan --date 2026-11-29
    python src/silver/silver_build.py plan --date 2026-11-29 --dataset plan

Never prints data values: only counts, column names, rule names and paths.
"""
import argparse
import logging
import re
import sys
from datetime import datetime, timezone
from pathlib import Path

SRC = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(SRC / "common"))
sys.path.insert(0, str(SRC / "silver"))

from schema_reader import LOG_DIR  # noqa: E402
from spark_session import get_spark, load_pipeline_config  # noqa: E402

import silver_io as sio  # noqa: E402
from clean import business_columns, clean_dataset, derive_report, string_columns  # noqa: E402
from dedup import deduplicate  # noqa: E402

log = logging.getLogger("silver_build")
MAX_MSG = 300
CHANGE_RULES = ["trim", "empty_to_null", "null_token", "value_map", "upper_case", "derive:set_null"]


def setup_logging(run_id: str) -> None:
    """Log to console and to config/logs/silver_build_<run_id>.log."""
    LOG_DIR.mkdir(parents=True, exist_ok=True)
    log.setLevel(logging.DEBUG)
    log.handlers.clear()
    fmt = logging.Formatter("%(asctime)s %(levelname)s %(message)s")
    console = logging.StreamHandler(sys.stdout)
    console.setLevel(logging.INFO)
    file_handler = logging.FileHandler(LOG_DIR / f"silver_build_{run_id}.log", encoding="utf-8")
    file_handler.setLevel(logging.DEBUG)
    for handler in (console, file_handler):
        handler.setFormatter(fmt)
        log.addHandler(handler)


def short_error(exc: Exception) -> str:
    """Exception class plus the first line of its message, truncated (safe to log)."""
    first = (str(exc).strip().splitlines() or [""])[0]
    return f"{type(exc).__name__}: {first}"[:MAX_MSG]


def change_counts(clog) -> tuple:
    """(total, {rule group: n}, {column: n}) from the clean log. T-SQL: GROUP BY rule / GROUP BY column_name."""
    by_rule = {}
    for row in clog.groupBy("rule").count().collect():
        group = "value_map" if row["rule"].startswith("value_map:") else row["rule"]
        by_rule[group] = by_rule.get(group, 0) + row["count"]
    by_col = {row["column_name"]: row["count"] for row in clog.groupBy("column_name").count().collect()}
    return sum(by_rule.values()), by_rule, by_col


def plan_dataset(spark, cfg: dict, rules: dict, dscfg: dict, dataset: str, export_date: str) -> dict:
    """Read, clean and derive one dataset; print its plan block (counts only); return its summary numbers."""
    as_of = sio.as_of_date(rules, export_date)
    ds_cfg = dscfg["datasets"].get(dataset)
    if ds_cfg is None:
        raise ValueError(f"{dataset} is not in datasets.yaml")
    sensitive = sio.sensitive_columns(ds_cfg, dscfg.get("defaults") or {})
    bronze = sio.read_bronze(spark, cfg, dataset, export_date)
    cleaned, clog = clean_dataset(bronze, dataset, rules, ds_cfg, sensitive, as_of)
    cleaned, clog = cleaned.cache(), clog.cache()
    valid = conflict = None
    try:
        rows = cleaned.count()
        total, by_rule, by_col = change_counts(clog)
        added = len(cleaned.columns) - len(bronze.columns)
        shown = CHANGE_RULES + (["zip"] if by_rule.get("zip") else [])
        parts = ", ".join(f"{r} {by_rule.get(r, 0)}" for r in shown)
        log.info("== %s (export_date=%s, as_of=%s)", dataset, export_date, as_of)
        log.info("rows read ............ %d", rows)
        log.info("business columns ..... %d   string columns cleaned: %d",
                 len(business_columns(bronze)), len(string_columns(bronze)))
        log.info("clean changes ........ %d     (%s)", total, parts)
        if by_col:
            log.info("  by column: %s", ", ".join(f"{c}={n}" for c, n in sorted(by_col.items())))
        log.info("derived columns (%d added):", added)
        for line in derive_report(cleaned, dataset, rules):
            log.info("%s", line)
        valid, conflict, st = deduplicate(cleaned, business_columns(bronze), list(ds_cfg.get("primary_key") or []))
        valid, conflict = valid.cache(), conflict.cache()
        log.info("dedup:")
        log.info("  hash columns ......... %d   (business source columns; lineage, audit and derived excluded)",
                 st["hash_columns"])
        log.info("  distinct row hashes .. %d", st["distinct_hashes"])
        log.info("  exact duplicates ..... %d rows dropped in %d groups",
                 st["exact_duplicate_rows_dropped"], st["exact_duplicate_groups"])
        log.info("  key conflicts ........ %d keys / %d rows -> rejected (GEN-02)",
                 st["conflict_keys"], st["conflict_rows"])
        log.info("  rows after dedup ..... %d valid, %d rejected so far", st["rows_valid"], st["conflict_rows"])
    finally:
        for frame in (cleaned, clog, valid, conflict):
            if frame is not None:
                frame.unpersist()
    return {"rows": rows, "changes": total, "derived": added,
            "dupes": st["exact_duplicate_rows_dropped"], "conflicts": st["conflict_rows"], "valid": st["rows_valid"]}


def run_plan(export_date, only_dataset) -> int:
    """The `plan` command: dry run over the Part A datasets. Returns the exit code."""
    cfg = load_pipeline_config()
    rules = sio.load_silver_rules()
    dscfg = sio.load_datasets_config()
    datasets = [only_dataset] if only_dataset else list(sio.PART_A)
    export_date = export_date or sio.latest_common_date(cfg, sio.PART_A)
    log.info("Silver plan: export_date=%s datasets=%s (nothing is written)", export_date, ", ".join(datasets))
    spark = get_spark("silver-plan", cfg)
    summary, failed = {}, []
    try:
        for dataset in datasets:
            try:
                summary[dataset] = plan_dataset(spark, cfg, rules, dscfg, dataset, export_date)
            except Exception as exc:
                log.debug("Plan failure in %s", dataset, exc_info=True)
                failed.append(dataset)
                log.error("PLAN: FAIL %s: %s", dataset, short_error(exc))
    finally:
        spark.stop()
    log.info("== summary")
    for dataset, s in summary.items():
        log.info("%-18s rows=%-7d changes=%-6d derived added=%-3d duplicates dropped=%-5d conflict rows=%-5d valid=%d",
                 dataset, s["rows"], s["changes"], s["derived"], s["dupes"], s["conflicts"], s["valid"])
    if failed:
        return 1
    log.info("PLAN: OK (nothing written)")
    return 0


def main() -> int:
    """Parse the command line and run `plan`. Exit code 0 on success, 1 on any failure."""
    parser = argparse.ArgumentParser(description="Silver build (v0.2: plan only)")
    sub = parser.add_subparsers(dest="command", required=True)
    p_plan = sub.add_parser("plan", help="dry run: read Bronze, clean, print counts; writes nothing")
    p_plan.add_argument("--date", help="Bronze export date YYYY-MM-DD (default: latest date common to the 5 datasets)")
    p_plan.add_argument("--dataset", choices=sio.PART_A, help="only this dataset")
    args = parser.parse_args()
    if args.date and not re.fullmatch(r"\d{4}-\d{2}-\d{2}", args.date):
        parser.error("--date must look like 2026-11-29")
    run_id = "silver_" + datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    setup_logging(run_id)
    try:
        return run_plan(args.date, args.dataset)
    except SystemExit as exc:
        if exc.code not in (0, None):
            log.error("%s", exc.code)
        return 1 if exc.code not in (0, None) else 0
    except Exception as exc:
        log.debug("Unexpected failure", exc_info=True)
        log.error("PLAN: FAIL: %s", short_error(exc))
        return 1


if __name__ == "__main__":
    sys.exit(main())
