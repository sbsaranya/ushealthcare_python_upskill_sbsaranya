"""Bronze ingest and verify (PySpark), driven by config/pipeline.yaml, config/datasets.yaml and the export manifests.

    python src/bronze/bronze_ingest.py ingest                      # every export date not yet ingested
    python src/bronze/bronze_ingest.py ingest --date 2026-11-29    # (re)ingest one date
    python src/bronze/bronze_ingest.py verify --date 2026-11-29    # verify one date (default: latest ingested)

Bronze is raw history: source columns and values are never changed; lineage columns are added and each
export date is written to its own export_date=<date> partition (dynamic overwrite).
Never connects to a database. Never prints data rows: only counts, schemas and paths are logged.
"""
import argparse
import hashlib
import json
import logging
import sys
import uuid
from datetime import datetime, timezone
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "common"))

import pyarrow.parquet as pq  # noqa: E402

from schema_reader import (  # noqa: E402
    DEFAULT_CONFIG, LOG_DIR, PROJECT_ROOT, load_config, rel_path, validate_config,
)
from spark_session import get_spark, load_pipeline_config, resolve_path  # noqa: E402

log = logging.getLogger("bronze_ingest")

LINEAGE_COLUMNS = ["ingest_run_id", "ingest_ts", "export_run_id", "source_path", "export_date"]
MAX_MSG = 300


class DateError(Exception):
    """A problem specific to one export date (files, manifest, schema). Other dates may still run."""


class WriteError(Exception):
    """A failure while writing Bronze (Phase 2). The date fails and the whole run stops."""


# --------------------------------------------------------------------------- #
# Helpers
# --------------------------------------------------------------------------- #
def setup_logging() -> None:
    """Log to console and to config/logs/bronze_ingest_<date>.log (console stays at INFO)."""
    LOG_DIR.mkdir(parents=True, exist_ok=True)
    log.setLevel(logging.DEBUG)
    log.handlers.clear()
    fmt = logging.Formatter("%(asctime)s %(levelname)s %(message)s")
    console = logging.StreamHandler(sys.stdout)
    console.setLevel(logging.INFO)
    file_handler = logging.FileHandler(LOG_DIR / f"bronze_ingest_{datetime.now():%Y-%m-%d}.log", encoding="utf-8")
    file_handler.setLevel(logging.DEBUG)
    for handler in (console, file_handler):
        handler.setFormatter(fmt)
        log.addHandler(handler)


def short_error(exc: Exception) -> str:
    """Exception class plus the first line of its message, truncated (safe to log and store)."""
    first = (str(exc).strip().splitlines() or [""])[0]
    return f"{type(exc).__name__}: {first}"[:MAX_MSG]


def sha256_of(path: Path) -> str:
    """SHA-256 of a file, read in chunks."""
    digest = hashlib.sha256()
    with open(path, "rb") as fh:
        for chunk in iter(lambda: fh.read(1 << 20), b""):
            digest.update(chunk)
    return digest.hexdigest()


def is_remote(text: str) -> bool:
    """True for s3:// and s3a:// locations."""
    return str(text).startswith(("s3://", "s3a://"))


def load_settings() -> dict:
    """Load pipeline.yaml and datasets.yaml; return roots, configured datasets in load order and the pipeline cfg."""
    cfg = load_pipeline_config()
    export_root, lake_root = cfg["paths"]["export_root"], cfg["paths"]["lake_root"]
    if is_remote(export_root) or is_remote(lake_root):
        raise SystemExit("ERROR: manifests and the control log are read with local file access; "
                         "s3:// roots are not supported by this script yet.")
    datasets_cfg = load_config(DEFAULT_CONFIG)
    valid = validate_config(datasets_cfg)
    if not valid:
        raise SystemExit("ERROR: no valid datasets in config/datasets.yaml.")
    ordered = sorted(valid.items(), key=lambda kv: kv[1].get("load_order", 9999))
    datasets = []
    for name, ds in ordered:
        pk = list(ds.get("primary_key") or [])
        datasets.append({"name": name, "pk": pk})
    return {
        "pipeline": cfg,
        "export_root": Path(resolve_path(export_root)),
        "lake_root": Path(resolve_path(lake_root)),
        "datasets": datasets,
    }


def bronze_path(settings: dict, name: str) -> Path:
    """Folder of a dataset in Bronze."""
    return settings["lake_root"] / "bronze" / name


def control_dir(settings: dict) -> Path:
    """Folder of the per-run control log files."""
    return settings["lake_root"] / "_control" / "bronze_ingest_log"


def find_manifests(settings: dict) -> dict:
    """Map export date -> manifest path for every manifest_<date>.json under export_root/_manifests."""
    folder = settings["export_root"] / "_manifests"
    found = {}
    if folder.exists():
        for path in sorted(folder.glob("manifest_*.json")):
            found[path.stem[len("manifest_"):]] = path
    return found


def read_manifest(path: Path) -> dict:
    """Read a manifest file; DateError when unreadable."""
    try:
        manifest = json.loads(path.read_text(encoding="utf-8"))
        if not isinstance(manifest.get("datasets"), dict) or not manifest.get("export_run_id"):
            raise ValueError("missing export_run_id or datasets")
        return manifest
    except (OSError, ValueError) as exc:
        raise DateError(f"cannot read {rel_path(path)}: {type(exc).__name__}") from None


def read_control_logs(settings: dict) -> list:
    """All readable control-log run files, oldest first."""
    folder = control_dir(settings)
    runs = []
    if folder.exists():
        for path in sorted(folder.glob("*.json")):
            try:
                runs.append(json.loads(path.read_text(encoding="utf-8")))
            except (OSError, ValueError):
                log.warning("Unreadable control log skipped: %s", rel_path(path))
    return runs


def ingested_runs(settings: dict) -> dict:
    """Map export date -> set of export_run_id values that have a SUCCESS run in the control log."""
    done = {}
    for run in read_control_logs(settings):
        for entry in run.get("dates", []):
            if entry.get("status") == "SUCCESS":
                done.setdefault(entry["export_date"], set()).add(entry.get("export_run_id"))
    return done


def dates_to_ingest(settings: dict, only_date=None) -> list:
    """Dates to ingest, oldest first: the requested date, or every date not DONE with the current export_run_id."""
    manifests = find_manifests(settings)
    if only_date is not None:
        if only_date not in manifests:
            raise SystemExit(f"ERROR: no manifest for {only_date} under {rel_path(settings['export_root'])}/_manifests")
        return [(only_date, manifests[only_date])]
    done = ingested_runs(settings)
    todo = []
    for date_text, path in sorted(manifests.items()):
        try:
            run_id = json.loads(path.read_text(encoding="utf-8")).get("export_run_id")
        except (OSError, ValueError):
            run_id = None                                   # unreadable: let validate_date report it
        if run_id is None or run_id not in done.get(date_text, set()):
            todo.append((date_text, path))
    return todo


def spark_schema_of(spark, path: str, merge: bool = False):
    """Spark schema of a Parquet location (metadata only)."""
    reader = spark.read.option("mergeSchema", "true") if merge else spark.read
    return reader.parquet(path).schema


def existing_bronze_types(spark, settings: dict, name: str):
    """{column: Spark type} Bronze already holds for a dataset (lineage columns excluded); None if no data yet."""
    from pyspark.errors import AnalysisException
    folder = bronze_path(settings, name)
    if not folder.exists() or not any(folder.glob("export_date=*")):
        return None
    try:
        schema = spark_schema_of(spark, resolve_path(folder.as_posix()), merge=True)
    except AnalysisException:
        return None
    return {f.name: f.dataType.simpleString() for f in schema.fields if f.name not in LINEAGE_COLUMNS}


# --------------------------------------------------------------------------- #
# Phase 1 - validate
# --------------------------------------------------------------------------- #
def check_schema_change(spark, settings: dict, name: str, source_types: dict) -> None:
    """Compare source columns with what Bronze holds: removed/changed -> DateError, new -> WARNING."""
    old = existing_bronze_types(spark, settings, name)
    if old is None:
        return
    removed = [c for c in old if c not in source_types]
    changed = [(c, old[c], source_types[c]) for c in old if c in source_types and old[c] != source_types[c]]
    added = [c for c in source_types if c not in old]
    if added:
        log.warning("%s: new source column(s) %s; Bronze keeps them, readers must use mergeSchema",
                    name, ", ".join(added))
    if removed or changed:
        parts = [f"removed column {c} (was {old[c]})" for c in removed]
        parts += [f"column {c} changed type {o} -> {n}" for c, o, n in changed]
        raise DateError(f"{name}: schema change vs Bronze: " + "; ".join(parts))


def validate_date(spark, settings: dict, date_text: str, manifest: dict) -> dict:
    """Phase 1: check the whole date before writing anything. Returns {dataset: source Spark schema}."""
    configured = [d["name"] for d in settings["datasets"]]
    missing = [n for n in configured if n not in manifest["datasets"]]
    if missing:
        raise DateError(f"manifest_{date_text} is incomplete: missing {', '.join(missing)}; run a full export")
    unknown = [n for n in manifest["datasets"] if n not in configured]
    if unknown:
        raise DateError(f"manifest_{date_text} holds datasets not in datasets.yaml: {', '.join(unknown)}")

    export_root = settings["export_root"].resolve()
    schemas = {}
    for name in configured:
        entry = manifest["datasets"][name]
        file = (PROJECT_ROOT / entry["file"]).resolve()
        if export_root not in file.parents:
            raise DateError(f"{name}: file path is outside {rel_path(export_root)}")
        if not file.exists():
            raise DateError(f"{name}: file missing: {rel_path(file)}")
        if file.stat().st_size != entry["bytes"]:
            raise DateError(f"{name}: bytes {file.stat().st_size} != manifest {entry['bytes']}")
        if sha256_of(file) != entry["sha256"]:
            raise DateError(f"{name}: sha256 differs from manifest")
        try:
            rows = pq.read_metadata(file).num_rows
            actual = [(f.name, str(f.type)) for f in pq.read_schema(file)]
        except Exception as exc:
            raise DateError(f"{name}: cannot read parquet: {type(exc).__name__}") from None
        if rows != entry["rows"]:
            raise DateError(f"{name}: parquet rows {rows} != manifest {entry['rows']}")
        if actual != [(c["name"], c["parquet_type"]) for c in entry["columns"]]:
            raise DateError(f"{name}: parquet schema differs from manifest")

        clash = [c for c, _ in actual if c.lower() in LINEAGE_COLUMNS]
        if clash:
            raise DateError(f"{name}: source column(s) clash with lineage names: {', '.join(clash)}")

        schema = spark_schema_of(spark, resolve_path(file.as_posix()))
        schemas[name] = schema
        check_schema_change(spark, settings, name, {f.name: f.dataType.simpleString() for f in schema.fields})
    return schemas


# --------------------------------------------------------------------------- #
# Phase 2 - write
# --------------------------------------------------------------------------- #
def add_lineage(df, run_id: str, ingest_ts: datetime, export_run_id: str, source_rel: str, date_text: str):
    """Append the lineage columns (export_date last). No change to source columns."""
    from pyspark.sql import functions as F
    return (df
            .withColumn("ingest_run_id", F.lit(run_id))
            .withColumn("ingest_ts", F.lit(ingest_ts).cast("timestamp"))
            .withColumn("export_run_id", F.lit(export_run_id))
            .withColumn("source_path", F.lit(source_rel))
            .withColumn("export_date", F.lit(date_text).cast("date")))


def ingest_date(spark, settings: dict, date_text: str, manifest: dict, run_id: str, ingest_ts: datetime) -> dict:
    """Phase 2 for one date: write every dataset (load order) into its export_date partition."""
    result = {}
    for ds in settings["datasets"]:
        name = ds["name"]
        entry = manifest["datasets"][name]
        target = bronze_path(settings, name)
        result[name] = {"rows": None, "path": rel_path(target), "status": "PENDING"}
        try:
            df = spark.read.parquet(resolve_path((PROJECT_ROOT / entry["file"]).as_posix()))
            df = add_lineage(df, run_id, ingest_ts, manifest["export_run_id"], entry["file"], date_text)
            rows = df.count()
            (df.write.mode("overwrite").partitionBy("export_date")
               .parquet(resolve_path(target.as_posix())))
        except Exception as exc:
            result[name]["status"] = "FAILED"
            log.debug("Spark failure in %s %s", name, date_text, exc_info=True)
            raise WriteError(f"{name}: write failed: {short_error(exc)}") from None
        result[name].update(rows=rows, status="SUCCESS")
        log.info("%s %s: %d rows -> %s", name, date_text, rows, rel_path(target))
    return result


def write_control_log(settings: dict, run_id: str, ingest_ts: datetime, dates: list) -> Path:
    """Write this run's JSON control log (temporary file, then replace)."""
    folder = control_dir(settings)
    folder.mkdir(parents=True, exist_ok=True)
    final = folder / f"{ingest_ts:%Y%m%dT%H%M%SZ}_{run_id}.json"
    tmp = final.with_suffix(".json.tmp")
    payload = {"ingest_run_id": run_id, "ingest_ts": f"{ingest_ts:%Y-%m-%dT%H:%M:%SZ}", "dates": dates}
    tmp.write_text(json.dumps(payload, indent=2), encoding="utf-8")
    tmp.replace(final)
    return final


def run_ingest(settings: dict, only_date=None) -> int:
    """Ingest the pending (or requested) dates. Returns the exit code."""
    todo = dates_to_ingest(settings, only_date)
    if not todo:
        log.info("Bronze is up to date")
        return 0
    run_id = str(uuid.uuid4())
    ingest_ts = datetime.now(timezone.utc).replace(microsecond=0)   # UTC-aware: a naive value would be read as local time
    log.info("Ingest run %s: %d date(s): %s", run_id, len(todo), ", ".join(d for d, _ in todo))
    spark = get_spark("bronze", settings["pipeline"])
    dates, failed = [], False
    try:
        for date_text, path in todo:
            entry = {"export_date": date_text, "export_run_id": None, "status": "FAILED",
                     "reason": None, "datasets": {}}
            dates.append(entry)
            try:
                manifest = read_manifest(path)
                entry["export_run_id"] = manifest["export_run_id"]
                validate_date(spark, settings, date_text, manifest)
                entry["datasets"] = ingest_date(spark, settings, date_text, manifest, run_id, ingest_ts)
                entry["status"] = "SUCCESS"
                log.info("%s: SUCCESS", date_text)
            except DateError as exc:
                failed = True
                entry["reason"] = str(exc)[:MAX_MSG * 2]
                log.error("%s: FAILED - %s", date_text, entry["reason"])
            except WriteError as exc:                       # write failure: stop the whole run
                failed = True
                entry["reason"] = str(exc)[:MAX_MSG * 2]
                log.error("%s: FAILED - %s", date_text, entry["reason"])
                break
    except Exception as exc:                                # not specific to one date: stop
        failed = True
        log.debug("Unexpected failure", exc_info=True)
        if dates and dates[-1]["status"] != "SUCCESS":
            dates[-1]["reason"] = short_error(exc)
        log.error("Run stopped: %s", short_error(exc))
    finally:
        if dates:
            log.info("Control log: %s", rel_path(write_control_log(settings, run_id, ingest_ts, dates)))
        spark.stop()
    log.info("INGEST: %s", "FAILED" if failed else "SUCCESS")
    return 1 if failed else 0


# --------------------------------------------------------------------------- #
# Verify
# --------------------------------------------------------------------------- #
def latest_ingested_date(settings: dict):
    """Latest export date that has a SUCCESS run in the control log, or None."""
    done = ingested_runs(settings)
    return max(done) if done else None


def verify_dataset(spark, settings: dict, ds: dict, date_text: str, entry: dict, export_run_id: str):
    """Check one dataset's Bronze partition. Returns (problems, rows)."""
    from pyspark.sql import functions as F
    problems = []
    folder = bronze_path(settings, ds["name"])
    if not folder.exists():
        return ["no Bronze data"], 0
    df = (spark.read.option("mergeSchema", "true").parquet(resolve_path(folder.as_posix()))
          .where(F.col("export_date") == F.lit(date_text).cast("date")))
    rows = df.count()
    if rows != entry["rows"]:
        problems.append(f"rows {rows} != manifest {entry['rows']}")
    for col in ("ingest_run_id", "ingest_ts", "export_run_id", "source_path"):
        if col not in df.columns:
            problems.append(f"{col} missing")
        elif df.where(F.col(col).isNull()).count():
            problems.append(f"{col} has nulls")
    if "export_run_id" in df.columns:
        if df.select("export_run_id").distinct().count() != 1 or \
                df.where(F.col("export_run_id") != export_run_id).count():
            problems.append("partition is stale: export_run_id differs from manifest")
    by_lower = {c.lower(): c for c in df.columns}
    pk = [by_lower.get(c.lower()) for c in ds["pk"]]
    if not ds["pk"]:
        problems.append("no primary_key in datasets.yaml")
    elif None in pk:
        problems.append("primary key column missing")
    elif df.select(*pk).distinct().count() != rows:
        problems.append("primary key not unique")
    source = spark_schema_of(spark, resolve_path((PROJECT_ROOT / entry["file"]).as_posix()))
    have = {f.name: f.dataType.simpleString() for f in df.schema.fields}
    for f in source.fields:
        if have.get(f.name) != f.dataType.simpleString():
            problems.append(f"column {f.name} missing or type differs")
    return problems, rows


def verify(settings: dict, date_text=None) -> int:
    """Verify one date in Bronze against its manifest. Returns the exit code."""
    date_text = date_text or latest_ingested_date(settings)
    if date_text is None:
        log.error("Nothing to verify: no successful ingest in the control log.")
        return 1
    manifests = find_manifests(settings)
    if date_text not in manifests:
        log.error("No manifest for %s", date_text)
        return 1
    manifest = read_manifest(manifests[date_text])
    spark = get_spark("bronze", settings["pipeline"])
    all_ok = True
    try:
        for ds in settings["datasets"]:
            entry = manifest["datasets"].get(ds["name"])
            if entry is None:
                problems, rows = ["not in manifest"], 0
            else:
                try:
                    problems, rows = verify_dataset(spark, settings, ds, date_text, entry, manifest["export_run_id"])
                except Exception as exc:
                    log.debug("Verify failure", exc_info=True)
                    problems, rows = [short_error(exc)], 0
            all_ok &= not problems
            log.info("%-4s %-24s rows=%-7s %s", "FAIL" if problems else "PASS", ds["name"], rows, "; ".join(problems))
    finally:
        spark.stop()
    log.info("VERIFY: %s (%s)", "PASS" if all_ok else "FAIL", date_text)
    return 0 if all_ok else 1


def main() -> int:
    """Parse the command line and run ingest or verify. Exit code 0 on success, 1 on any failure."""
    parser = argparse.ArgumentParser(description="Bronze ingest and verify")
    sub = parser.add_subparsers(dest="command", required=True)
    p_ing = sub.add_parser("ingest", help="ingest export dates into Bronze")
    p_ing.add_argument("--date", help="ingest this export date (YYYY-MM-DD), even if done before")
    p_ver = sub.add_parser("verify", help="verify a date in Bronze")
    p_ver.add_argument("--date", help="export date to verify (default: latest ingested)")
    args = parser.parse_args()
    setup_logging()
    try:
        settings = load_settings()
        if args.command == "ingest":
            return run_ingest(settings, args.date)
        return verify(settings, args.date)
    except SystemExit as exc:
        if exc.code not in (0, None):
            log.error("%s", exc.code)
        return 1 if exc.code not in (0, None) else 0
    except Exception as exc:
        log.debug("Unexpected failure", exc_info=True)
        log.error("%s", short_error(exc))
        return 1


if __name__ == "__main__":
    sys.exit(main())
