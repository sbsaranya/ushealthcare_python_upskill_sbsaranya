"""SQL Server -> Parquet exporter for the us-healthcare-de payer tables (config-driven, read only).

Reads every `payer` table listed in config/datasets.yaml, writes one Parquet file per table into
data/export/payer/<dataset>/export_date=<YYYY-MM-DD>/<dataset>.parquet, writes a manifest and can
verify an export against the manifest and SQL Server.

Commands:
    python src/common/sqlserver_exporter.py export                      # all datasets, today's date
    python src/common/sqlserver_exporter.py export --dataset plan       # one dataset
    python src/common/sqlserver_exporter.py verify                      # verify today's export
    python src/common/sqlserver_exporter.py verify --date 2026-11-29    # verify an earlier export

Rules: only SELECT statements are run (nothing is written to SQL Server); files are written to a
temporary folder first and moved into place only when every dataset succeeded; no data value is ever
printed, logged or put in the manifest.
"""
import argparse
import hashlib
import json
import logging
import shutil
import sys
import uuid
from datetime import datetime

import pyarrow as pa
import pyarrow.parquet as pq

try:
    from schema_reader import (
        PROJECT_ROOT, LOG_DIR, DEFAULT_CONFIG, load_config, validate_config, build_rules, mask, rel_path,
    )
except ImportError as exc:
    raise SystemExit(f"ERROR: cannot import from src/common/schema_reader.py: {exc}")
try:
    from sqlserver_loader import q, tbl, connect, scrub, ScrubFilter, _SENSITIVE, LoaderError
except ImportError as exc:
    raise SystemExit(f"ERROR: cannot import from src/common/sqlserver_loader.py: {exc}")

EXPORT_DIR = PROJECT_ROOT / "data" / "export" / "payer"
MANIFEST_DIR = EXPORT_DIR / "_manifests"
LOG_FILE = LOG_DIR / f"sqlserver_exporter_{datetime.now():%Y-%m-%d}.log"
MIN_SENSITIVE_LEN = 4
STRING_TYPES = {"nvarchar", "varchar", "nchar", "char"}

log = logging.getLogger("sqlserver_exporter")


# --------------------------------------------------------------------------- #
# Logging and settings
# --------------------------------------------------------------------------- #
def setup_logging() -> None:
    """Log to console and to config/logs/sqlserver_exporter_<date>.log, both with ScrubFilter."""
    LOG_DIR.mkdir(parents=True, exist_ok=True)
    log.setLevel(logging.INFO)
    log.handlers.clear()
    fmt = logging.Formatter("%(asctime)s %(levelname)s %(message)s")
    for handler in (logging.StreamHandler(sys.stdout), logging.FileHandler(LOG_FILE, encoding="utf-8")):
        handler.setFormatter(fmt)
        handler.addFilter(ScrubFilter())
        log.addHandler(handler)


def load_settings() -> tuple:
    """Read config/datasets.yaml. Returns (datasets in load_order, config version).

    Each dataset is a dict: name, order, pk (list), sensitive (set of column names), visible (mask rule).
    """
    cfg = load_config(DEFAULT_CONFIG)
    valid = validate_config(cfg)
    if not valid or len(valid) != len(cfg["datasets"]):
        raise LoaderError("config/datasets.yaml has no datasets or invalid datasets")
    datasets = []
    for name, ds in sorted(valid.items(), key=lambda kv: kv[1].get("load_order", 9999)):
        if not ds.get("primary_key"):
            raise LoaderError(f"dataset '{name}' has no primary_key in config/datasets.yaml")
        rules = build_rules(cfg, name, ds)
        datasets.append({"name": name, "order": ds.get("load_order", 9999), "pk": list(ds["primary_key"]),
                         "sensitive": set(rules.sensitive), "visible": rules.visible})
    return datasets, cfg.get("version")


# --------------------------------------------------------------------------- #
# SQL Server metadata (SELECT only)
# --------------------------------------------------------------------------- #
def latest_loads(cur, names: list) -> dict:
    """Latest etl.load_log row per dataset: {name: (LOAD_RUN_ID lower-case text, STATUS)}; missing -> (None, 'NONE')."""
    out = {}
    for name in names:
        row = cur.execute("SELECT TOP 1 [LOAD_RUN_ID], [STATUS] FROM [etl].[load_log] WHERE [DATASET] = ? "
                          "ORDER BY [LOAD_LOG_ID] DESC", name).fetchone()
        out[name] = (str(row[0]).lower(), row[1]) if row else (None, "NONE")
    return out


def safe_run_id(loads: dict) -> str:
    """Return the single LOAD_RUN_ID shared by `loads`; stop if any load is not SUCCESS or runs differ."""
    bad = {n: s for n, (_, s) in loads.items() if s != "SUCCESS"}
    if bad:
        raise LoaderError("Not safe to export, latest load is not SUCCESS: "
                          + ", ".join(f"{n}={s}" for n, s in bad.items())
                          + ". Run: python src/common/sqlserver_loader.py load")
    runs = {rid for rid, _ in loads.values()}
    if len(runs) != 1:
        raise LoaderError("Not safe to export, datasets come from different load runs: "
                          + ", ".join(f"{n}={rid}" for n, (rid, _) in loads.items())
                          + ". Run a full reload: python src/common/sqlserver_loader.py load")
    return runs.pop()


def table_columns(cur, dataset: str) -> list:
    """Actual columns of [payer].[<dataset>] in column_id order, as dicts."""
    if cur.execute("SELECT OBJECT_ID(?, N'U')", tbl("payer", dataset)).fetchone()[0] is None:
        raise LoaderError(f"payer.{dataset} does not exist. Run the loader first: "
                          "python src/common/sqlserver_loader.py create")
    rows = cur.execute(
        "SELECT c.name, t.name, c.max_length, c.precision, c.scale, c.is_nullable "
        "FROM sys.columns c JOIN sys.types t ON t.user_type_id = c.user_type_id "
        "WHERE c.object_id = OBJECT_ID(?) ORDER BY c.column_id", tbl("payer", dataset)).fetchall()
    return [{"name": r[0], "type": r[1].lower(), "max_length": r[2], "precision": r[3], "scale": r[4],
             "nullable": bool(r[5])} for r in rows]


def sql_type_text(col: dict) -> str:
    """Readable SQL type, e.g. NVARCHAR(50), DECIMAL(18,2), DATETIME2(0)."""
    t = col["type"]
    if t in ("nvarchar", "nchar", "varchar", "char"):
        length = col["max_length"]
        if length != -1 and t.startswith("n"):
            length //= 2
        return f"{t.upper()}({'MAX' if length == -1 else length})"
    if t in ("decimal", "numeric"):
        return f"{t.upper()}({col['precision']},{col['scale']})"
    if t == "datetime2":
        return f"DATETIME2({col['scale']})"
    return t.upper()


def arrow_type(table: str, col: dict) -> pa.DataType:
    """Map a SQL Server column to its explicit pyarrow type; stop on anything unsupported."""
    t = col["type"]
    if t in STRING_TYPES or t == "uniqueidentifier":
        return pa.string()
    if t == "date":
        return pa.date32()
    if t == "int":
        return pa.int32()
    if t == "bigint":
        return pa.int64()
    if t in ("decimal", "numeric"):
        return pa.decimal128(col["precision"], col["scale"])
    if t == "datetime2" and col["scale"] == 0:
        return pa.timestamp("ms")   # Parquet has no seconds unit; ms keeps the value exact
    raise LoaderError(f"{table}.{col['name']}: unsupported SQL type {sql_type_text(col)}")


# --------------------------------------------------------------------------- #
# Reading and exporting
# --------------------------------------------------------------------------- #
def read_table(cur, ds: dict, run_id: str) -> tuple:
    """Read one payer table into an arrow table with an explicit schema. Returns (table, columns)."""
    name = ds["name"]
    cols = table_columns(cur, name)
    if not cols:
        raise LoaderError(f"payer.{name} has no columns")
    present = {c["name"] for c in cols}
    missing = [c for c in ds["pk"] if c not in present]
    if missing:
        raise LoaderError(f"{name}: primary key column(s) {', '.join(missing)} not in payer.{name}")
    types = [arrow_type(name, c) for c in cols]
    sql = (f"SELECT {', '.join(q(c['name']) for c in cols)} FROM {tbl('payer', name)} "
           f"ORDER BY {', '.join(q(c) for c in ds['pk'])}")
    rows = cur.execute(sql).fetchall()

    sensitive_idx = [i for i, c in enumerate(cols) if c["name"] in ds["sensitive"]]
    for i in sensitive_idx:           # register BEFORE building arrays so error text is masked
        for r in rows:
            text = "" if r[i] is None else str(r[i])
            if len(text) >= MIN_SENSITIVE_LEN:
                _SENSITIVE[text] = mask(text, ds["visible"])

    arrays = []
    for i, (col, typ) in enumerate(zip(cols, types)):
        values = [r[i] for r in rows]
        if col["type"] == "uniqueidentifier":
            values = [None if v is None else str(v).lower() for v in values]
        try:
            arrays.append(pa.array(values, type=typ))
        except Exception as exc:
            raise LoaderError(f"{name}.{col['name']}: cannot convert {sql_type_text(col)} to {typ}: "
                              f"{type(exc).__name__}") from None
    schema = pa.schema([pa.field(c["name"], t, nullable=c["nullable"]) for c, t in zip(cols, types)])
    table = pa.Table.from_arrays(arrays, schema=schema)

    other = cur.execute(f"SELECT COUNT(*) FROM {tbl('payer', name)} WHERE [LOAD_RUN_ID] <> ?", run_id).fetchone()[0]
    if other:
        raise LoaderError(f"{name}: {other} rows have a different LOAD_RUN_ID; a load ran during the export. "
                          "Nothing was written. Run the export again.")
    return table, cols


def sha256_of(path) -> str:
    """SHA-256 hex digest of a file."""
    h = hashlib.sha256()
    with open(path, "rb") as fh:
        for block in iter(lambda: fh.read(1 << 20), b""):
            h.update(block)
    return h.hexdigest()


def manifest_path(date_text: str):
    """Path of the manifest for an export date."""
    return MANIFEST_DIR / f"manifest_{date_text}.json"


def write_manifest(manifest: dict, date_text: str) -> None:
    """Write the manifest (via a temporary file in the same folder, then replaced)."""
    MANIFEST_DIR.mkdir(parents=True, exist_ok=True)
    final = manifest_path(date_text)
    tmp = final.with_suffix(".json.tmp")
    tmp.write_text(json.dumps(manifest, indent=2), encoding="utf-8")
    tmp.replace(final)
    log.info("Manifest written: %s", rel_path(final))


def swap_into_place(names: list, tmp_dir, date_text: str, run_id: str) -> None:
    """Two-phase swap: rename old folders aside, move new files in; restore everything on failure."""
    renamed, created = [], []
    try:
        for name in names:                                  # phase a: old export aside (not deleted yet)
            target = EXPORT_DIR / name / f"export_date={date_text}"
            if target.exists():
                old = EXPORT_DIR / name / f"_old_export_date={date_text}_{run_id}"
                target.rename(old)
                renamed.append((target, old))
        for name in names:                                  # phase b: new files in
            target = EXPORT_DIR / name / f"export_date={date_text}"
            target.mkdir(parents=True)
            created.append(target)
            shutil.move(str(tmp_dir / name / f"{name}.parquet"), str(target / f"{name}.parquet"))
    except OSError as exc:
        for target in created:                              # phase c: roll back
            shutil.rmtree(target, ignore_errors=True)
        for target, old in renamed:
            try:
                old.rename(target)
            except OSError:
                log.error("Could not restore %s from %s; restore it by hand.", rel_path(target), rel_path(old))
        raise LoaderError(f"Export not applied: {name} is locked or in use. Close any program using the "
                          f"files and run the export again. ({type(exc).__name__})") from None


def export_all(datasets: list, version, only=None) -> int:
    """Export all datasets (or one) to Parquet, all or nothing, then write the manifest."""
    targets = [d for d in datasets if only is None or d["name"] == only]
    if not targets:
        raise LoaderError(f"unknown dataset '{only}'")
    export_run_id = str(uuid.uuid4())
    now = datetime.now().replace(microsecond=0)
    date_text = f"{now:%Y-%m-%d}"
    tmp_dir = EXPORT_DIR / f"_tmp_{export_run_id}"
    entries = {}
    conn = connect(autocommit=True)
    try:
        cur = conn.cursor()
        for ds in targets:                                  # fail on a missing table before anything else
            table_columns(cur, ds["name"])
        source_run = safe_run_id(latest_loads(cur, [d["name"] for d in targets]))
        log.info("Export run %s (%s): %d dataset(s), source load run %s",
                 export_run_id, date_text, len(targets), source_run)

        existing = None
        if only is not None and manifest_path(date_text).exists():
            existing = json.loads(manifest_path(date_text).read_text(encoding="utf-8"))
            if existing.get("source_load_run_id") != source_run:
                raise LoaderError("The manifest of today comes from a different load run. "
                                  "Run a full export: python src/common/sqlserver_exporter.py export")

        tmp_dir.mkdir(parents=True)
        for ds in targets:
            name = ds["name"]
            table, cols = read_table(cur, ds, source_run)
            path = tmp_dir / name / f"{name}.parquet"
            path.parent.mkdir(parents=True)
            pq.write_table(table, path, compression="snappy")
            final_rel = rel_path(EXPORT_DIR / name / f"export_date={date_text}" / f"{name}.parquet")
            written = pq.read_schema(path)                  # describe the file AS WRITTEN, not the in-memory table
            entries[name] = {
                "file": final_rel, "rows": pq.read_metadata(path).num_rows, "bytes": path.stat().st_size,
                "sha256": sha256_of(path),
                "columns": [{"name": c["name"], "sql_type": sql_type_text(c),
                             "parquet_type": str(written.field(c["name"]).type),
                             "nullable": written.field(c["name"]).nullable}
                            for c in cols],
            }
            log.info("%-22s read %d rows, %d columns", name, entries[name]["rows"], len(cols))

        swap_into_place(list(entries), tmp_dir, date_text, export_run_id)

        datasets_entry = dict(existing["datasets"]) if existing else {}
        datasets_entry.update(entries)
        write_manifest({
            "export_run_id": export_run_id, "export_date": date_text, "exported_at": now.isoformat(),
            "config_version": str(version), "source": "SQL Server payer schema",
            "source_load_run_id": source_run,
            "datasets": dict(sorted(datasets_entry.items(), key=lambda kv: next(
                (d["order"] for d in datasets if d["name"] == kv[0]), 9999))),
        }, date_text)
        for name in entries:                                # manifest is written: old files can go
            old = EXPORT_DIR / name / f"_old_export_date={date_text}_{export_run_id}"
            if old.exists():
                shutil.rmtree(old, ignore_errors=True)
    finally:
        conn.close()
        if tmp_dir.exists():
            shutil.rmtree(tmp_dir, ignore_errors=True)

    for name, e in entries.items():
        log.info("  %-22s rows=%-6d bytes=%d", name, e["rows"], e["bytes"])
    log.info("EXPORT: SUCCESS (%d dataset(s))", len(entries))
    return 0


# --------------------------------------------------------------------------- #
# Verify
# --------------------------------------------------------------------------- #
def warn_incomplete_and_leftovers(manifest: dict) -> None:
    """WARN about configured datasets missing from the manifest and leftover _tmp_/_old_ folders (never deletes)."""
    try:
        configured = [d["name"] for d in load_settings()[0]]
        missing = [n for n in configured if n not in manifest["datasets"]]
        if missing:
            log.warning("manifest is incomplete for Bronze: missing %s; run a full export", ", ".join(missing))
    except LoaderError as exc:
        log.warning("cannot check manifest completeness: %s", exc)
    if EXPORT_DIR.exists():
        for p in sorted(EXPORT_DIR.glob("_tmp_*")) + sorted(EXPORT_DIR.glob("*/_old_export_date=*")):
            log.warning("leftover from an interrupted run: %s", rel_path(p))


def verify(date_text: str) -> int:
    """Check every dataset in the manifest of `date_text` against its file and SQL Server."""
    path = manifest_path(date_text)
    if not path.exists():
        raise LoaderError(f"No manifest for {date_text}: {rel_path(path)}. Run the export first.")
    manifest = json.loads(path.read_text(encoding="utf-8"))
    run_id = manifest["source_load_run_id"]
    warn_incomplete_and_leftovers(manifest)
    all_ok = True
    conn = connect(autocommit=True)
    try:
        cur = conn.cursor()
        for name, entry in manifest["datasets"].items():
            problems, note = [], ""
            file = (PROJECT_ROOT / entry["file"]).resolve()
            if EXPORT_DIR.resolve() not in file.parents:
                problems.append("file path is outside data/export/payer")
            elif not file.exists():
                problems.append("file missing")
            else:
                size = file.stat().st_size
                if size != entry["bytes"]:
                    problems.append(f"bytes {size} != manifest {entry['bytes']}")
                if sha256_of(file) != entry["sha256"]:
                    problems.append("sha256 differs from manifest")
                try:
                    rows = pq.read_metadata(file).num_rows
                    if rows != entry["rows"]:
                        problems.append(f"parquet rows {rows} != manifest {entry['rows']}")
                    actual = [(f.name, str(f.type), f.nullable) for f in pq.read_schema(file)]
                    expected = [(c["name"], c["parquet_type"], c["nullable"]) for c in entry["columns"]]
                    if actual != expected:
                        problems.append("parquet schema differs from manifest")
                except Exception as exc:
                    problems.append(f"cannot read parquet: {type(exc).__name__}")
            try:
                count, other = cur.execute(
                    f"SELECT COUNT(*), COALESCE(SUM(CASE WHEN [LOAD_RUN_ID] <> ? THEN 1 ELSE 0 END), 0) "
                    f"FROM {tbl('payer', name)}", run_id).fetchone()
                if other:
                    log.warning("%s: source reloaded since export; SQL count not compared", name)
                    note = " (SQL count not compared)"
                elif count != entry["rows"]:
                    problems.append(f"SQL rows {count} != manifest {entry['rows']}")
            except Exception as exc:
                problems.append(f"SQL check failed: {scrub(exc)}")
            all_ok &= not problems
            log.info("%-22s %s rows=%d bytes=%d%s%s", name, "PASS" if not problems else "FAIL",
                     entry["rows"], entry["bytes"], note, "" if not problems else " | " + "; ".join(problems))
    finally:
        conn.close()
    log.info("VERIFY: %s", "PASS" if all_ok else "FAIL")
    return 0 if all_ok else 1


# --------------------------------------------------------------------------- #
# Main
# --------------------------------------------------------------------------- #
def main() -> int:
    """Entry point: parse the subcommand and run it. Exit code 0 on success, 1 on failure."""
    parser = argparse.ArgumentParser(description="Export the SQL Server payer tables to Parquet and verify them.")
    sub = parser.add_subparsers(dest="command", required=True)
    p_exp = sub.add_parser("export", help="export payer tables to Parquet (read only)")
    p_exp.add_argument("--dataset", help="export only this dataset")
    p_ver = sub.add_parser("verify", help="verify an export against its manifest and SQL Server")
    p_ver.add_argument("--date", help="export date YYYY-MM-DD (default today)")
    args = parser.parse_args()

    setup_logging()
    try:
        if args.command == "verify":
            date_text = args.date or f"{datetime.now():%Y-%m-%d}"
            try:
                datetime.strptime(date_text, "%Y-%m-%d")
            except ValueError:
                raise LoaderError("--date must look like YYYY-MM-DD")
            return verify(date_text)
        datasets, version = load_settings()
        if args.dataset and args.dataset not in {d["name"] for d in datasets}:
            raise LoaderError(f"unknown dataset '{args.dataset}'")
        return export_all(datasets, version, args.dataset)
    except LoaderError as exc:
        log.error("%s", exc)
    except Exception as exc:  # database or unexpected errors: never print row values
        log.error("%s failed: %s", args.command, scrub(exc))
    return 1


if __name__ == "__main__":
    sys.exit(main())
