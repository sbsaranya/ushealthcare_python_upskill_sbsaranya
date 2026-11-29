"""SQL Server raw loader for the us-healthcare-de project (config-driven).

Skill version: v1.2 (see .claude/skills/sqlserver-raw-loader/SKILL.md, Change log).

Generates DDL for every dataset in config/datasets.yaml (staging, typed payer tables,
keys, foreign keys, load log), creates the tables, loads the raw CSV files in dependency
order (full reload, one transaction) and verifies the load.

Usage (from project root):
    python src/common/schema_reader.py                         # refresh schema files first
    python src/common/sqlserver_loader.py ddl                  # write sql/ddl/*.sql (no database access)
    python src/common/sqlserver_loader.py create               # run the DDL files (safe to re-run)
    python src/common/sqlserver_loader.py create --rebuild     # drop and recreate stg/payer tables
    python src/common/sqlserver_loader.py load                 # full reload of all datasets
    python src/common/sqlserver_loader.py load --dataset plan  # reload one dataset
    python src/common/sqlserver_loader.py verify               # check counts and keys

Connections come only from db_config.get_sql_connection(). Requires: pip install pyodbc pandas pyyaml
"""

import argparse
import logging
import re
import sys
import uuid
from dataclasses import dataclass, field
from datetime import datetime
from pathlib import Path

import json

try:
    from schema_reader import (  # reused so header mapping and type conversion are identical
        PROJECT_ROOT, SCHEMA_DIR, LOG_DIR, DEFAULT_CONFIG, DEFAULT_CSV_DIR,
        load_config, validate_config, build_rules, load_raw, standardize_headers,
        cast_value, mask, rel_path,
    )
except ImportError as exc:
    raise SystemExit(f"ERROR: cannot import from src/common/schema_reader.py: {exc}")

DDL_DIR = PROJECT_ROOT / "sql" / "ddl"
LOG_FILE = LOG_DIR / f"sqlserver_loader_{datetime.now():%Y-%m-%d}.log"

SCHEMAS = ("stg", "payer", "etl")
LENGTH_STEPS = (50, 100, 255, 500, 1000, 4000)
BATCH_SIZE = 2000
MIN_SENSITIVE_LEN = 4
IDENT_RE = re.compile(r"^[A-Za-z0-9_]+$")

SQL_TYPES = {
    "date": "DATE",
    "integer": "INT",
    "decimal": "DECIMAL(18,2)",
    "currency": "DECIMAL(18,2)",
    "percent": "DECIMAL(5,4)",
}

log = logging.getLogger("sqlserver_loader")

# value -> masked value, for every sensitive value in the current batch (memory only)
_SENSITIVE = {}


class LoaderError(Exception):
    """A problem with the data, config or run that the user must fix (message is safe to print)."""


@dataclass
class Dataset:
    """Everything the loader needs to know about one configured dataset."""

    name: str
    order: int
    stem: str
    columns: list                      # [{"name", "type", "nullable"}] in schema-file order
    pk: list
    uqs: list
    rels: list                         # [{"column", "ref_dataset", "ref_column"}]
    rules: object
    csv_path: Path
    schema_path: Path
    lengths: dict = field(default_factory=dict)   # string column -> own NVARCHAR length (from CSV)
    types: dict = field(default_factory=dict)     # column -> final SQL type (foreign keys copy the referenced column)

    @property
    def source_file(self) -> str:
        """Project-relative CSV path with forward slashes."""
        return rel_path(self.csv_path)


@dataclass
class Prepared:
    """A dataset read and validated, ready to insert."""

    ds: Dataset
    raw_rows: list
    typed_rows: list

    @property
    def name(self) -> str:
        return self.ds.name


# --------------------------------------------------------------------------- #
# Logging and masking
# --------------------------------------------------------------------------- #
def scrub(text) -> str:
    """Mask every sensitive value of the current batch inside `text` (longest values first)."""
    out = str(text)
    for value in sorted(_SENSITIVE, key=len, reverse=True):
        if value in out:
            out = out.replace(value, _SENSITIVE[value])
    return out


class ScrubFilter(logging.Filter):
    """Logging filter that masks sensitive values in every record."""

    def filter(self, record: logging.LogRecord) -> bool:
        record.msg = scrub(record.getMessage())
        record.args = ()
        return True


def setup_logging() -> None:
    """Log to console and to config/logs/sqlserver_loader_<date>.log."""
    LOG_DIR.mkdir(parents=True, exist_ok=True)
    log.setLevel(logging.INFO)
    log.handlers.clear()
    fmt = logging.Formatter("%(asctime)s %(levelname)s %(message)s")
    for handler in (logging.StreamHandler(sys.stdout), logging.FileHandler(LOG_FILE, encoding="utf-8")):
        handler.setFormatter(fmt)
        handler.addFilter(ScrubFilter())
        log.addHandler(handler)


def q(identifier: str) -> str:
    """Quote a trusted identifier (schema/table/column/constraint) for SQL Server; reject odd characters."""
    if not IDENT_RE.match(identifier):
        raise LoaderError(f"unsafe identifier in config or schema: {identifier!r}")
    return f"[{identifier}]"


def tbl(schema: str, name: str) -> str:
    """Fully bracketed table name, e.g. [payer].[plan]."""
    return f"{q(schema)}.{q(name)}"


# --------------------------------------------------------------------------- #
# Settings and schema
# --------------------------------------------------------------------------- #
def schema_for(name: str, ds: dict) -> tuple:
    """Return (schema dict, schema path, csv path) for a dataset; stop if missing or stale."""
    stem = ds["file_stem"]
    schema_path = SCHEMA_DIR / f"{stem}_csv_schema.json"
    csv_path = DEFAULT_CSV_DIR / f"{stem}.csv"
    if not csv_path.exists():
        raise LoaderError(f"{name}: CSV file not found: {rel_path(csv_path)}")
    if not schema_path.exists() or schema_path.stat().st_mtime < csv_path.stat().st_mtime:
        raise LoaderError("Run the schema reader first: python src/common/schema_reader.py "
                          f"(schema missing or older than its CSV for dataset '{name}')")
    return json.loads(schema_path.read_text(encoding="utf-8")), schema_path, csv_path


def load_settings(config_path: Path = DEFAULT_CONFIG) -> tuple:
    """Load config and build the Dataset list in load order. Returns (datasets, config version)."""
    cfg = load_config(config_path)
    valid = validate_config(cfg)
    if len(valid) != len(cfg["datasets"]):
        raise LoaderError("config/datasets.yaml has invalid datasets (see errors above)")
    datasets = []
    for name, ds in sorted(valid.items(), key=lambda kv: kv[1].get("load_order", 9999)):
        pk = ds.get("primary_key")
        if not pk:
            raise LoaderError(f"dataset '{name}' has no primary_key in config/datasets.yaml")
        schema, schema_path, csv_path = schema_for(name, ds)
        columns = [{"name": c["name"], "type": c["inferred_type"], "nullable": bool(c.get("nullable", True))}
                   for c in schema["columns"]]
        names = {c["name"] for c in columns}
        for col in list(pk) + [c for uq in ds.get("unique_keys") or [] for c in uq]:
            if col not in names:
                raise LoaderError(f"{name}: key column {col} is not in the schema file")
        rels = []
        for rel in ds.get("relationships") or []:
            ref_ds, _, ref_col = str(rel["references"]).partition(".")
            if ref_ds not in valid:
                raise LoaderError(f"{name}: relationship references unknown dataset '{ref_ds}'")
            if rel["column"] not in names:
                raise LoaderError(f"{name}: relationship column {rel['column']} is not in the schema file")
            rels.append({"column": rel["column"], "ref_dataset": ref_ds, "ref_column": ref_col})
        datasets.append(Dataset(
            name=name, order=ds.get("load_order", 9999), stem=ds["file_stem"], columns=columns,
            pk=list(pk), uqs=[list(u) for u in ds.get("unique_keys") or []], rels=rels,
            rules=build_rules(cfg, name, ds), csv_path=csv_path, schema_path=schema_path,
        ))
    by_name = {d.name: d for d in datasets}
    for d in datasets:                       # a relationship may only point at itself or an earlier load_order
        for rel in d.rels:
            target = by_name[rel["ref_dataset"]]
            if target.name != d.name and target.order >= d.order:
                raise LoaderError(f"{d.name}.{rel['column']} references {target.name} (load_order {target.order}), "
                                  f"which loads after {d.name} (load_order {d.order}). "
                                  f"Give the referenced dataset a lower load_order.")
    for d in datasets:                       # referenced column must be a PK or unique key
        for rel in d.rels:
            target = by_name[rel["ref_dataset"]]
            allowed = [target.pk] + target.uqs
            if [rel["ref_column"]] not in allowed:
                raise LoaderError(f"{d.name}.{rel['column']} references {target.name}.{rel['ref_column']}, "
                                  "which is not that table's primary key or a unique key")
    prepare_types(datasets)
    return datasets, cfg.get("version")


# --------------------------------------------------------------------------- #
# DDL
# --------------------------------------------------------------------------- #
def nvarchar_length(max_len: int) -> int:
    """Smallest of 50/100/255/500/1000/4000 that is at least 2 x the longest value (4000 if over 2000)."""
    if max_len > 4000:
        raise LoaderError(f"a value of {max_len} characters exceeds NVARCHAR(4000)")
    for step in LENGTH_STEPS:
        if 2 * max_len <= step:
            return step
    return 4000


def read_standardized(ds: Dataset):
    """Read the CSV as strings and standardize its headers; check columns match the schema file."""
    df, _ = load_raw(ds.csv_path, "csv")
    df, _ = standardize_headers(df, ds.rules, ds.csv_path.name)
    expected = [c["name"] for c in ds.columns]
    if set(df.columns) != set(expected):
        diff = sorted(set(df.columns) ^ set(expected))
        raise LoaderError(f"{ds.name}: CSV columns do not match the schema file ({', '.join(diff)}). "
                          "Run the schema reader first: python src/common/schema_reader.py")
    return df[expected]


def set_lengths(ds: Dataset, df) -> None:
    """Record the NVARCHAR length of every string column from the longest CSV value."""
    for col in ds.columns:
        if col["type"] == "string":
            longest = max((len(v) for v in df[col["name"]] if isinstance(v, str)), default=0)
            ds.lengths[col["name"]] = nvarchar_length(longest)


def own_type(ds: Dataset, col: dict) -> str:
    """SQL type of a column from its own data (before foreign key columns copy the referenced type)."""
    return f"NVARCHAR({ds.lengths[col['name']]})" if col["type"] == "string" else SQL_TYPES[col["type"]]


def resolved_type(ds: Dataset, name: str, by_name: dict, seen: tuple = ()) -> str:
    """SQL type of a column; a foreign key column takes the exact type of the column it references."""
    rel = next((r for r in ds.rels if r["column"] == name), None)
    if rel is None:
        return own_type(ds, next(c for c in ds.columns if c["name"] == name))
    if (ds.name, name) in seen:
        raise LoaderError(f"{ds.name}.{name}: circular foreign key chain")
    return resolved_type(by_name[rel["ref_dataset"]], rel["ref_column"], by_name, seen + ((ds.name, name),))


def prepare_types(datasets: list) -> None:
    """Read every CSV to size text columns, then resolve the final SQL type of every column."""
    for ds in datasets:
        set_lengths(ds, read_standardized(ds))
    by_name = {d.name: d for d in datasets}
    for ds in datasets:
        ds.types = {c["name"]: resolved_type(ds, c["name"], by_name) for c in ds.columns}


def final_length(ds: Dataset, column: str):
    """NVARCHAR length of a column's FINAL SQL type (the type written in the DDL); None if not text."""
    match = re.fullmatch(r"NVARCHAR\((\d+)\)", ds.types[column])
    return int(match.group(1)) if match else None


def column_ddl(col: dict, ds: Dataset) -> str:
    """One payer-table column definition: NOT NULL only on primary key columns."""
    not_null = col["name"] in ds.pk
    return f"    {q(col['name'])} {ds.types[col['name']]} {'NOT NULL' if not_null else 'NULL'}"


AUDIT_DDL = [
    "    [LOAD_RUN_ID] UNIQUEIDENTIFIER NOT NULL",
    "    [LOAD_TS] DATETIME2(0) NOT NULL",
    "    [SOURCE_FILE] NVARCHAR(255) NOT NULL",
]


def header_comment(title: str, version) -> str:
    """Comment block at the top of each generated DDL file."""
    return (f"-- {title}\n-- Generated {datetime.now():%Y-%m-%d %H:%M} from config/datasets.yaml (version {version})\n"
            "-- generated by sqlserver_loader.py - do not edit by hand\n\n")


def generate_ddl(datasets: list, version) -> dict:
    """Build the text of every DDL file. Returns {file name: text}."""
    go = "\nGO\n\n"
    files = {}

    stmts = [f"IF NOT EXISTS (SELECT 1 FROM sys.schemas WHERE name = N'{s}') EXEC(N'CREATE SCHEMA {q(s)}');"
             for s in SCHEMAS]
    files["00_schemas.sql"] = header_comment("Schemas", version) + go.join(stmts) + "\nGO\n"

    log_table = (
        "IF OBJECT_ID(N'[etl].[load_log]', N'U') IS NULL\nCREATE TABLE [etl].[load_log] (\n"
        "    [LOAD_LOG_ID] INT IDENTITY(1,1) NOT NULL CONSTRAINT [PK_load_log] PRIMARY KEY,\n"
        "    [LOAD_RUN_ID] UNIQUEIDENTIFIER NOT NULL,\n    [DATASET] NVARCHAR(100) NOT NULL,\n"
        "    [SOURCE_FILE] NVARCHAR(255) NULL,\n    [ROWS_READ] INT NULL,\n    [ROWS_LOADED] INT NULL,\n"
        "    [STATUS] NVARCHAR(20) NOT NULL,\n    [ERROR_MESSAGE] NVARCHAR(2000) NULL,\n"
        "    [STARTED_AT] DATETIME2(0) NOT NULL,\n    [ENDED_AT] DATETIME2(0) NULL\n);"
    )
    files["01_etl_load_log.sql"] = header_comment("Load log", version) + log_table + "\nGO\n"

    stg, payer, fks = [], [], []
    by_name = {d.name: d for d in datasets}
    for ds in datasets:
        cols = [f"    {q(c['name'])} NVARCHAR(4000) NULL" for c in ds.columns] + AUDIT_DDL
        stg.append(f"IF OBJECT_ID(N'{tbl('stg', ds.name)}', N'U') IS NULL\nCREATE TABLE {tbl('stg', ds.name)} (\n"
                   + ",\n".join(cols) + "\n);")

        cols = [column_ddl(c, ds) for c in ds.columns] + AUDIT_DDL
        cols.append(f"    CONSTRAINT {q('PK_' + ds.name)} PRIMARY KEY ({', '.join(q(c) for c in ds.pk)})")
        for n, uq in enumerate(ds.uqs, start=1):
            cols.append(f"    CONSTRAINT {q(f'UQ_{ds.name}_{n}')} UNIQUE ({', '.join(q(c) for c in uq)})")
        payer.append(f"IF OBJECT_ID(N'{tbl('payer', ds.name)}', N'U') IS NULL\nCREATE TABLE {tbl('payer', ds.name)} (\n"
                     + ",\n".join(cols) + "\n);")

        for rel in ds.rels:
            fk = f"FK_{ds.name}_{rel['column']}"
            fks.append(
                f"IF NOT EXISTS (SELECT 1 FROM sys.foreign_keys WHERE name = N'{fk}' "
                f"AND parent_object_id = OBJECT_ID(N'{tbl('payer', ds.name)}'))\n"
                f"ALTER TABLE {tbl('payer', ds.name)} ADD CONSTRAINT {q(fk)} FOREIGN KEY ({q(rel['column'])}) "
                f"REFERENCES {tbl('payer', rel['ref_dataset'])} ({q(rel['ref_column'])});"
                f"\n-- types: {ds.name}.{rel['column']} {ds.types[rel['column']]} -> "
                f"{rel['ref_dataset']}.{rel['ref_column']} {by_name[rel['ref_dataset']].types[rel['ref_column']]}")
    files["02_stg_tables.sql"] = header_comment("Staging tables (raw text)", version) + go.join(stg) + "\nGO\n"
    files["03_payer_tables.sql"] = header_comment("Payer tables (typed)", version) + go.join(payer) + "\nGO\n"
    files["04_foreign_keys.sql"] = header_comment("Foreign keys", version) + go.join(fks) + "\nGO\n"
    return files


def write_ddl(datasets: list, version) -> list:
    """Write the DDL files to sql/ddl/ and return their paths."""
    DDL_DIR.mkdir(parents=True, exist_ok=True)
    paths = []
    for fname, text in generate_ddl(datasets, version).items():
        path = DDL_DIR / fname
        path.write_text(text, encoding="utf-8")
        paths.append(path)
        log.info("DDL written: %s", rel_path(path))
    return paths


def connect(autocommit: bool = False):
    """Open a database connection through db_config (never builds a connection string here)."""
    try:
        from db_config import get_sql_connection
    except ImportError as exc:
        raise LoaderError(f"cannot import get_sql_connection from src/common/db_config.py: {exc}")
    conn = get_sql_connection()
    conn.autocommit = autocommit
    return conn


def run_ddl(conn, paths: list) -> None:
    """Execute the DDL files batch by batch (batches are separated by a line containing only GO)."""
    cur = conn.cursor()
    for path in paths:
        batches = re.split(r"^\s*GO\s*$", path.read_text(encoding="utf-8"), flags=re.MULTILINE)
        for batch in (b.strip() for b in batches):
            if batch and not all(line.startswith("--") or not line.strip() for line in batch.splitlines()):
                cur.execute(batch)
        log.info("DDL executed: %s", rel_path(path))
    conn.commit()


def rebuild_drop(conn, datasets: list) -> None:
    """Drop all payer and stg tables (children first). etl.load_log is kept."""
    cur = conn.cursor()
    for ds in reversed(datasets):
        cur.execute(f"DROP TABLE IF EXISTS {tbl('payer', ds.name)}")
    for ds in reversed(datasets):
        cur.execute(f"DROP TABLE IF EXISTS {tbl('stg', ds.name)}")
    conn.commit()
    log.info("Dropped %d payer and %d stg tables", len(datasets), len(datasets))


def warn_existing(conn, datasets: list) -> None:
    """Remind the user that existing tables are skipped by create (use --rebuild to apply DDL changes)."""
    cur = conn.cursor()
    existing = [f"{s}.{d.name}" for d in datasets for s in ("stg", "payer")
                if cur.execute("SELECT OBJECT_ID(?, N'U')", tbl(s, d.name)).fetchone()[0] is not None]
    if existing:
        log.warning("%d tables already exist and will be SKIPPED (their definitions are not changed). "
                    "If the DDL changed (types, lengths, NULL rules), run: "
                    "python src/common/sqlserver_loader.py create --rebuild", len(existing))


def cmd_create(datasets: list, version, rebuild: bool) -> int:
    """Generate the DDL files and run them; --rebuild drops the tables first (typed confirmation)."""
    paths = write_ddl(datasets, version)
    if rebuild:
        if input("This DROPS every stg and payer table and its data. Type REBUILD to continue: ").strip() != "REBUILD":
            log.error("Rebuild cancelled; nothing was dropped.")
            return 1
    conn = connect()
    try:
        if rebuild:
            rebuild_drop(conn, datasets)
        else:
            warn_existing(conn, datasets)
        run_ddl(conn, paths)
    finally:
        conn.close()
    log.info("CREATE: done (%d datasets)", len(datasets))
    return 0


# --------------------------------------------------------------------------- #
# Reading and validating CSVs
# --------------------------------------------------------------------------- #
def read_dataset(ds: Dataset) -> Prepared:
    """Read one CSV, check it against the schema file and convert every value with cast_value."""
    df = read_standardized(ds)
    names = [c["name"] for c in ds.columns]
    for col in names:                                  # remember sensitive values for log masking
        if col in ds.rules.sensitive:
            for v in df[col]:
                if isinstance(v, str) and len(v) >= MIN_SENSITIVE_LEN:
                    _SENSITIVE[v] = mask(v, ds.rules.visible)

    def shown(col, value):
        return mask(value, ds.rules.visible) if col in ds.rules.sensitive else value

    pk_idx = [names.index(c) for c in ds.pk]
    raw_rows, typed_rows = [], []
    for rownum, values in enumerate(df.itertuples(index=False, name=None), start=2):  # row 1 = header
        raw = tuple(v if isinstance(v, str) else None for v in values)
        typed = []
        for col, text in zip(ds.columns, raw):
            if text is None:
                if col["name"] in ds.pk:
                    raise LoaderError(f"{ds.name}: row {rownum} has a blank primary key value in column {col['name']}")
                typed.append(None)
                continue
            limit = final_length(ds, col["name"])
            if limit is not None and len(text) > limit:
                raise LoaderError(f"{ds.name}: row {rownum} column {col['name']} is {len(text)} characters, "
                                  f"longer than NVARCHAR({limit})")
            try:
                typed.append(cast_value(text, col["type"]))
            except ValueError:
                key = ", ".join(str(shown(ds.pk[i], raw[j])) for i, j in enumerate(pk_idx))
                raise LoaderError(f"{ds.name}: row {rownum} (key {key}) column {col['name']} cannot be "
                                  f"converted to {col['type']} (value {shown(col['name'], text)})")
        raw_rows.append(raw)
        typed_rows.append(tuple(typed))
    log.info("%s: read %d rows from %s", ds.name, len(raw_rows), ds.source_file)
    return Prepared(ds, raw_rows, typed_rows)


def order_self_referencing(ds: Dataset, rows: list) -> list:
    """Order rows so referenced rows come before the rows that reference them (self-references)."""
    refs = [(r["column"], r["ref_column"]) for r in ds.rels if r["ref_dataset"] == ds.name]
    if not refs:
        return rows
    idx = {c["name"]: i for i, c in enumerate(ds.columns)}
    present = {ref: {r[idx[ref]] for r in rows} for _, ref in refs}
    done = {ref: set() for _, ref in refs}
    remaining, ordered = list(rows), []
    while remaining:
        ready = [r for r in remaining
                 if all(r[idx[c]] is None or r[idx[c]] not in present[ref] or r[idx[c]] in done[ref]
                        for c, ref in refs)]
        if not ready:
            raise LoaderError(f"{ds.name}: self-reference cycle among {len(remaining)} rows; cannot order the load")
        ready_ids = {id(r) for r in ready}
        remaining = [r for r in remaining if id(r) not in ready_ids]
        for r in ready:
            for _, ref in refs:
                done[ref].add(r[idx[ref]])
        ordered.extend(ready)
    return ordered


# --------------------------------------------------------------------------- #
# Load
# --------------------------------------------------------------------------- #
def insert_rows(cur, table: str, ds: Dataset, rows: list, typed: bool, run_id: str, ts) -> int:
    """Insert rows with a parameterized, fast_executemany statement in batches. Returns rows inserted."""
    import pyodbc
    cols = [c["name"] for c in ds.columns]
    sizes = []
    for c in ds.columns:
        if not typed or c["type"] == "string":
            sizes.append((pyodbc.SQL_WVARCHAR, final_length(ds, c["name"]) if typed else 4000, 0))
        elif c["type"] == "date":
            sizes.append((pyodbc.SQL_TYPE_DATE, 0, 0))
        elif c["type"] == "integer":
            sizes.append((pyodbc.SQL_INTEGER, 0, 0))
        elif c["type"] == "percent":
            sizes.append((pyodbc.SQL_DECIMAL, 5, 4))
        else:
            sizes.append((pyodbc.SQL_DECIMAL, 18, 2))
    sizes += [(pyodbc.SQL_WVARCHAR, 36, 0), (pyodbc.SQL_TYPE_TIMESTAMP, 0, 0), (pyodbc.SQL_WVARCHAR, 255, 0)]
    all_cols = cols + ["LOAD_RUN_ID", "LOAD_TS", "SOURCE_FILE"]
    sql = (f"INSERT INTO {table} ({', '.join(q(c) for c in all_cols)}) "
           f"VALUES ({', '.join('?' for _ in all_cols)})")
    extra = (run_id, ts, ds.source_file)
    for start in range(0, len(rows), BATCH_SIZE):
        cur.setinputsizes(sizes)
        cur.executemany(sql, [tuple(r) + extra for r in rows[start:start + BATCH_SIZE]])
    return len(rows)


def write_load_log(entries: list) -> None:
    """Write etl.load_log rows in a separate short transaction (after commit or rollback)."""
    try:
        conn = connect()
        try:
            cur = conn.cursor()
            for e in entries:
                cur.execute(
                    "INSERT INTO [etl].[load_log] ([LOAD_RUN_ID], [DATASET], [SOURCE_FILE], [ROWS_READ], [ROWS_LOADED], "
                    "[STATUS], [ERROR_MESSAGE], [STARTED_AT], [ENDED_AT]) VALUES (?,?,?,?,?,?,?,?,?)",
                    e["run_id"], e["dataset"], e["source_file"], e["rows_read"], e["rows_loaded"],
                    e["status"], (scrub(e["error"])[:2000] if e["error"] else None), e["started"], e["ended"])
            conn.commit()
        finally:
            conn.close()
    except Exception as exc:
        log.error("Could not write etl.load_log: %s", scrub(exc))


def preflight(conn, prepared: list, datasets: list, only) -> None:
    """Check the tables exist and (for --dataset) that no other dataset holds rows referencing it."""
    cur = conn.cursor()
    for p in prepared:
        for schema in ("stg", "payer"):
            if cur.execute("SELECT OBJECT_ID(?, N'U')", tbl(schema, p.name)).fetchone()[0] is None:
                raise LoaderError(f"table {schema}.{p.name} does not exist. "
                                  "Run: python src/common/sqlserver_loader.py create")
    if only:
        dependents = sorted({d.name for d in datasets if d.name != only
                             for r in d.rels if r["ref_dataset"] == only})
        if dependents:
            log.warning("Datasets that reference %s: %s", only, ", ".join(dependents))
        for dep in dependents:
            if cur.execute(f"SELECT COUNT(*) FROM {tbl('payer', dep)}").fetchone()[0] > 0:
                raise LoaderError(f"payer.{dep} has rows that reference {only}. "
                                  "Run a full load instead: python src/common/sqlserver_loader.py load")


def full_reload(datasets: list, only=None) -> int:
    """Reload all datasets (or one) in ONE transaction; roll back everything on any failure."""
    targets = [d for d in datasets if only is None or d.name == only]
    prepared = [read_dataset(d) for d in targets]       # validate all CSVs before touching the database
    run_id, started = str(uuid.uuid4()), datetime.now().replace(microsecond=0)
    log.info("Load run %s: %d datasets", run_id, len(prepared))

    conn = connect()
    entries = {p.name: {"run_id": run_id, "dataset": p.name, "source_file": p.ds.source_file,
                        "rows_read": len(p.raw_rows), "rows_loaded": 0, "status": "ROLLED_BACK",
                        "error": None, "started": started, "ended": None} for p in prepared}
    try:
        preflight(conn, prepared, datasets, only)
    except Exception:
        conn.close()
        raise

    failing, ok = None, False
    try:
        cur = conn.cursor()
        cur.fast_executemany = True
        for p in reversed(prepared):                    # children first; DELETE (TRUNCATE fails on FK targets)
            failing = p.name
            cur.execute(f"DELETE FROM {tbl('payer', p.name)}")
        for p in prepared:
            failing = p.name
            ts = datetime.now().replace(microsecond=0)
            cur.execute(f"TRUNCATE TABLE {tbl('stg', p.name)}")
            insert_rows(cur, tbl("stg", p.name), p.ds, p.raw_rows, False, run_id, ts)
            typed = order_self_referencing(p.ds, p.typed_rows)
            entries[p.name]["rows_loaded"] = insert_rows(cur, tbl("payer", p.name), p.ds, typed, True, run_id, ts)
            log.info("%s: loaded %d rows", p.name, entries[p.name]["rows_loaded"])
        conn.commit()
        ok = True
    except Exception as exc:
        conn.rollback()
        for e in entries.values():
            e["rows_loaded"] = 0
        if failing:
            entries[failing]["status"] = "FAILED"
            entries[failing]["error"] = scrub(exc)
        log.error("Load FAILED at %s; everything rolled back: %s", failing, scrub(exc))
    finally:
        conn.close()

    ended = datetime.now().replace(microsecond=0)
    for e in entries.values():
        e["ended"] = ended
        if ok:
            e["status"] = "SUCCESS"
    write_load_log(list(entries.values()))

    log.info("SUMMARY run %s", run_id)
    for p in prepared:
        e = entries[p.name]
        log.info("  %-22s read=%-6d loaded=%-6d %s", p.name, e["rows_read"], e["rows_loaded"], e["status"])
    log.info("LOAD: %s", "SUCCESS" if ok else "FAILED (rolled back)")
    return 0 if ok else 1


# --------------------------------------------------------------------------- #
# Verify
# --------------------------------------------------------------------------- #
def verify(datasets: list) -> int:
    """Check row counts, primary keys, foreign keys and the latest load status for every dataset."""
    conn = connect(autocommit=True)
    cur = conn.cursor()
    all_ok = True
    try:
        for ds in datasets:
            problems = []
            df, _ = load_raw(ds.csv_path, "csv")
            csv_count = len(df)
            if cur.execute("SELECT OBJECT_ID(?, N'U')", tbl("payer", ds.name)).fetchone()[0] is None:
                log.error("%-22s FAIL table payer.%s does not exist", ds.name, ds.name)
                all_ok = False
                continue
            db_count = cur.execute(f"SELECT COUNT(*) FROM {tbl('payer', ds.name)}").fetchone()[0]
            if csv_count != db_count:
                problems.append(f"row count csv={csv_count} db={db_count}")
            pk = ", ".join(q(c) for c in ds.pk)
            dups = cur.execute(f"SELECT COUNT(*) FROM (SELECT {pk} FROM {tbl('payer', ds.name)} "
                               f"GROUP BY {pk} HAVING COUNT(*) > 1) d").fetchone()[0]
            nulls = cur.execute(f"SELECT COUNT(*) FROM {tbl('payer', ds.name)} WHERE "
                                + " OR ".join(f"{q(c)} IS NULL" for c in ds.pk)).fetchone()[0]
            if dups or nulls:
                problems.append(f"primary key duplicates={dups} nulls={nulls}")
            for rel in ds.rels:
                fk = f"FK_{ds.name}_{rel['column']}"
                row = cur.execute("SELECT is_not_trusted, is_disabled FROM sys.foreign_keys WHERE name = ? "
                                  "AND parent_object_id = OBJECT_ID(?)", fk, tbl("payer", ds.name)).fetchone()
                if row is None:
                    problems.append(f"{fk} missing")
                elif row[0] or row[1]:
                    problems.append(f"{fk} not trusted or disabled")
            last = cur.execute("SELECT TOP 1 [STATUS] FROM [etl].[load_log] WHERE [DATASET] = ? "
                               "ORDER BY [LOAD_LOG_ID] DESC", ds.name).fetchone()
            status = last[0] if last else "NONE"
            if status != "SUCCESS":
                problems.append(f"latest load status {status}")
            all_ok &= not problems
            log.info("%-22s %s csv=%d db=%d pk_dups=%d pk_nulls=%d fks=%d last_load=%s%s",
                     ds.name, "PASS" if not problems else "FAIL", csv_count, db_count, dups, nulls,
                     len(ds.rels), status, "" if not problems else " | " + "; ".join(problems))
    finally:
        conn.close()
    log.info("VERIFY: %s", "PASS" if all_ok else "FAIL")
    return 0 if all_ok else 1


# --------------------------------------------------------------------------- #
# Main
# --------------------------------------------------------------------------- #
def main() -> int:
    """Entry point: parse the subcommand and run it. Exit code 0 on success, 1 on failure."""
    parser = argparse.ArgumentParser(description="Create, load and verify the SQL Server payer tables.")
    sub = parser.add_subparsers(dest="command", required=True)
    sub.add_parser("ddl", help="write DDL files to sql/ddl/ (no database access)")
    p_create = sub.add_parser("create", help="run the DDL files (safe to re-run)")
    p_create.add_argument("--rebuild", action="store_true", help="drop and recreate stg/payer tables")
    p_load = sub.add_parser("load", help="full reload of the raw CSV data")
    p_load.add_argument("--dataset", help="reload only this dataset")
    sub.add_parser("verify", help="check counts and keys")
    args = parser.parse_args()

    setup_logging()
    try:
        datasets, version = load_settings()
        if args.command == "ddl":
            write_ddl(datasets, version)
            return 0
        if args.command == "create":
            return cmd_create(datasets, version, args.rebuild)
        if args.command == "load":
            if args.dataset and args.dataset not in {d.name for d in datasets}:
                raise LoaderError(f"unknown dataset '{args.dataset}'")
            return full_reload(datasets, args.dataset)
        return verify(datasets)
    except LoaderError as exc:
        log.error("%s", exc)
    except Exception as exc:  # database or unexpected errors: never print row values
        log.error("%s failed: %s", args.command, scrub(exc))
    return 1


if __name__ == "__main__":
    sys.exit(main())
