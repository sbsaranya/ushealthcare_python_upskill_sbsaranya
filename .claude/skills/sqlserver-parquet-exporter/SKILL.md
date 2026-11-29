---
name: sqlserver-parquet-exporter
description: Use when the user wants to export the us-healthcare-de SQL Server payer tables to local Parquet files (the input for Bronze), or verify an export. Driven by config/datasets.yaml. Generates the exporter script once and reuses it.
---

# SQL Server Parquet Exporter (config-driven)

This skill produces ONE reusable Python script, `src/common/sqlserver_exporter.py`, that:
1. reads every `payer` table listed in `config/datasets.yaml` from SQL Server (read only),
2. writes one Parquet file per table into a Hive-style dated folder,
3. writes a manifest describing exactly what was exported, and
4. verifies an export against the manifest and SQL Server.

The script is generated ONCE. Every later use of this skill reuses the existing script.
A new dataset in `datasets.yaml` (already loaded by the loader) is exported with no code change.

## Step 0 - Check first (mandatory)

1. Look for `src/common/sqlserver_exporter.py`.
2. If it EXISTS:
   - Do NOT create, overwrite or regenerate it, and do NOT create copies with new names.
   - Tell the user it exists and give the commands (see Step 4).
   - Only edit it if the user explicitly says "regenerate", "update the script", "change the script"
     or "sync the script with the skill". Then read this SKILL.md and the existing script, list the
     rules the script does not yet follow (check the Change log first), edit the file in place,
     summarise the changes and give the commands.
3. If it does NOT exist, continue to Step 1.
4. Never edit `config/datasets.yaml`, `src/common/schema_reader.py`, `src/common/sqlserver_loader.py`,
   `src/common/db_config.py` or `.env` unless the user asks.
5. Never connect to the database or run the script yourself. The user runs it.

## Step 1 - Project structure (create only missing folders)

```
us-healthcare-de/
  config/
    datasets.yaml          <- dataset list and load_order (read-only for this script)
    logs/                  <- this script writes sqlserver_exporter_<date>.log here
  data/export/payer/       <- Parquet output (ignored by git: data/**)
    <dataset>/export_date=<YYYY-MM-DD>/<dataset>.parquet
    _manifests/manifest_<YYYY-MM-DD>.json
  src/common/
    db_config.py           <- existing; provides get_sql_connection()
    schema_reader.py       <- existing; reuse its functions, never modify it
    sqlserver_loader.py    <- existing; reuse its helpers, never modify it
    sqlserver_exporter.py  <- the script this skill generates
```

## Step 2 - The script `src/common/sqlserver_exporter.py`

### Dependencies and reuse
- `pyodbc`, `pyarrow`, `pyyaml` (pyarrow must be in requirements.txt). Do not use pandas to read SQL
  or to build the Parquet files: build them with pyarrow and an explicit schema (see Type mapping).
- Get connections ONLY through the loader's `connect()` (which uses `db_config.get_sql_connection()`).
  Never hardcode a server, database, user, password or driver. Never print connection strings,
  server names or database names.
- Import and reuse, never copy:
  - from `schema_reader.py`: `PROJECT_ROOT`, `LOG_DIR`, `DEFAULT_CONFIG`, `load_config`, `validate_config`,
    `build_rules`, `mask`, `rel_path`;
  - from `sqlserver_loader.py`: `q`, `tbl`, `connect`, `scrub`, `ScrubFilter`, `_SENSITIVE`, `LoaderError`.
  If one cannot be imported, stop with a clear error naming it. Importing the loader must not run it
  (it only runs under `if __name__ == "__main__"`).

### Command-line interface (subcommands)
```
python src/common/sqlserver_exporter.py export                      # export all datasets, today's date
python src/common/sqlserver_exporter.py export --dataset plan       # export one dataset
python src/common/sqlserver_exporter.py verify                      # verify today's export
python src/common/sqlserver_exporter.py verify --date 2026-11-29    # verify an earlier export
```

### Read only - never write to SQL Server
The exporter only runs `SELECT` statements. It never creates, alters, inserts, updates or deletes
anything in SQL Server, including `etl.load_log`. A consumer must never change its source system.
Use a connection with `autocommit = True` and no explicit transaction.

### Source of truth
- Dataset list and order: `config/datasets.yaml` (`load_config` + `validate_config`, ascending `load_order`).
- Columns, their order and their SQL types: the ACTUAL `payer` table in SQL Server, read from
  `sys.columns` / `sys.types` for `[payer].[<dataset>]` (name, type name, max_length, precision, scale,
  is_nullable), in `column_id` order. Never from the CSV or the schema files.
- If a configured dataset has no `payer` table, stop with:
  "payer.<dataset> does not exist. Run the loader first: python src/common/sqlserver_loader.py create".

### Safe-to-export check (before reading any data)
1. Read the latest `etl.load_log` row per dataset. Every dataset to export must have status `SUCCESS`,
   and all of them must share ONE `LOAD_RUN_ID` (for `--dataset`, that dataset's latest run).
   Otherwise stop with a clear message naming the datasets and their statuses.
2. That `LOAD_RUN_ID` is the export's `source_load_run_id`.
3. After reading each table, check that every row's `LOAD_RUN_ID` equals `source_load_run_id`
   (`SELECT COUNT(*) ... WHERE LOAD_RUN_ID <> ?`). If not, a load ran during the export: stop, write
   nothing, and tell the user to run the export again.

### Type mapping (SQL Server -> Parquet, explicit pyarrow schema)
| SQL Server | pyarrow type |
|---|---|
| `nvarchar`, `varchar`, `nchar`, `char` | `pa.string()` |
| `uniqueidentifier` | `pa.string()` (lower-case text form) |
| `date` | `pa.date32()` |
| `int` | `pa.int32()` |
| `bigint` | `pa.int64()` |
| `decimal(p,s)`, `numeric(p,s)` | `pa.decimal128(p, s)` with the table's own precision and scale |
| `datetime2(0)` | `pa.timestamp("ms")` (Parquet has no seconds unit; ms keeps the value exact) |
| anything else | stop with a clear error naming the table, column and type |

- Never convert decimals to float. Amounts and percentages must stay exact.
- Field nullability in the Parquet schema follows `is_nullable` from SQL Server.
- Keep the column names exactly as in SQL Server (upper case, e.g. `ACCOUNT_HCC_ID`).
- Include the audit columns `LOAD_RUN_ID`, `LOAD_TS`, `SOURCE_FILE` (lineage for Bronze).
- Only use pyarrow types that Parquet stores unchanged. Parquet can silently change a type on write
  (for example `timestamp("s")` is stored as `timestamp("ms")`), so the manifest must describe the file
  AS WRITTEN, never the in-memory table (see Manifest).

### Reading a table
- `SELECT <every column, bracketed with q()> FROM <tbl("payer", dataset)> ORDER BY <primary key columns>`.
  The primary key comes from `datasets.yaml` (`primary_key`). Deterministic order makes reruns identical.
- Build each column with `pa.array(values, type=<mapped type>)` and the table with `pa.Table.from_arrays`
  and an explicit `pa.schema`. Any conversion error stops the run.
- Register every value of 4+ characters from the dataset's sensitive columns (`build_rules(...).sensitive`)
  in `_SENSITIVE` with its masked form, BEFORE building the arrow arrays, so any error text is masked.

### Writing the files (all or nothing)
1. Today's local date is the `export_date` (`YYYY-MM-DD`).
2. Write every file first into a temporary folder `data/export/payer/_tmp_<export_run_id>/`.
   `pq.write_table(table, path, compression="snappy")`.
3. Only if every dataset succeeded, swap the folders in two phases so a failure part-way cannot leave a
   mix of old and new files:
   a. for each dataset, RENAME an existing `data/export/payer/<dataset>/export_date=<date>/` to
      `data/export/payer/<dataset>/_old_export_date=<date>_<export_run_id>/` (do not delete it yet);
   b. move each new file into a fresh `export_date=<date>/` folder;
   c. if any rename or move fails (for example a file locked by a viewer, OneDrive or antivirus on
      Windows): remove the new folders already created, rename every `_old_...` folder back, log
      "Export not applied: <dataset> is locked or in use. Close any program using the files and run
      the export again.", and exit 1. The previous export and its manifest stay exactly as they were;
   d. only after every move succeeded: write the manifest, then delete the `_old_...` folders.
   Re-running on the same day replaces that day's files.
4. If anything fails before step 3: delete the temporary folder, leave every earlier export untouched, exit 1.
5. Never write outside `data/export/payer/`.

### Manifest `data/export/payer/_manifests/manifest_<date>.json`
Written last, after the files are in place. Each dataset's `columns[].parquet_type` and `nullable` are
read back from the WRITTEN file (`pq.read_schema(<file>)`), not taken from the in-memory table, so the
manifest always matches what Bronze will read. `rows` comes from `pq.read_metadata(<file>).num_rows`.
```json
{
  "export_run_id": "<uuid>",
  "export_date": "2026-11-29",
  "exported_at": "2026-11-29T10:15:03",
  "config_version": "4.1",
  "source": "SQL Server payer schema",
  "source_load_run_id": "<uuid from etl.load_log>",
  "datasets": {
    "plan": {
      "file": "data/export/payer/plan/export_date=2026-11-29/plan.parquet",
      "rows": 6,
      "bytes": 8123,
      "sha256": "<hex>",
      "columns": [{"name": "BENEFIT_PLAN_ID", "sql_type": "NVARCHAR(50)", "parquet_type": "string", "nullable": false},
                  {"name": "LOAD_TS", "sql_type": "DATETIME2(0)", "parquet_type": "timestamp[ms]", "nullable": false}]
    }
  }
}
```
- Paths project-relative with forward slashes (`rel_path`). No data values, no server or database name.
- `export --dataset X` replaces only X's entry in that day's manifest and keeps the others
  (create the manifest if it does not exist). `source_load_run_id` must then match; if it does not,
  stop and tell the user to run a full export.

### Verify (command `verify`)
For the requested date (default today), read the manifest and, for every dataset in it, report:
- the file exists and its `sha256` and `bytes` match the manifest;
- `pq.read_metadata` row count = manifest `rows`;
- the Parquet schema (names, types, nullability, order) = manifest `columns`;
- SQL Server `SELECT COUNT(*)` = manifest `rows`, ONLY if the table's current `LOAD_RUN_ID` still equals
  `source_load_run_id`. If the table has been reloaded since, log a WARNING ("source reloaded since
  export; SQL count not compared") instead of failing.
- Completeness: read `config/datasets.yaml` and list every configured dataset that is NOT in the manifest.
  Log a WARNING naming them ("manifest is incomplete for Bronze: missing <names>; run a full export").
  This is a warning, not a failure, because `export --dataset` legitimately produces a partial manifest.
- Leftovers: log a WARNING for any `_tmp_*` folder in `data/export/payer/` or `_old_export_date=*` folder
  under a dataset (a run was interrupted); never delete them in `verify`.
One line per dataset: `PASS`/`FAIL`, rows, file size. End with `VERIFY: PASS` only if every check passed;
otherwise `VERIFY: FAIL` and exit code 1.

### Privacy and safety
- The Parquet files hold real (unmasked) values, as the source tables do. They stay under `data/`,
  which git ignores. Never write them anywhere else.
- Masking applies to every OUTPUT of the script: console, log file, manifest. Never print, log or put
  in the manifest any row value. Messages may name dataset, column, row number and type only.
- Attach `ScrubFilter` to both log handlers; pass every exception text through `scrub` before logging.
- Mask registered sensitive values with the dataset's own masking rule (`build_rules(...).visible`),
  the same as the loader, never a hard-coded number of visible characters.
- Never print a DataFrame, an arrow table, a row or a sample of values, not even for debugging.

### Paths, logging and code standards
- Paths in all outputs: project-relative with forward slashes.
- Use `logging` (console + `config/logs/sqlserver_exporter_<date>.log`), with `ScrubFilter`.
- Small functions with docstrings, at least: `load_settings`, `latest_loads`, `table_columns`,
  `arrow_type`, `read_table`, `export_all`, `write_manifest`, `verify`, `main`.
  `if __name__ == "__main__":` entry point. Exit code 0 on success, 1 on failure.

## Step 3 - Hand over
- Do NOT run the script or connect to the database.
- Tell the user where the script is, the commands in Step 4, and that `pyarrow` must be installed
  and listed in requirements.txt.

## Step 4 - Commands for the user (first time)
```
python src/common/sqlserver_loader.py verify      # source must be loaded and verified
python src/common/sqlserver_exporter.py export
python src/common/sqlserver_exporter.py verify
```

## Never
- Never regenerate or duplicate the script when it already exists.
- Never run the script or connect to the database yourself.
- Never write to SQL Server (no DDL, no DML, no load_log rows).
- Never export from `stg`, and never export when the latest load is not SUCCESS.
- Never convert decimals to float, and never let pyarrow infer a schema.
- Never leave a half-written export: temporary folder first, move into place only on full success.
- Never print, log or put in the manifest any data value; never print connection details.
- Never write outside `data/export/payer/` and `config/logs/`.
- Never describe a Parquet type in the manifest from the in-memory table; read it back from the file.
- Never delete the previous export's folder before every new file is in place.
- Never edit datasets.yaml, schema_reader.py, sqlserver_loader.py, db_config.py or .env unless asked.

## Change log
- v1 (2026-11-29): first version - read-only export of every payer table to Parquet (explicit pyarrow
  schema from sys.columns, decimals exact), Hive-style `export_date=` folders, all-or-nothing write via
  a temporary folder, manifest with row counts, schema and sha256, safe-to-export check against
  etl.load_log, verify against manifest and SQL Server. Requires sqlserver-raw-loader v1.2.
- v1.1 (2026-11-29): fixes from the first run and review -
  1. `datetime2(0)` -> `timestamp("ms")`; manifest types, nullability and rows are read back from the
     written file (v1 failed verify on every dataset: Parquet stored timestamp[s] as timestamp[ms]);
  2. two-phase folder swap with rollback (rename old aside, move new in, restore on failure, delete old
     only after the manifest is written);
  3. verify warns about configured datasets missing from the manifest and about leftover
     `_tmp_*` / `_old_export_date=*` folders;
  4. masking uses the dataset's `visible` rule; remove unused imports.
  No change to SQL Server, the folder layout or the manifest location.
