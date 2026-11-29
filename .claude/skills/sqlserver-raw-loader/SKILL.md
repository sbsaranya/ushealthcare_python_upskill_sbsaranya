---
name: sqlserver-raw-loader
description: Use when the user wants to create SQL Server tables for the us-healthcare-de payer datasets, or load, reload or verify the raw CSV data in SQL Server. Driven by config/datasets.yaml and the schema files. Generates the loader script once and reuses it.
---

# SQL Server Raw Loader (config-driven)

This skill produces ONE reusable Python script, `src/common/sqlserver_loader.py`, that:
1. generates SQL Server DDL for every dataset in `config/datasets.yaml` (staging, typed payer tables,
   keys, foreign keys, load log),
2. creates the tables,
3. loads the raw CSV files in dependency order (full reload), and
4. verifies the load.

The script is generated ONCE. Every later use of this skill reuses the existing script.
Adding a dataset means adding a `datasets.yaml` entry and running the schema reader; the loader
picks it up with no code change.

## Step 0 - Check first (mandatory)

1. Look for `src/common/sqlserver_loader.py`.
2. If it EXISTS:
   - Do NOT create, overwrite or regenerate it, and do NOT create copies with new names.
   - Tell the user it exists and give the commands (see Step 4).
   - Only edit it if the user explicitly says "regenerate", "update the script", "change the script"
     or "sync the script with the skill". Then read this SKILL.md and the existing script, list the
     rules the script does not yet follow (check the Change log first), edit the file in place,
     summarise the changes and give the commands.
3. If it does NOT exist, continue to Step 1.
4. Never edit `config/datasets.yaml`, `src/common/schema_reader.py`, `src/common/db_config.py` or `.env`
   unless the user asks.
5. Never connect to the database or run the script yourself. The user runs it.

## Step 1 - Project structure (create only missing folders)

```
us-healthcare-de/
  config/
    datasets.yaml        <- dataset settings (read-only for this script)
    schemas/             <- <file_stem>_csv_schema.json written by the schema reader (read-only)
    logs/                <- this script writes sqlserver_loader_<date>.log here
  data/raw/csv/          <- raw_<dataset>.csv files (read-only)
  sql/ddl/               <- generated DDL files go here
  src/common/
    db_config.py         <- existing; provides get_sql_connection()
    schema_reader.py     <- existing; reuse its functions, never modify it
    sqlserver_loader.py  <- the script this skill generates
```

## Step 2 - The script `src/common/sqlserver_loader.py`

### Dependencies and reuse
- `pyodbc`, `pandas`, `pyyaml` (already in requirements.txt).
- Get connections ONLY from `db_config.get_sql_connection()`. Never hardcode a server, database,
  user, password or driver. Never print connection strings.
- Import and reuse from `schema_reader.py` (same folder): `load_config`, `validate_config`,
  `build_rules`, `load_raw`, `standardize_headers`, `cast_value`, `mask`. This guarantees the loader
  applies exactly the same header mapping and type conversion as the schema reader. Do not copy or
  re-implement these. If one cannot be imported, stop with a clear error naming it.

### Command-line interface (subcommands)
```
python src/common/sqlserver_loader.py ddl                 # write DDL files only (no database access)
python src/common/sqlserver_loader.py create              # run the DDL files (IF NOT EXISTS - safe to re-run)
python src/common/sqlserver_loader.py create --rebuild    # drop and recreate all payer/stg tables (asks for confirmation)
python src/common/sqlserver_loader.py load                # full reload of all datasets
python src/common/sqlserver_loader.py load --dataset plan # reload one dataset (and warn about dependents)
python src/common/sqlserver_loader.py verify              # check counts and keys
```
`--rebuild` must ask the user to type `REBUILD` before dropping anything.

### Source of truth for each dataset
- Dataset list, order, header map, keys, relationships: `config/datasets.yaml`
  (use `load_config` + `validate_config`; process datasets by ascending `load_order`).
- Column list, order and final type of each column: `config/schemas/<file_stem>_csv_schema.json`
  (`name` and `inferred_type`). If a schema file is missing or older than its CSV, stop with:
  "Run the schema reader first: python src/common/schema_reader.py".
- Data: `data/raw/csv/<file_stem>.csv` only (JSON files are not loaded).
- `primary_key` (list of columns) is required for every dataset; `unique_keys` (list of lists) is optional.
  If a dataset has no `primary_key`, stop with a clear error naming the dataset.

### Database objects (names)
- Schemas: `stg` (staging), `payer` (typed source-system tables), `etl` (load log). Create if missing.
- Tables: `stg.<dataset>` and `payer.<dataset>`, e.g. `payer.member_enrollment`.
- Columns: the standardized names from the schema file, in schema-file order.
- Constraint names: `PK_<dataset>`, `UQ_<dataset>_<n>`, `FK_<dataset>_<column>`.
- **Bracket every identifier in ALL generated SQL** - DDL, inserts, deletes, truncates and verify queries:
  `[payer].[plan]`, `[BENEFIT_PLAN_ID]`, `[PK_plan]`. `PLAN` is a reserved word in T-SQL, and bracketing
  everything means any future dataset or column name is also safe. Build bracketed names in one helper
  function (`q()`), never by hand in each statement.

### Type mapping (payer tables)
| Schema type | SQL Server type |
|---|---|
| string | `NVARCHAR(n)` - see "Text length rule" below |
| date | `DATE` |
| integer | `INT` |
| decimal, currency | `DECIMAL(18,2)` |
| percent | `DECIMAL(5,4)` |

- Always `NVARCHAR` (never `VARCHAR`): values contain en dashes and accents.

#### Text length rule (`nvarchar_length`)
- n = the smallest of 50, 100, 255, 500, 1000, 4000 that is at least **2 x the longest value** in the CSV.
  Minimum 50. Examples: longest 9 -> 50; longest 30 -> 100; longest 130 -> 500.
- If the longest value is over 2000, use 4000. If it is over 4000, stop with a clear error naming the
  dataset and column (do not use NVARCHAR(MAX)).
- This headroom lets new files with longer names or IDs load without changing the tables.

#### Foreign key columns copy the referenced column (`column_ddl`)
- A column listed in `relationships` takes the **exact SQL type and length of the column it references**,
  never its own computed length. Example: `account.PARENT_ACCOUNT_HCC_ID` and
  `account_plan.TOP_ACCOUNT_HCC_ID` both get the type of `account.ACCOUNT_HCC_ID`.
  SQL Server refuses a foreign key whose columns differ in length or scale (Msg 1753).
- Work out every referenced (primary/unique key) column's type first, then the referencing columns.
- In the `ddl` summary, list each foreign key with both column types so the user can see they match.

#### NULL rule
- `NOT NULL` ONLY on primary key columns and the three audit columns. Every other column allows NULL,
  even when today's data has no blanks. Ignore `nullable` in the schema file for DDL purposes
  (it describes the current file, not a business rule). Required-field checks belong to the Silver layer.
- Every payer and stg table also gets audit columns: `LOAD_RUN_ID UNIQUEIDENTIFIER NOT NULL`,
  `LOAD_TS DATETIME2(0) NOT NULL`, `SOURCE_FILE NVARCHAR(255) NOT NULL` (project-relative, forward slashes).
- Staging tables: every data column `NVARCHAR(4000) NULL` (raw text exactly as received, after header
  standardization), no keys, no constraints.

### Keys and foreign keys
- `PRIMARY KEY` from `primary_key`; `UNIQUE` constraints from `unique_keys`.
- `FOREIGN KEY` for every `relationships` entry (`column` -> `references: dataset.COLUMN`), including
  self-references (account parent -> account, plan replaced_by -> plan).
- The referenced column must be the referenced table's primary key or have a unique constraint;
  if not, stop with a clear error.
- **Load order must respect every relationship** (checked when the config is loaded, for every command):
  each `relationships` entry must reference the SAME dataset (self-reference) or a dataset with a LOWER
  `load_order`. Otherwise stop with a clear error, for example:
  "member_enrollment.COBRA_ELECTION_ID references cobra_election (load_order 10), which loads after
  member_enrollment (load_order 7). Give the referenced dataset a lower load_order."
  Reason: the full load inserts parents first and `create --rebuild` drops children first, both by
  `load_order`; a forward reference would make every load fail with a raw SQL Server error.

### DDL files (command `ddl`)
Write these files, overwriting previous versions, with a header comment (generated date, config version,
"generated by sqlserver_loader.py - do not edit by hand"):
- `sql/ddl/00_schemas.sql` - create `stg`, `payer`, `etl` if missing
- `sql/ddl/01_etl_load_log.sql` - `etl.load_log` (see below)
- `sql/ddl/02_stg_tables.sql` - all staging tables, in load order
- `sql/ddl/03_payer_tables.sql` - all payer tables with primary and unique keys, in load order
- `sql/ddl/04_foreign_keys.sql` - all foreign keys (separate file so tables can be created in any order)
Every statement must be re-runnable: guard with `IF OBJECT_ID(...) IS NULL` / `IF NOT EXISTS`.
The DDL files contain NO data. They are safe to commit to git.

Because of the `IF NOT EXISTS` guards, `create` never changes a table that already exists. If the DDL
changes after the tables were created (new rules, new columns, longer lengths), the user must run
`create --rebuild`. The `create` command must print this reminder when it skips existing tables.

### Load log table
`etl.load_log`: `LOAD_LOG_ID INT IDENTITY PRIMARY KEY`, `LOAD_RUN_ID UNIQUEIDENTIFIER`, `DATASET NVARCHAR(100)`,
`SOURCE_FILE NVARCHAR(255)`, `ROWS_READ INT`, `ROWS_LOADED INT`, `STATUS NVARCHAR(20)` (`SUCCESS`, `FAILED`,
`ROLLED_BACK`), `ERROR_MESSAGE NVARCHAR(2000)`, `STARTED_AT DATETIME2(0)`, `ENDED_AT DATETIME2(0)`.

### Full reload (command `load`)
1. One `LOAD_RUN_ID` (new GUID) for the whole run.
2. Read and validate every CSV first (before touching the database): standardize headers with
   `standardize_headers`, check the columns match the schema file, convert every value with `cast_value`
   using the schema file's type. Any conversion failure stops the run before loading (report dataset,
   row number and column; mask the value if the column is sensitive).
   Also check, before loading: no NULL or blank primary key value, and no text value longer than its
   column's NVARCHAR length. The length MUST come from the column's FINAL SQL type - the same type
   written in the DDL (for a foreign key column that is the referenced column's type) - never from the
   column's own data. Use one helper (`final_length(ds, column)`) that reads the length out of the final
   type, and use it for BOTH this check and the `setinputsizes` parameter sizes of payer inserts.
   Report dataset, row number, column and length only - never the value.
3. Open ONE transaction (`autocommit = False`):
   a. `DELETE` from payer tables in REVERSE load order (children first). Do not use `TRUNCATE`
      (it fails on tables referenced by foreign keys).
   b. For each dataset in load order: `TRUNCATE` its stg table, insert the raw text rows into stg,
      then insert the typed rows into the payer table.
   c. Self-referencing tables: insert rows so that referenced rows come first (rows whose parent is
      NULL first, then their children, and so on). If a cycle exists, stop with a clear error.
   d. Use parameterized inserts with `cursor.fast_executemany = True`. Never build SQL with values
      in the string.
4. If every dataset succeeds: `COMMIT`. If anything fails: `ROLLBACK` the whole run, so the database is
   never left half-loaded.
5. Write `etl.load_log` rows in a SEPARATE short transaction after the commit or rollback
   (`SUCCESS` for all, or `FAILED` for the failing dataset and `ROLLED_BACK` for the others).
6. Print a summary: run id, datasets in order, rows read / loaded per dataset, status.

`load --dataset <name>` reloads one dataset the same way, but must first check that no other dataset
references it with existing rows; if it does, stop and tell the user to run a full `load` instead.

### Verify (command `verify`)
For every dataset, report:
- CSV row count vs `payer.<dataset>` row count (must match)
- primary key: no duplicates, no NULLs
- foreign keys exist and are trusted (`sys.foreign_keys.is_not_trusted = 0`, `is_disabled = 0`)
- latest `etl.load_log` status for the dataset
End with `VERIFY: PASS` only if every check passes; otherwise `VERIFY: FAIL` and a non-zero exit code.

### Privacy and safety
- The payer tables hold real (unmasked) values, as a source system would. Masking applies to every
  OUTPUT of this script: console, log file, `etl.load_log.ERROR_MESSAGE`, DDL files.
- Never print or log row values from columns in the dataset's sensitive set (`build_rules` gives it).
  Error messages may name the dataset, row number, column and primary key value only, and must mask
  any sensitive value with `mask`.
- Database error text can contain data values: pass it through a filter that masks any sensitive value
  from the current batch before logging it.
- Never export table contents to files.

### Paths, logging and code standards
- Paths in all outputs: project-relative with forward slashes (`relative_to(PROJECT_ROOT)` + `as_posix()`).
- Use `logging` (console + `config/logs/sqlserver_loader_<date>.log`).
- Small functions with docstrings, at least: `load_settings`, `schema_for`, `q`, `column_ddl`, `nvarchar_length`,
  `generate_ddl`, `run_ddl`, `read_dataset`, `order_self_referencing`, `full_reload`, `write_load_log`,
  `verify`, `main`. `if __name__ == "__main__":` entry point. Exit code 0 on success, 1 on failure.

## Step 3 - Hand over
- Do NOT run the script or connect to the database.
- Tell the user where the script is, the order to run the commands in Step 4, and that the
  schema reader must have been run first.

## Step 4 - Commands for the user (first time)
```
python src/common/schema_reader.py           # refresh schema files
python src/common/sqlserver_loader.py ddl    # review the files in sql/ddl/
python src/common/sqlserver_loader.py create
python src/common/sqlserver_loader.py load
python src/common/sqlserver_loader.py verify
```

## Never
- Never regenerate or duplicate the script when it already exists.
- Never run the script or connect to the database yourself.
- Never hardcode connection details, and never print connection strings.
- Never build SQL by concatenating data values (always parameters).
- Never give a foreign key column a different type or length from the column it references.
- Never write an unbracketed table or column name in generated SQL.
- Never let a relationship reference a dataset with a higher `load_order`.
- Never size a length check or insert parameter from anything other than the column's final DDL type.
- Never leave a partial load: one transaction, full rollback on failure.
- Never use TRUNCATE on payer tables; never drop tables without `--rebuild` and typed confirmation.
- Never print, log or export unmasked sensitive values.
- Never edit datasets.yaml, schema_reader.py, db_config.py or .env unless asked.

## Change log
- v1 (2026-11-28): first version - DDL generation (stg, payer, etl schemas; PK, UQ, FK incl. self-references),
  create, full reload in one transaction, load log, verify. Requires datasets.yaml v4 (`primary_key`).
- v1.1 (2026-11-28): fixes from the first DDL review -
  1. foreign key columns copy the referenced column's exact type and length (fixes Msg 1753 on
     FK_account_PARENT_ACCOUNT_HCC_ID and FK_account_plan_TOP_ACCOUNT_HCC_ID);
  2. NOT NULL only on primary key and audit columns (schema-file `nullable` no longer used for DDL);
  3. NVARCHAR length = smallest of 50/100/255/500/1000/4000 that is at least 2 x the longest value;
  4. every identifier bracketed in all generated SQL via one `q()` helper (`[payer].[plan]`);
  5. pre-load checks for blank primary keys and over-length text; `create` reminds about `--rebuild`.
- v1.2 (2026-11-29): fixes from the first script review -
  1. startup check: every relationship must reference itself or a dataset with a lower `load_order`
     (clear error);
  2. the pre-load length check and payer insert parameter sizes use the column's FINAL DDL type
     (`final_length`), so foreign key columns are checked against the referenced column's length.
  No DDL change: tables, types and foreign keys stay the same; no rebuild or reload needed.
