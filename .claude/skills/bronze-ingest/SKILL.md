---
name: bronze-ingest
description: Use when the user wants to ingest the us-healthcare-de Parquet exports into the local Bronze layer with PySpark, or verify Bronze. Driven by config/datasets.yaml, config/pipeline.yaml and the export manifests. Generates the scripts once and reuses them.
---

# Bronze Ingest (PySpark, config-driven)

This skill produces two reusable files:
- `src/common/spark_session.py` - one shared `get_spark()` helper (also used by Silver and Gold later),
- `src/bronze/bronze_ingest.py` - the Bronze ingest and verify script,

plus the config file `config/pipeline.yaml` if it does not exist yet.

Bronze is the raw history layer. It stores every export exactly as received, adds lineage columns, and
never cleans, deduplicates, filters or casts anything. Every export date is kept.

```
data/export/payer/<dataset>/export_date=D/<dataset>.parquet   (+ _manifests/manifest_D.json)
        |  bronze_ingest.py ingest
        v
data/lake/bronze/<dataset>/export_date=D/part-*.parquet       (append-only history)
data/lake/_control/bronze_ingest_log/<run>.json               (one file per run)
```

## Step 0 - Check first (mandatory)

1. Look for `src/bronze/bronze_ingest.py`, `src/common/spark_session.py` and `config/pipeline.yaml`.
2. For each file that EXISTS:
   - Do NOT create, overwrite or regenerate it, and do NOT create copies with new names.
   - Only edit it if the user explicitly says "regenerate", "update the script", "change the script"
     or "sync the script with the skill". Then read this SKILL.md and the existing files, list the rules
     they do not yet follow (check the Change log first), edit in place, summarise and give the commands.
3. Create only the files that do NOT exist (Steps 1-3).
4. Never edit `config/datasets.yaml`, `src/common/schema_reader.py`, `src/common/sqlserver_loader.py`,
   `src/common/sqlserver_exporter.py`, `src/common/db_config.py` or `.env` unless the user asks.
5. Never run the scripts or start Spark yourself. The user runs them.

## Step 1 - `config/pipeline.yaml` (create only if missing)

```yaml
# pipeline.yaml - paths and Spark settings for the lake layers (Bronze, Silver, Gold).
# Local paths are project-relative. Moving to AWS later = change the roots to s3:// paths.
version: 1
paths:
  export_root: data/export/payer        # written by sqlserver_exporter.py
  lake_root: data/lake                  # bronze/, silver/, gold/, _control/ live under here
spark:
  master: "local[*]"                    # ignored when a Spark session already exists (e.g. AWS Glue)
  app_name_prefix: us-healthcare-de
  shuffle_partitions: 4                 # small data: keep tasks few
  session_time_zone: UTC
```

## Step 2 - `src/common/spark_session.py`

- `load_pipeline_config(path=PROJECT_ROOT / "config/pipeline.yaml") -> dict`: read the YAML, check that
  `paths.export_root`, `paths.lake_root` and the `spark` keys exist; stop with a clear error otherwise.
- `resolve_path(text) -> str`: a project-relative path becomes an absolute local path with forward
  slashes; a path starting with `s3://` or `s3a://` is returned unchanged.
- `get_spark(app_suffix: str, cfg: dict) -> SparkSession`:
  - `SparkSession.builder.appName(f"{prefix}-{app_suffix}")`, `.master(cfg master)` ONLY when no
    active session exists, then `.getOrCreate()`;
  - always set: `spark.sql.session.timeZone` = UTC, `spark.sql.shuffle.partitions` from the config,
    `spark.sql.sources.partitionOverwriteMode` = `dynamic`, `spark.ui.enabled` = `false`,
    `spark.sql.parquet.compression.codec` = `snappy`;
  - `spark.sparkContext.setLogLevel("ERROR")`.
- No other logic. No data access. Docstrings on every function.
- Since iceberg-setup v1 (2026-11-30) this file also sets the worker Python (`PYSPARK_PYTHON` =
  `sys.executable` for local runs), configures the Iceberg catalog when `pipeline.yaml` has an `iceberg`
  section, and has `resolve_uri()` and `iceberg_catalog()`. Those parts are owned by
  `.claude/skills/iceberg-setup/SKILL.md`: when syncing this file with THIS skill, keep them unchanged.

## Step 3 - `src/bronze/bronze_ingest.py`

### Imports and reuse
- Add `src/common` to `sys.path` at the top (`Path(__file__).resolve().parents[1] / "common"`), then import:
  - from `schema_reader.py`: `PROJECT_ROOT`, `LOG_DIR`, `DEFAULT_CONFIG`, `load_config`, `validate_config`, `rel_path`;
  - from `spark_session.py`: `load_pipeline_config`, `resolve_path`, `get_spark`.
- Do NOT import `sqlserver_loader.py` or `sqlserver_exporter.py`: Bronze must run without SQL Server
  and later on AWS Glue. Bronze never connects to a database.
- Libraries: `pyspark`, `pyarrow` (manifest checks only), `pyyaml`, standard library.

### Command-line interface
```
python src/bronze/bronze_ingest.py ingest                      # every export date not yet ingested, oldest first
python src/bronze/bronze_ingest.py ingest --date 2026-11-29    # (re)ingest one date, even if done before
python src/bronze/bronze_ingest.py verify --date 2026-11-29    # verify one date (default: latest ingested)
```

### Which dates to ingest
- Find every `<export_root>/_manifests/manifest_<date>.json`.
- A date is DONE when the control log holds a run with status `SUCCESS` for that date AND the same
  `export_run_id` as the current manifest. A re-export on the same day has a new `export_run_id`, so
  that date is ingested again.
- `ingest` with no `--date`: ingest every date that is not DONE, oldest first. Nothing to do -> log
  "Bronze is up to date" and exit 0.
- `ingest --date D`: ingest D even if DONE.

### Phase 1 - validate the whole date BEFORE writing anything
For the date's manifest:
1. Every configured dataset in `datasets.yaml` must be in the manifest. Missing -> stop the date:
   "manifest_<date> is incomplete: missing <names>; run a full export".
2. For every dataset in the manifest:
   - the file path must be under `export_root`;
   - the file exists; its `bytes` and `sha256` match the manifest;
   - `pyarrow.parquet.read_metadata` row count = manifest `rows`;
   - `pyarrow.parquet.read_schema` names, types, order = manifest `columns`.
3. Lineage column names must not already exist in the source: if a source column is named
   `ingest_run_id`, `ingest_ts`, `export_date`, `export_run_id` or `source_path` (any case), stop.
4. Schema-change check against what Bronze already holds for the dataset (read the existing Bronze
   schema with `spark.read.option("mergeSchema", "true").parquet(<bronze dataset path>).schema`,
   excluding the lineage columns; skip if the dataset has no Bronze data yet):
   - a column REMOVED from the source, or a column whose Spark type CHANGED -> stop the date with a
     report listing each column and its old/new type. Nothing is written.
   - a NEW column -> log a WARNING ("<dataset>: new source column(s) <names>; Bronze keeps them,
     readers must use mergeSchema") and continue.
Any failure in Phase 1 -> nothing is written for that date; write the control log entry with status
`FAILED` and the reason; continue with the next date only if the failure is specific to this date's
files, otherwise stop.

### Phase 2 - write
For each dataset in `load_order`:
1. `spark.read.parquet(<the single file path>)` - read the FILE, not the folder, so Spark does not add
   its own partition column.
2. Add the lineage columns (lower-case names = added by the pipeline; upper-case = from the source):

   | Column | Type | Value |
   |---|---|---|
   | `ingest_run_id` | string | one UUID for the whole run |
   | `ingest_ts` | timestamp | one UTC timestamp for the whole run (taken once at start) - see the time-zone rule below |
   | `export_run_id` | string | from the manifest |
   | `source_path` | string | project-relative path of the source file (forward slashes) |
   | `export_date` | date | the export date - the partition column, always last |

   **Time-zone rule for `ingest_ts`:** take it once as a TIMEZONE-AWARE value,
   `datetime.now(timezone.utc).replace(microsecond=0)`, and pass that aware value to `F.lit(...)`.
   Never strip `tzinfo`: PySpark treats a naive datetime as the machine's LOCAL time, so on a
   machine in India (UTC+05:30) a naive UTC value is stored 5 h 30 min too early.
   The control log and the file name use the same aware value, formatted with a trailing `Z`.
3. Write: `df.write.mode("overwrite").partitionBy("export_date").parquet(<lake_root>/bronze/<dataset>)`.
   With `partitionOverwriteMode=dynamic` this replaces ONLY that date's partition; other dates are untouched.
4. Log `"<dataset> <date>: <n> rows -> <project-relative bronze path>"` (count from the DataFrame
   before writing; the source columns and types are unchanged).
5. No transformations of any kind: no casts, renames, trims, filters, de-duplication or joins.

If a dataset fails in Phase 2, stop the date, mark it `FAILED` in the control log (datasets already
written stay; a rerun of that date replaces them), and exit 1.
Use two exception classes, never message text, to tell failures apart: `DateError` for problems found
in Phase 1 (that date fails, the run continues with the next date) and `WriteError` for a failure in
Phase 2 (the date fails and the whole run stops).

### Control log `<lake_root>/_control/bronze_ingest_log/`
One JSON file per run, named `<ingest_ts as YYYYMMDDTHHMMSSZ>_<ingest_run_id>.json` (never appended -
works the same on S3):
```json
{
  "ingest_run_id": "<uuid>",
  "ingest_ts": "2026-11-29T05:52:10Z",
  "dates": [
    {"export_date": "2026-11-29", "export_run_id": "<uuid>", "status": "SUCCESS", "reason": null,
     "datasets": {"plan": {"rows": 6, "path": "data/lake/bronze/plan", "status": "SUCCESS"}}}
  ]
}
```
No data values, no server names. Write it via a temporary file + replace.

### Verify (command `verify`)
For the date (default: the latest date with a SUCCESS run in the control log), for every dataset:
- Bronze partition rows (`spark.read.option("mergeSchema","true").parquet(path).where(export_date = D).count()`)
  = manifest `rows`;
- every row in the partition has non-null `ingest_run_id`, `ingest_ts`, `export_run_id`, `source_path`;
- the partition holds exactly ONE `export_run_id`, equal to the manifest's (else it is stale);
- the primary key (from `datasets.yaml`) is unique within the partition (`count` = `distinct pk count`);
- every manifest column is present with the same Spark type.
One line per dataset: PASS/FAIL, rows. End with `VERIFY: PASS` or `VERIFY: FAIL` (exit code 1).

### Privacy and safety
- Bronze files hold real (unmasked) values, like the exports. They stay under `data/`, which git ignores.
- NEVER call `show()`, `collect()`, `take()`, `head()`, `toPandas()`, `first()` or print a Row or a
  DataFrame. Only counts, schemas (`df.schema.simpleString()` or field names and types) and paths may be
  logged.
- Exceptions: log the exception class and at most the first line of its message, truncated to 300
  characters. Never log a full Spark stack trace to the console (write it only to the log file with
  `log.debug`, never at INFO).
- Never write outside `<lake_root>/bronze/`, `<lake_root>/_control/` and `config/logs/`.

### Spark lifecycle
- One Spark session per command via `get_spark("bronze", cfg)`; `spark.stop()` in a `finally` block.
- On Windows, process clean-up messages ("SUCCESS: The process with PID ... has been terminated")
  may print after the script ends; that is normal.

### Paths, logging and code standards
- All paths in outputs project-relative with forward slashes (`rel_path`); build Spark paths with
  `resolve_path` so `s3://` roots work later without code changes.
- `logging` to console + `config/logs/bronze_ingest_<date>.log`.
- Small functions with docstrings, at least: `load_settings`, `find_manifests`, `ingested_runs`,
  `dates_to_ingest`, `validate_date`, `check_schema_change`, `add_lineage`, `ingest_date`,
  `write_control_log`, `verify`, `main`. `if __name__ == "__main__":` entry point.
  Exit code 0 on success, 1 on any failure.

## Step 4 - Hand over
- Do NOT run anything. Tell the user the files created, and the commands:
```
python src/common/sqlserver_exporter.py verify     # the export must be verified first
python src/bronze/bronze_ingest.py ingest
python src/bronze/bronze_ingest.py verify
```

## Never
- Never regenerate or duplicate a file that already exists.
- Never run the scripts or start Spark yourself.
- Never connect to SQL Server from Bronze, and never import the loader or exporter.
- Never transform source data in Bronze (no casts, renames, cleaning, filtering or de-duplication).
- Never write a date whose manifest checks or schema-change check failed.
- Never overwrite the whole Bronze table: only the date partition being ingested (dynamic overwrite).
- Never print, collect or show data rows; log only counts, schemas and paths.
- Never hard-code paths: they come from `config/pipeline.yaml`.
- Never pass a naive (time-zone-less) datetime to Spark; always a UTC-aware one.
- Never decide behaviour by searching an error message's text; use exception classes.

## Change log
- v1 (2026-11-29): first version - shared get_spark(), pipeline.yaml paths, manifest-validated ingest of
  each export date into Parquet partitioned by export_date (dynamic overwrite), lineage columns,
  schema-change check (new columns warn, removed/changed stop), per-run JSON control log, verify.
  Requires sqlserver-parquet-exporter v1.1.
- v1.1 (2026-11-29): fixes from the code review before the first run -
  1. `ingest_ts` passed to Spark as a UTC-aware datetime (a naive value was stored as local time:
     5 h 30 min early on an India-time machine; confirmed with PySpark 4);
  2. `WriteError` class for Phase 2 failures instead of matching "write failed" in the message text.
  No change to paths, partitions, columns or the control log format.
- v1.2 (2026-11-30): documentation only - `spark_session.py` is now shared with the iceberg-setup skill
  (worker Python, Iceberg catalog); Bronze behaviour unchanged. No script change needed for Bronze.
