---
name: iceberg-setup
description: Use when the user wants to set up Apache Iceberg for the us-healthcare-de lake (local Hadoop catalog), fix which Python Spark uses for its workers, or run the Iceberg smoke test. Updates config/pipeline.yaml and src/common/spark_session.py in place and creates tools/iceberg_smoke_test.py.
---

# Iceberg Setup (local catalog + smoke test)

This skill prepares the project for the Silver layer. It does three things:
1. adds an `iceberg:` section to `config/pipeline.yaml`,
2. updates `src/common/spark_session.py` so that every Spark session
   - starts its Python workers with the SAME Python that runs the script, and
   - has the Iceberg runtime and a catalog named `lake`,
3. creates `tools/iceberg_smoke_test.py`, which builds a toy SCD2 table to prove Iceberg works.

It writes NO Silver code and touches NO real data.

```
data/lake/                      <- Iceberg warehouse of catalog "lake" (Hadoop catalog = plain folders)
  bronze/<dataset>/...          <- plain Parquet, written by bronze_ingest.py (not Iceberg, unchanged)
  sandbox/smoke_scd/            <- Iceberg table lake.sandbox.smoke_scd (smoke test only, toy data)
    data/      *.parquet        <- the rows
    metadata/  *.json, *.avro   <- which files make up each snapshot (table version)
  silver/<dataset>/             <- Iceberg tables lake.silver.<dataset> (later, silver skill)
```

## Environment this skill assumes (verified 2026-11-30)
- Windows, Python 3.11.9 in `.venv`, PySpark 4.1.1, Java 21.
- Iceberg runtime jar `jars/iceberg-spark-runtime-4.1_2.13-1.11.0.jar` (downloaded by the user, git-ignored).
- Why these versions: Iceberg publishes Spark runtimes up to Spark 4.1; AWS Glue 6.0 = Spark 4.1.1 +
  Iceberg 1.11.0. Python 3.11 because PySpark 4.1.x crashes on Windows with Python 3.12+ (SPARK-53759).
- The Windows user variable `PYSPARK_PYTHON` points to ANOTHER project's Python 3.14 venv. It must not be
  deleted (that project may need it); this skill makes the project ignore it.

## Step 0 - Check first (mandatory)
1. Read `config/pipeline.yaml`, `src/common/spark_session.py`, `tools/spark_smoke_test.py` and
   `.claude/skills/bronze-ingest/SKILL.md`.
2. `config/pipeline.yaml` and `src/common/spark_session.py` EXIST: edit them IN PLACE (Steps 1-2).
   Keep everything already there unless a step below says to change it. Never create copies.
3. `tools/iceberg_smoke_test.py`: create it only if it does not exist. If it exists, edit it only when the
   user says "sync" or "update" (then compare with this SKILL.md, list the differences, edit in place).
4. Never edit `config/datasets.yaml`, `src/bronze/bronze_ingest.py`, `src/common/schema_reader.py`,
   `src/common/sqlserver_loader.py`, `src/common/sqlserver_exporter.py`, `src/common/db_config.py`,
   `.env` or any SKILL.md unless the user asks.
5. Never run the scripts, start Spark, download anything or change Windows environment variables yourself.

## Step 1 - `config/pipeline.yaml` (edit in place)
- Change `version: 1` to `version: 2`.
- Keep `paths` and `spark` exactly as they are.
- Append this section:

```yaml
iceberg:
  catalog: lake                       # SQL names: lake.<namespace>.<table>, e.g. lake.silver.member
  catalog_type: hadoop                # local: tables are folders under the warehouse. AWS later: glue
  warehouse: data/lake                # namespace "silver" -> data/lake/silver/, "sandbox" -> data/lake/sandbox/
  local_jar: jars/iceberg-spark-runtime-4.1_2.13-1.11.0.jar   # local only; AWS Glue 6.0 has Iceberg built in
  format_version: 2                   # v2, not v3: Athena cannot read v3 tables
```

## Step 2 - `src/common/spark_session.py` (edit in place)

### 2a. `load_pipeline_config` - also check the `iceberg` section (optional section)
If `iceberg` is present it must be a mapping with:
- `catalog`: non-empty string of letters, digits and `_` only;
- `catalog_type`: exactly `hadoop` (anything else -> `SystemExit("ERROR: pipeline.yaml iceberg.catalog_type
  '<value>' is not supported yet (only 'hadoop')")`);
- `warehouse`: non-empty string;
- `format_version`: the integer 2;
- `local_jar`: optional string.
Missing or wrong -> `SystemExit` with a one-line message naming the key. If `iceberg` is absent, everything
works exactly as before (Bronze does not need Iceberg).

### 2b. New helper `resolve_uri(text) -> str`
- `s3://` or `s3a://` -> unchanged.
- Otherwise resolve like `resolve_path` and return `Path(...).as_uri()` (e.g. `file:///C:/Users/.../data/lake`).
  Reason: Hadoop reads `C:/...` as a URI whose scheme is `C`; Iceberg's warehouse and `spark.jars`
  need a real `file:` URI on Windows.
- `resolve_path` stays unchanged (Bronze uses it).

### 2c. `get_spark(app_suffix, cfg)` - additions
Keep every existing setting. Add, in this order:

1. **Worker Python (only when NO Spark session is active yet, i.e. local runs):**
   before building the session, set `os.environ["PYSPARK_PYTHON"] = sys.executable` and
   `os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable`.
   - This deliberately OVERRIDES a `PYSPARK_PYTHON` inherited from Windows, only inside this process.
     The Windows setting itself is not changed.
   - If the inherited value was different, log ONE line at INFO:
     `"PYSPARK_PYTHON overridden for this run: workers use this project's Python <major.minor.micro>"`
     (the version only, never the other path).
   - When a session already exists (AWS Glue), do NOT touch the environment.
2. **Iceberg (only when `cfg` has an `iceberg` section):**
   - Local runs (no active session):
     - `local_jar` set -> resolve it; if the file does not exist ->
       `SystemExit("ERROR: Iceberg jar not found: <project-relative path>. Download it into jars/ (see iceberg-setup skill).")`;
       else `.config("spark.driver.extraClassPath", resolve_path(local_jar))` - a plain path, not a URI.
     - Do NOT use `spark.jars`: it copies the jar into a `spark-*` folder in `%TEMP%`, and on Windows the
       JVM still has that copy locked at shutdown, so Spark logs `ERROR ShutdownHookManager: Exception
       while deleting Spark temp dir` after every run and leaves ~46 MB behind each time. With
       `spark.driver.extraClassPath` the jar is used in place from `jars/` (local mode = one JVM, so the
       driver class path is enough) and nothing is copied.
     - `.config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")`
   - Always (local and Glue):
     - `.config(f"spark.sql.catalog.{catalog}", "org.apache.iceberg.spark.SparkCatalog")`
     - `.config(f"spark.sql.catalog.{catalog}.type", "hadoop")`
     - `.config(f"spark.sql.catalog.{catalog}.warehouse", resolve_uri(warehouse))`
   - Do NOT change `spark.sql.defaultCatalog`: plain Parquet reads/writes (Bronze) keep working as before.
     Iceberg tables are always addressed with the full name `lake.<namespace>.<table>`.
3. New small function `iceberg_catalog(cfg) -> str`: returns the catalog name, or raises
   `SystemExit("ERROR: pipeline.yaml has no iceberg section")`.
4. Update the module docstring: it now also configures the worker Python and the Iceberg catalog.

Imports added: `os`, `sys`, `logging` (module logger `log = logging.getLogger(__name__)`; do not configure
handlers here - the calling script does that).

## Step 3 - `tools/spark_smoke_test.py` (two-line edit, nothing else)
Before `SparkSession.builder`, add:
```python
import os
os.environ["PYSPARK_PYTHON"] = sys.executable   # use this project's Python for workers (see iceberg-setup)
```
(`import os` at the top with the other imports.) No other change.

## Step 4 - `tools/iceberg_smoke_test.py` (create if missing)

Purpose: prove Iceberg works with TOY data and show the user what an Iceberg table looks like on disk.
No real data is read. The table is kept after the run so the user can inspect the folders.

### Imports
Add `src/common` to `sys.path` (`Path(__file__).resolve().parents[1] / "src" / "common"`), then
`from spark_session import get_spark, load_pipeline_config, iceberg_catalog, resolve_path`.
Libraries: `pyspark`, standard library. Logging: `logging.basicConfig(level=INFO, format="%(message)s")`.

### Command line
```
python tools/iceberg_smoke_test.py            # run the test (drops and rebuilds the sandbox table)
python tools/iceberg_smoke_test.py cleanup    # drop the sandbox table and namespace
```

### Names
`T = f"{catalog}.sandbox.smoke_scd"`, namespace `f"{catalog}.sandbox"`.
Folder shown to the user: `<warehouse>/sandbox/smoke_scd` (project-relative, forward slashes).

### Steps of `run` - print `STEP n OK <message>` after each, stop at the first failure
1. **Session** - `get_spark("iceberg-smoke", cfg)`; print Spark version and
   `spark.conf.get(f"spark.sql.catalog.{catalog}")`.
2. **Worker Python** - register a Python UDF returning `platform.python_version()`, run it over
   `spark.range(1)`, and compare with the driver's `platform.python_version()`. Must be equal
   (print both). This proves the PYSPARK_PYTHON fix without the user setting any variable.
3. **Create** - `CREATE NAMESPACE IF NOT EXISTS <ns>`; `DROP TABLE IF EXISTS T PURGE`; then
   ```sql
   CREATE TABLE T (
     id INT, label STRING, row_hash STRING,
     valid_from DATE, valid_to DATE, is_current BOOLEAN
   ) USING iceberg
   TBLPROPERTIES ('format-version' = '<format_version>')
   ```
4. **Snapshot 1 (load)** - insert 3 rows with SQL `VALUES`:
   ids 1,2,3; labels `alpha`,`beta`,`gamma`; `row_hash = sha2(label, 256)`; `valid_from = DATE'2026-11-29'`;
   `valid_to = DATE'9999-12-31'`; `is_current = true`. Check count = 3.
5. **Snapshot 2 (SCD2 MERGE)** - build the next "snapshot" with `spark.createDataFrame` (a local Python
   list; this exercises the Python worker again):
   `(1,'alpha')` unchanged, `(2,'beta-v2')` changed, `(4,'delta')` new; add
   `row_hash = sha2(label,256)` and `valid_from = DATE'2026-11-30'`; register as temp view `src`.
   Run ONE MERGE using the standard "NULL merge key" pattern, because one MERGE cannot both close a row and
   insert a new version for the same key:
   ```sql
   MERGE INTO T t
   USING (
     SELECT s.id AS merge_key, s.* FROM src s
     UNION ALL
     SELECT CAST(NULL AS INT) AS merge_key, s.*
     FROM src s JOIN T c ON s.id = c.id AND c.is_current AND s.row_hash <> c.row_hash
   ) m
   ON t.id = m.merge_key AND t.is_current
   WHEN MATCHED AND t.row_hash <> m.row_hash THEN
     UPDATE SET is_current = false, valid_to = m.valid_from
   WHEN NOT MATCHED THEN
     INSERT (id, label, row_hash, valid_from, valid_to, is_current)
     VALUES (m.id, m.label, m.row_hash, m.valid_from, DATE'9999-12-31', true)
   ```
   Then check, and fail with the expected vs actual numbers if any differ:
   - total rows = 5, current rows = 4;
   - id 2 has 2 versions: old `beta` with `valid_to = 2026-11-30`, `is_current = false`; new `beta-v2` current;
   - id 1 still has exactly 1 version (unchanged rows get no new version);
   - id 4 has 1 current version; id 3 is still current (this toy test does not handle deletes).
6. **Show the table** - this is toy data, so printing it is allowed HERE ONLY:
   `spark.table(T).orderBy("id", "valid_from").show(truncate=False)`.
7. **Snapshots and time travel** - print `SELECT snapshot_id, committed_at, operation FROM T.snapshots ORDER BY committed_at`
   (expect 2 snapshots: `append`, then `overwrite`). Then
   `SELECT count(*) FROM T VERSION AS OF <first snapshot_id>` must be 3 (the table as it was after step 4).
   Print one line explaining: "time travel works, but snapshots are deleted when expired - SCD2 columns are
   the durable history".
8. **Schema evolution** - `ALTER TABLE T ADD COLUMN note STRING`; check the column exists, existing rows
   have `note IS NULL` (count = 5), and the data file count did not change (no rewrite):
   compare `SELECT count(*) FROM T.files` before and after.
9. **Folders** - list `<warehouse>/sandbox/smoke_scd/data` and `.../metadata` with Python `Path.rglob`
   (local warehouse only; skip with a note if the warehouse is `s3://`): print the number of files and
   the file names (names only, no contents).
End with `ICEBERG SMOKE TEST: PASS` (exit 0), or `ICEBERG SMOKE TEST: FAIL <step>: <reason>` (exit 1).

### `cleanup`
`DROP TABLE IF EXISTS T PURGE`, then `DROP NAMESPACE IF EXISTS <ns>`; print what was removed.

### Rules
- Never read Bronze, exports or any real data. Never write outside `<warehouse>/sandbox/`.
- Exceptions: print the class and the first line of the message (max 300 characters), not a stack trace.
- `spark.stop()` in a `finally` block. Docstrings on every function; small functions
  (`check_session`, `check_worker_python`, `create_table`, `load_snapshot1`, `merge_snapshot2`,
  `check_scd2`, `show_snapshots`, `check_schema_evolution`, `list_folders`, `cleanup`, `main`).

## Step 5 - Hand over
Do NOT run anything. Summarise the files changed/created, then give the commands, to be run in a NEW
terminal (so the inherited `PYSPARK_PYTHON` is back and the fix is really tested):
```
.\.venv\Scripts\Activate.ps1
python tools\spark_smoke_test.py
python tools\iceberg_smoke_test.py
python src\bronze\bronze_ingest.py verify --date 2026-11-29
```

## Never
- Never delete or change the Windows `PYSPARK_PYTHON` variable, and never hard-code a Python path.
- Never set `spark.sql.defaultCatalog` (Bronze must keep using plain Parquet unchanged).
- Never create Iceberg tables outside the configured catalog, or with format-version 3.
- Never read or print real data. `show()` is allowed only for the toy table in the smoke test.
- Never download jars or install packages; tell the user if the jar is missing.
- Never load the local jar with `spark.jars` (Windows temp-folder lock); use `spark.driver.extraClassPath`.
- Never run the scripts or start Spark yourself.

## Change log
- v1 (2026-11-30): first version - pipeline.yaml `iceberg` section (Hadoop catalog `lake` on `data/lake`,
  format v2), `get_spark()` sets the worker Python to `sys.executable` and configures Iceberg (local jar +
  extensions locally; catalog always), `resolve_uri()` for Windows `file:` URIs, two-line fix in
  `tools/spark_smoke_test.py`, new `tools/iceberg_smoke_test.py` (toy SCD2 MERGE, snapshots, time travel,
  ADD COLUMN, folder listing, cleanup).
- v1.1 (2026-11-30): after the first run - load the local Iceberg jar with `spark.driver.extraClassPath`
  (plain path) instead of `spark.jars`. `spark.jars` copied the jar to `%TEMP%`; Windows kept it locked,
  so every run ended with a ShutdownHookManager ERROR and left a ~46 MB temp folder. Only
  `get_spark()` changes; smoke test results (all 9 steps PASS) and Bronze verify unaffected.
