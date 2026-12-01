---
name: silver-transform
description: Use when the user wants to build or update the Silver layer of the us-healthcare-de lake (Bronze Parquet -> clean, deduplicate, validate -> SCD2 Iceberg tables), run its dry-run plan, or add its pytest tests. Built in steps; this version (v0.1.1) covers step A1 - read Bronze + CLEAN + `plan` dry run for the 5 reference datasets. Creates src/silver/ and tests/silver/.
---

# Silver Transform

Silver turns one Bronze snapshot (`export_date`) into clean, validated, versioned Iceberg tables:

```
Bronze (plain Parquet, data/lake/bronze/<ds>/export_date=<d>)
  -> 1 CLEAN -> 2 DEDUPLICATE -> 3 VALIDATE -> 4 SCD2 MERGE -> lake.silver.<ds> (Iceberg)
                                      \-> lake.silver.<ds>_rejected, _clean_log, _dq_results
```

It is built in steps. Each step adds to the same files (sync in place):

| Step | Skill version | Adds |
|---|---|---|
| **A1** | **v0.1 (this)** | read Bronze, **CLEAN** (incl. derived columns), `plan` dry run, pytest for cleaning |
| A2 | v0.2 | DEDUPLICATE + row hash |
| A3 | v0.3 | VALIDATE (part A rules) |
| A4 | v0.4 | SCD2 MERGE + writes, `run` / `verify` / `rebuild` |
| B  | v1.x | subscriber, member, member_enrollment, coverage_transaction |

**v0.1 writes NOTHING** (no tables, no files except the log file). It reads, cleans in memory and prints counts.

Part A datasets, in this order: `product`, `plan`, `account`, `account_plan`, `transaction_code`.

## Inputs (read only)
- `config/pipeline.yaml` via `spark_session.load_pipeline_config()` (paths, Spark, Iceberg)
- `config/datasets.yaml` (primary keys, columns, sensitive columns: `defaults.sensitive_columns` + per-dataset `sensitive_columns`)
- `config/silver_rules.yaml` (v1): sections `settings`, `clean`, `derive`
- Bronze: `<lake_root>/bronze/<dataset>/export_date=<date>/` (plain Parquet, written by bronze_ingest.py)

## Step 0 - Check first (mandatory)
1. Read `config/silver_rules.yaml`, `config/datasets.yaml`, `config/pipeline.yaml`,
   `src/common/spark_session.py`, `src/bronze/bronze_ingest.py` (for its logging style, lineage column
   names and how it reads `datasets.yaml`) and `tools/bronze_sql.py`.
2. Files of this skill: `src/silver/silver_build.py`, `src/silver/silver_io.py`, `src/silver/clean.py`,
   `tests/silver/conftest.py`, `tests/silver/test_clean.py`, `pytest.ini`.
   Create a file only if it does not exist. If it exists, edit it only when the user says "sync" or
   "update": compare with this SKILL.md, list the differences, edit in place. Never create copies.
3. Never edit any other file (configs, Bronze, loader, exporter, schema reader, spark_session.py,
   requirements.txt, other skills) unless the user asks.
4. Never run scripts or tests, never start Spark, never install packages.

## Code rules (all files)
- **Built-in Spark functions only** (`pyspark.sql.functions as F`, `Window`, SQL expressions,
  higher-order functions such as `F.transform`). **No Python UDFs, no pandas UDFs, no `.rdd`, no
  `.collect()` of data rows** (collecting small COUNT results is fine). Reason: speed, AWS Glue best
  practice, and no Python worker processes.
- **Never build a DataFrame from Python data** (`spark.createDataFrame(...)`, also not an empty one) in
  `src/silver/`. Such a frame is a Python RDD: every Spark task reading it starts a Python worker
  process, and on Windows each one is a NEW process (~1-3 s each, dozens per query). Build empty frames
  in the JVM instead: `df.limit(0).select(<typed NULL literals>)`. (Found in v0.1: one test took minutes.)
- Each function small, with a docstring that also says in one line what the T-SQL equivalent would be
  (e.g. `"""... T-SQL: LTRIM(RTRIM(col)), NULLIF(col, '')"""`) - the user is a SQL developer learning PySpark.
- Type hints on public functions. No global Spark session in `clean.py` (functions receive DataFrames).
- **Privacy:** never print, log or `show()` data values. Output = counts, column names, rule names,
  paths. The clean log keeps before/after values only for NON-sensitive columns; for sensitive columns
  before/after are NULL.
- Imports: add `src/common` and `src/silver` to `sys.path` the same way `bronze_ingest.py` does.

## `src/silver/silver_io.py` - configuration and reading
- `load_silver_rules(path=config/silver_rules.yaml) -> dict`: load with `yaml.safe_load` (UTF-8);
  check `version == 1` and that `settings`, `clean`, `derive`, `business`, `rules` exist ->
  else `SystemExit("ERROR: silver_rules.yaml ...")` naming the problem.
- `load_datasets_config()`: reuse the loader from `bronze_ingest.py` / `schema_reader.py` if it is
  importable without side effects; otherwise a small local loader (`yaml.safe_load`, UTF-8).
- `sensitive_columns(ds_cfg, defaults) -> set[str]`: `defaults.sensitive_columns` ∪ dataset `sensitive_columns`.
- `PART_A = ["product", "plan", "account", "account_plan", "transaction_code"]`.
- `bronze_dates(cfg, dataset) -> list[str]`: the `export_date=YYYY-MM-DD` folder names under
  `<lake_root>/bronze/<dataset>`, sorted (local filesystem listing; ignore names starting with `_` or `.`).
- `latest_common_date(cfg, datasets) -> str`: newest date present for ALL given datasets; none ->
  `SystemExit("ERROR: no Bronze export_date found for all of: ...")`.
- `read_bronze(spark, cfg, dataset, export_date) -> DataFrame`:
  `spark.read.option("basePath", <bronze>/<dataset>).parquet(<bronze>/<dataset>/export_date=<d>)`
  (basePath keeps `export_date` as a column). Missing folder -> `SystemExit` with the path.
- `LINEAGE = ["ingest_run_id", "ingest_ts", "export_run_id", "source_path", "export_date"]`
  (the Bronze lineage columns, lower case). Business columns = all other columns.
- `as_of_date(rules, export_date) -> str`: `settings.as_of_date_override` if set, else the export date.

## `src/silver/clean.py` - the CLEAN step
Public entry point:
```python
def clean_dataset(df, dataset: str, rules: dict, ds_cfg: dict, sensitive: set[str], as_of: str)
    -> tuple[DataFrame, DataFrame]:   # (cleaned df, clean_log df)
```
Applied only to business columns. Steps in this order; each step is its own function and
**each step records its own changes** in the clean log:

| # | Step (rule name in the log) | Applies to | What |
|---|---|---|---|
| 1 | `trim` | string columns | `F.trim` |
| 2 | `empty_to_null` | string columns | `""` -> NULL (after trim) |
| 3 | `null_token` | string columns not in `clean.null_token_exempt_columns` | whole value equal (case-insensitive) to one of `clean.null_tokens` -> NULL. Never add "None": `WAITING_PERIOD = "None"` is a real value. |
| 4 | `value_map:<map name>` | each `clean.value_maps.<name>.columns` present in the df and of string type | lower-case lookup in a `F.create_map` built from `map`; found -> mapped value, not found -> value unchanged (VALIDATE decides later) |
| 5 | `upper_case` | `clean.upper_case_columns` present | `F.upper` |
| 6 | `zip` | `clean.zip.columns` present (none in part A; part B) | `NNNNN-NNNN` or 9 digits -> 5 digits + new column `ZIP4_CODE`; 5 digits kept; else kept and counted as `zip_format` |

**Change detection:** a value changed when `NOT (before <=> after)` (null-safe equality; T-SQL:
`ISNULL(before,'~') <> ISNULL(after,'~')`).

**Clean log columns** (one row per changed value):
`dataset STRING, record_key STRING, column_name STRING, rule STRING, before_value STRING,
after_value STRING, is_sensitive BOOLEAN`.
`record_key` = primary key columns from `datasets.yaml` joined with `|` (cast to string).
Sensitive column -> `before_value` and `after_value` NULL, `is_sensitive = true`.
An empty clean log (a step changed nothing) = `df.limit(0).select([F.lit(None).cast(f.dataType).alias(f.name) for f in LOG_SCHEMA.fields])`
(T-SQL: `SELECT ... WHERE 1 = 0`), never `createDataFrame([], LOG_SCHEMA)`.

### DERIVE (after cleaning, same function call)
Adds new columns; source columns stay unchanged. Logged in the plan output as counts
(not in the clean log). From `derive.<dataset>` in silver_rules.yaml:
- **pattern** entries (`INDUSTRY_NAICS`, `X12_834_MAINTENANCE_TYPE`): `F.regexp_extract(src, pattern, 1)`
  and `(..., 2)` into the two targets; an empty extract -> NULL. Source not NULL but no match ->
  counted as `unmatched`.
- **when_value** entry (`FILING_STATE_CODE`): value equal to `when_value` -> the column set to NULL and
  flag column `NOT_STATE_FILED_FLAG = 'Y'`; otherwise flag `'N'` (NULL source -> flag NULL).
  This is the ONE derive entry that changes its source column; log that change in the clean log with
  rule `derive:set_null`.
- **copay** entries (`PCP_COPAY`, `SPECIALIST_COPAY`, `ER_COPAY`; three targets each):
  - `^\$([0-9,]+(\.[0-9]{1,2})?)$` -> `<X>_AMT` = number (commas removed) as `DECIMAL(10,2)`,
    `<X>_DEDUCTIBLE_FIRST_FLAG = 'N'`, `<X>_AFTER_DEDUCTIBLE_PCT` NULL;
  - `^Deductible, then ([0-9]+(\.[0-9]+)?)%$` (case-insensitive) -> `_AMT` NULL, flag `'Y'`,
    `_PCT` = number / 100 as `DECIMAL(5,4)`;
  - anything else not NULL -> all three NULL, counted as `unmatched`.
- **split** entry (`COVERAGE_TIERS_OFFERED`): `F.split(src, " / ")` then
  `F.transform(arr, lambda x: F.coalesce(tier_map[F.lower(F.trim(x))], F.trim(x)))` (`tier_map` =
  the `coverage_tier` value map as `F.create_map`) -> `COVERAGE_TIERS_OFFERED_LIST ARRAY<STRING>`.
- **all** entries:
  - `STATUS_DERIVED` for datasets listed (`account`, `plan`, `account_plan` in part A; `member_enrollment`
    in part B): `Pending` if `EFFECTIVE_DATE > as_of`; `Termed` if `TERMINATION_DATE < as_of`; else `Active`.
    `as_of` is a date literal (`F.lit(as_of).cast("date")`). TERMINATION_DATE = as_of is still Active
    (the termination date is the last covered day).
  - `RETRO_FLAG_DERIVED` (coverage_transaction, part B): skip when the dataset is not present.
- Derive config for a dataset not in the df's columns -> skip quietly (count `skipped`).

## `src/silver/silver_build.py` - command line
```
python src/silver/silver_build.py plan                          # latest Bronze date common to the 5 datasets
python src/silver/silver_build.py plan --date 2026-11-29
python src/silver/silver_build.py plan --date 2026-11-29 --dataset plan
```
- Commands in v0.1: `plan` only. `run`, `verify`, `rebuild` are added in later versions (do not stub them).
- Default date = `latest_common_date` (NOT today's date).
- Logging like `bronze_ingest.py`: console + a log file `silver_build_<run_id>.log` in the same `LOG_DIR` it uses;
  `run_id` = `silver_` + UTC timestamp `YYYYMMDDTHHMMSSZ`.
- Flow per dataset in PART_A order: `read_bronze` -> `clean_dataset` -> print the plan block.
  Use `df.cache()` for the cleaned df and the log df inside the loop; `unpersist()` after.
- `spark.stop()` in `finally`.

### Plan output (counts only)
Per dataset:
```
== product (export_date=2026-11-29, as_of=2026-11-29)
rows read ............ 2
business columns ..... 14   string columns cleaned: 11
clean changes ........ 1     (trim 0, empty_to_null 0, null_token 0, value_map 0, upper_case 0, derive:set_null 1)
  by column: FILING_STATE_CODE=1
derived columns:
  NOT_STATE_FILED_FLAG   Y=1 N=1 NULL=0
```
- For pattern / copay derives print `matched / unmatched / null source` counts per target group.
- For `COVERAGE_TIERS_OFFERED_LIST` print the number of rows and the number of distinct tier values
  after mapping (and how many tier values are not in the `coverage_tier` map targets -> `unknown`).
- For `STATUS_DERIVED` print counts per value and how many rows differ from the source status column
  (`ACCOUNT_STATUS` / `PLAN_STATUS` / `SELECTION_STATUS`) - a count only; the rule is in A3.
- Final summary table: one line per dataset (rows, changes, derived columns added) and
  `PLAN: OK (nothing written)`. Exit 0. Any error -> `PLAN: FAIL <dataset>: <class>: <first line>`, exit 1.

## Tests - `tests/silver/` and `pytest.ini`
- `pytest.ini` (project root): `[pytest]`, `testpaths = tests`, `addopts = -q`.
- `tests/silver/conftest.py`: add `src/common` and `src/silver` to `sys.path`; a session-scoped
  `spark` fixture using `get_spark("pytest", load_pipeline_config())` with
  `spark.sql.shuffle.partitions = 1`; stop it at session end. A `rules` fixture loading the real
  `config/silver_rules.yaml`.
- `tests/silver/test_clean.py` - small made-up DataFrames (toy values only, never real data), built
  with a helper `toy_df(spark, rows, ddl)` that runs SQL `SELECT CAST(c AS type) AS c, ... FROM VALUES
  (...), (...) AS t(c1, c2, ...)` (helper `sql_literal`: None -> NULL, `date` -> DATE'YYYY-MM-DD',
  text -> quoted with `'` doubled). NOT `spark.createDataFrame` - it makes a Python RDD (see Code rules);
  VALUES stays in the JVM. One test each:
  1. `trim` + `empty_to_null`: `"  Active "` -> `"Active"`, `"   "` -> NULL; both logged with the right rule.
  2. `null_token`: `"N/A"` -> NULL; `"None"` unchanged; `"N/A (not state-filed)"` in `FILING_STATE_CODE`
     not touched by null_token.
  3. value map case-insensitive: `" yes "` -> `Y` (DEFAULT_PLAN_FLAG), `"TERMINATED"` -> `Termed`
     (SELECTION_STATUS), `"Terminated"` in `EMPLOYMENT_STATUS` stays `Terminated`; unknown `"Maybe"` unchanged.
  4. sensitive column: a change in `TAX_ID_EIN` is logged with `before_value` and `after_value` NULL
     and `is_sensitive = true`.
  5. pattern derive: `"332710 – Machine Shops"` -> `332710` + `Machine Shops`; `"021 - Addition"`
     (hyphen) also works; `"garbage"` -> both NULL.
  6. copay derive: `"$25.00"`, `"$1,250.00"`, `"Deductible, then 10%"`, `"call us"` -> expected
     amount / flag / pct, last one all NULL.
  7. tiers list: `"EE / EE+Children / Family"` -> `["EE", "EE+Child(ren)", "Family"]`.
  8. `STATUS_DERIVED` with as_of `2026-11-29`: effective 2026-12-01 -> Pending; termination
     2026-11-28 -> Termed; termination 2026-11-29 -> Active; termination NULL -> Active.
- Test style: assert on collected values of the TOY frames (allowed - toy data). Clear assert messages.

## Hand over (do not run)
Summarise the files created, then give the user:
```
.\.venv\Scripts\Activate.ps1
pip install pytest
pip show pytest            # then add  pytest==<version>  to requirements.txt
python -m pytest tests/silver
python src\silver\silver_build.py plan
```

## Never
- Never write tables, files (except the log file) or the clean log to disk in v0.1.
- Never print or log data values from Bronze; never `show()` real data.
- Never use Python UDFs, pandas UDFs, `.rdd` or `.collect()` on data rows.
- Never change configs or existing scripts; never run anything.

## Change log
- v0.1 (2026-12-01): step A1 - `silver_io.py` (configs, Bronze dates, read Bronze partition),
  `clean.py` (trim, empty_to_null, null tokens, value maps, upper case, ZIP for part B; derive:
  NAICS / X12 split, not-state-filed flag, copay parsing, tiers list, STATUS_DERIVED), `silver_build.py`
  `plan` (dry run, counts only), pytest (8 cleaning tests, toy data). Writes nothing.
- v0.1.1 (2026-12-01): no Python RDDs. `_empty_log` built in the JVM (`limit(0)` + typed NULLs) instead of
  `createDataFrame([], ...)`; tests build toy frames with SQL VALUES (`toy_df`) instead of
  `createDataFrame`. Reason: on Windows every task over a Python RDD started a new Python process, so
  one test took minutes. Same logic and results (8 tests pass in ~11 s on Linux).
