---
name: silver-transform
description: Use when the user wants to build or update the Silver layer of the us-healthcare-de lake (Bronze Parquet -> clean, deduplicate, validate -> SCD2 Iceberg tables), run its dry-run plan, or add its pytest tests. Built in steps; this version (v0.2) covers steps A1 + A2 - read Bronze, CLEAN, DEDUPLICATE + row hash, and the `plan` dry run for the 5 reference datasets. Creates src/silver/ and tests/silver/.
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
| A1 | v0.1 / v0.1.1 | read Bronze, **CLEAN** (incl. derived columns), `plan` dry run, pytest for cleaning |
| **A2** | **v0.2 (this)** | **DEDUPLICATE** + **row hash**; source audit columns treated as lineage |
| A3 | v0.3 | VALIDATE (part A rules) |
| A4 | v0.4 | SCD2 MERGE + writes, `run` / `verify` / `rebuild` |
| B  | v1.x | subscriber, member, member_enrollment, coverage_transaction |

**v0.2 still writes NOTHING** (no tables, no files except the log file). It reads, cleans, hashes and
deduplicates in memory and prints counts. Rejected rows are only counted until A4 writes them.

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
   `src/silver/dedup.py`, `tests/silver/conftest.py`, `tests/silver/toy.py`, `tests/silver/test_clean.py`,
   `tests/silver/test_dedup.py`, `pytest.ini`.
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
  (the Bronze lineage columns, lower case).
- `SOURCE_AUDIT = ["LOAD_RUN_ID", "LOAD_TS", "SOURCE_FILE"]` (v0.2): the SQL Server audit columns added by
  sqlserver_loader.py and carried through export and Bronze. They change on EVERY reload, so they are
  lineage, not business data: never cleaned, never in the row hash, kept on the row for traceability.
- `NON_BUSINESS = LINEAGE + SOURCE_AUDIT`. Business columns = all columns not in `NON_BUSINESS`.
  (v0.1 counted the 3 audit columns as business columns: product showed 17 instead of 14.)
- `as_of_date(rules, export_date) -> str`: `settings.as_of_date_override` if set, else the export date.

## `src/silver/clean.py` - the CLEAN step
Public entry point:
```python
def clean_dataset(df, dataset: str, rules: dict, ds_cfg: dict, sensitive: set[str], as_of: str)
    -> tuple[DataFrame, DataFrame]:   # (cleaned df, clean_log df)
```
Applied only to business columns (v0.2: `clean.business_columns()` and `clean.string_columns()` exclude
`NON_BUSINESS` = lineage + source audit). Steps in this order; each step is its own function and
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

## `src/silver/dedup.py` - the DEDUPLICATE step (v0.2)
Runs on the CLEANED frame (after `clean_dataset`). Three public functions; `deduplicate()` calls them in order.

### 1. Row hash - `add_row_hash(df, hash_cols: list) -> DataFrame`
Adds `row_hash STRING` (64 hex characters):
```
row_hash = sha2( concat_ws(<U+001F>, <part for each column in sorted(hash_cols)>), 256 )
part     = CASE WHEN col IS NULL THEN NULL ELSE concat('<COL>=', <value as text>) END
```
- **`hash_cols` = the business columns of the BRONZE frame** (before cleaning), passed in by
  silver_build.py. So the hash covers the cleaned SOURCE values only. It never includes lineage, source
  audit columns, or DERIVED columns. Reason for derived: `STATUS_DERIVED` changes when time passes
  (Pending -> Active) without any source change; it must not create a new SCD2 version.
- **Sorted column names**: the hash does not depend on column order in the file.
- **NULL parts are skipped** (`concat_ws` drops NULLs). A new column that is NULL on a row therefore does
  not change that row's hash - needed for the COBRA enhancement (new columns, NULL for most rows).
  The `COL=` prefix keeps `A=x` and `B=x` different.
- Value as text: `cast("string")` for strings, numbers, decimals and dates (ISO `YYYY-MM-DD`);
  booleans `true`/`false`; arrays (not expected in hash_cols) `array_join(..., ",")`.
- Separator: the unit-separator character U+001F (`"\u001f"`), which does not occur in the data.
- T-SQL: `HASHBYTES('SHA2_256', CONCAT_WS(CHAR(31), 'COL1=' + c1, 'COL2=' + c2, ...))` (CONCAT_WS skips NULLs there too).

### 2. Exact duplicates - `drop_exact_duplicates(df) -> (df, stats)`
Rows with the same `row_hash` are the same record (the hash covers every business column, including
the key). Keep one:
```python
w = Window.partitionBy("row_hash").orderBy(F.col("source_path").asc_nulls_last(), F.col("ingest_ts").asc_nulls_last())
df.withColumn("_rn", F.row_number().over(w)).where("_rn = 1").drop("_rn")
```
(order by the lineage columns that exist; if none exist - toy frames - order by `row_hash`).
`stats = {"exact_duplicate_rows_dropped": n, "exact_duplicate_groups": g}`.
T-SQL: `ROW_NUMBER() OVER (PARTITION BY row_hash ORDER BY source_path) = 1`.

### 3. Key conflicts - `split_key_conflicts(df, pk: list) -> (valid_df, conflict_df, stats)`
After exact duplicates are gone, two rows with the SAME primary key are two DIFFERENT versions of one
record in one snapshot -> we cannot know which is right -> **all rows of that key are rejected**
(rule `GEN-02`, REJECT):
```python
w = Window.partitionBy(*pk)
df = df.withColumn("_versions", F.count(F.lit(1)).over(w))
```
- Rows with any primary-key column NULL are NOT checked here (`_versions` forced to 1); rule `GEN-01`
  rejects them in A3.
- `conflict_df` = rows with `_versions > 1`, plus two columns that every rejected row will carry
  (A3 adds more reasons, A4 writes them):
  `reject_rules ARRAY<STRING>` = `["GEN-02"]`,
  `reject_reasons ARRAY<STRING>` = `["DUP_KEY_CONFLICT: <n> different versions of this key in one snapshot"]`.
- `valid_df` = the other rows (without `_versions`).
- `stats = {"conflict_keys": k, "conflict_rows": r}`.
- T-SQL: `COUNT(*) OVER (PARTITION BY key) > 1` (after removing exact duplicates).

### `deduplicate(df, hash_cols, pk) -> (valid_df, conflict_df, stats)`
`add_row_hash` -> `drop_exact_duplicates` -> `split_key_conflicts`; stats merged into one dict, plus
`hash_columns = len(hash_cols)`, `distinct_hashes`, `rows_in`, `rows_valid`.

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
- Flow per dataset in PART_A order: `read_bronze` -> `clean_dataset` -> `deduplicate(cleaned,
  hash_cols=business_columns(bronze), pk)` -> print the plan block.
  Cache the cleaned df, the clean log and the valid / conflict frames inside the loop; `unpersist()` after.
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
- v0.2 adds, after the derived-columns lines (counts only):
```
dedup:
  hash columns ......... 14   (business source columns; lineage, audit and derived excluded)
  distinct row hashes .. 2
  exact duplicates ..... 0 rows dropped in 0 groups
  key conflicts ........ 0 keys / 0 rows -> rejected (GEN-02)
  rows after dedup ..... 2 valid, 0 rejected so far
```
- Final summary table: one line per dataset (rows, changes, derived columns added, duplicates dropped,
  conflict rows, valid rows) and
  `PLAN: OK (nothing written)`. Exit 0. Any error -> `PLAN: FAIL <dataset>: <class>: <first line>`, exit 1.

## Tests - `tests/silver/` and `pytest.ini`
- `pytest.ini` (project root): `[pytest]`, `testpaths = tests`, `addopts = -q`.
- `tests/silver/conftest.py`: add `src/common` and `src/silver` to `sys.path`; a session-scoped
  `spark` fixture using `get_spark("pytest", load_pipeline_config())` with
  `spark.sql.shuffle.partitions = 1`; stop it at session end. A `rules` fixture loading the real
  `config/silver_rules.yaml`.
- `tests/silver/toy.py` (v0.2): the shared helpers `sql_literal` and `toy_df` MOVED here from
  test_clean.py (same code), so every test file imports them: `from toy import toy_df`.
  conftest.py adds the `tests/silver` folder to `sys.path`.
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
- `tests/silver/test_dedup.py` (v0.2), toy frames via `toy_df` only:
  1. NULL is skipped: `(K1, 'a')` with columns `[ID, A]` and `(K1, 'a', NULL)` with `[ID, A, B]` -> same hash
     (a new all-NULL column does not create a version).
  2. column order does not matter: the same values in columns `[ID, A, B]` and `[B, ID, A]` -> same hash;
     changing one value -> different hash; `A='x', B=NULL` vs `A=NULL, B='x'` -> different hashes.
  3. only `hash_cols` count: two rows differing only in `LOAD_TS` / `ingest_ts` / `STATUS_DERIVED`
     (not in hash_cols) -> same hash.
  4. exact duplicates: 3 identical rows + 1 other -> 2 rows remain, `exact_duplicate_rows_dropped = 2`,
     `exact_duplicate_groups = 1`.
  5. key conflict: K1 twice with different values + K2 once -> conflict_df has the 2 K1 rows with
     `reject_rules == ["GEN-02"]` and a reason starting `DUP_KEY_CONFLICT`; valid_df has only K2.
  6. both: K1 = 2 identical rows + 1 different row -> exact dedup leaves 2 versions -> both rejected
     (`conflict_rows = 2`, `exact_duplicate_rows_dropped = 1`).
  7. NULL key: two rows with `ID` NULL and different values -> NOT in conflict_df (GEN-01 handles them in A3).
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
(v0.2: pytest is already in requirements.txt - skip `pip install pytest`.)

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
- v0.2 (2026-12-01): step A2 - `dedup.py` (NULL-skipping, sorted-column SHA-256 `row_hash` over the
  Bronze business source columns; exact duplicates with ROW_NUMBER over row_hash; same-key conflicts
  rejected with GEN-02 and `reject_rules` / `reject_reasons` arrays); `SOURCE_AUDIT` columns
  (LOAD_RUN_ID, LOAD_TS, SOURCE_FILE) treated as lineage (found in the A1 plan: product 17 columns
  instead of 14); plan prints dedup counts; `tests/silver/toy.py` shared helpers; 7 dedup tests.
  Still writes nothing.
- v0.1.1 (2026-12-01): no Python RDDs. `_empty_log` built in the JVM (`limit(0)` + typed NULLs) instead of
  `createDataFrame([], ...)`; tests build toy frames with SQL VALUES (`toy_df`) instead of
  `createDataFrame`. Reason: on Windows every task over a Python RDD started a new Python process, so
  one test took minutes. Same logic and results (8 tests pass in ~11 s on Linux).
