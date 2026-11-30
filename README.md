# US Healthcare Payer Data Engineering – Python Upskill

A hands-on data engineering project built around a **US healthcare commercial payer data model**
(employer accounts, products, plans, plan offerings, subscribers, members, enrollment and coverage
transactions), using **synthetic data only**.

The goal is to practise modern data engineering on a domain I know well from 15+ years of SQL
development in US healthcare: config-driven Python and PySpark pipelines, a Bronze / Silver / Gold
lakehouse on Apache Iceberg, data quality rules grounded in payer business rules, and AI-assisted
development with Claude Code.

> **Data notice:** all data in this project is synthetic. No real member, employer or health
> information is used. Data files are not published in this repository.

---

## Pipeline

```
CSV / JSON  ──► schema reader ──► SQL Server ──► Parquet export ──► Bronze ──► Silver ──► Gold ──► AWS (S3 / Glue)
 (raw files)    (profile, mask)   stg → payer     + manifest        (PySpark)   (Iceberg)
                                  (typed, PK/FK)                     ✅          ▶ next      planned    planned
```

| Step | Script | Result (latest run) |
|---|---|---|
| Schema reader | `src/common/schema_reader.py` | 9 datasets, CSV + JSON compared, privacy check PASS |
| SQL Server load | `src/common/sqlserver_loader.py` (`ddl` / `create` / `load` / `verify`) | 175 rows, 21 foreign keys, VERIFY PASS |
| Parquet export | `src/common/sqlserver_exporter.py` (`export` / `verify`) | 9 files + manifest (rows, schema, sha256), VERIFY PASS |
| Bronze ingest | `src/bronze/bronze_ingest.py` (`ingest` / `verify`) | 9 datasets, partitioned by `export_date`, VERIFY PASS |
| Iceberg setup | `src/common/spark_session.py` + `tools/iceberg_smoke_test.py` | local `lake` catalog, toy SCD2 MERGE test PASS |
| Silver | `config/silver_rules.yaml` (rules ready) | design agreed, build next |

## Payer data model – 9 datasets (load order)

| # | Dataset | Primary key | Depends on |
|---|---|---|---|
| 1 | account – employer groups (top) and child accounts (location, class, union, COBRA, retiree) | `ACCOUNT_HCC_ID` | – (self-reference to parent) |
| 2 | product – fully insured and self-funded (ASO) products | `PRODUCT_ID` | – |
| 3 | plan – PPO / HMO / HDHP / EPO benefit plans | `BENEFIT_PLAN_ID` | product (self-reference: replaced-by plan) |
| 4 | account_plan – which plans each account offers, tiers, default plan | `PLAN_SELECTION_ID` | account, plan |
| 5 | subscriber – employees, COBRA continuees, retirees | `SUBSCRIBER_ID` | – |
| 6 | member – subscribers and their dependents | `MEMBER_ID` | subscriber |
| 7 | member_enrollment – coverage spans (account, plan, tier, dates) | `ENROLLMENT_ID` | member, account_plan |
| 8 | transaction_code – coverage events mapped to X12 834 maintenance types | `TRANSACTION_CODE` | – |
| 9 | coverage_transaction – event history (add, plan change, tier change, transfer, termination) | `TRANSACTION_ID` | member_enrollment, transaction_code |

Two synthetic employer groups: a fully insured manufacturer (Michigan) and a self-funded ASO hospital
system (Texas), with salaried, hourly, union, divested-plant, COBRA and early-retiree accounts.

## Design highlights

**SQL Server (source):** `stg` schema (raw text) → `payer` schema (typed, primary / unique / foreign
keys) in one transaction per full reload; audit columns `LOAD_RUN_ID`, `LOAD_TS`, `SOURCE_FILE`;
`etl.load_log`.

**Parquet export:** read-only; every table must come from the same successful load run; explicit
pyarrow types (exact decimals, `timestamp[ms]`); a manifest per export date with row counts, schema
and sha256; two-phase folder swap with rollback.

**Bronze (PySpark):** raw history, no transformations; one partition per `export_date` (dynamic
overwrite); lineage columns `ingest_run_id`, `ingest_ts` (UTC), `export_run_id`, `source_path`,
`export_date`; manifest checks before writing; schema changes: new column = warning,
removed / changed column = stop; a JSON control log per run.

**Silver (Apache Iceberg) – designed, rules in `config/silver_rules.yaml`:**
- Clean → Deduplicate → Validate → SCD2 history with Iceberg `MERGE`
- every cleaned value logged (sensitive columns: column and rule only, never values)
- 54 rules with severity **REJECT** (row goes to `<dataset>_rejected` with reasons), **WARN** (row kept,
  issue logged) or **STOP** (run stops, e.g. too many keys missing from a snapshot)
- payer rules include: coverage dates inside the plan offering, no overlapping spans, dependents
  covered only within the subscriber's merged continuous span, coverage tier matches covered
  dependents, ACA 90-day waiting period, ACA dependent coverage to age 26, COBRA plan offered to the
  originating account, retro and future-dated transaction logic
- SCD2 on snapshot time (`valid_from` = export date), business dates kept as normal columns, so
  late-arriving and backdated changes are answerable both "as known on" and "as effective on"

## Tech stack and environment

| Component | Version | Note |
|---|---|---|
| Python | 3.11.9 (project `.venv`) | 3.11 because PySpark 4.1.x crashes on Windows with Python 3.12+ ([SPARK-53759](https://issues.apache.org/jira/browse/SPARK-53759)) |
| PySpark | 4.1.1 | matches AWS Glue 6.0 (Spark 4.1.1); newest Spark line Iceberg supports |
| Apache Iceberg | 1.11.0 runtime (`iceberg-spark-runtime-4.1_2.13`) | matches AWS Glue 6.0; tables use format version 2 (readable by Athena) |
| Java | 21 | |
| SQL Server | 2025 Express | database `USHealthcare_db` |
| pandas / pyarrow / pyodbc | see `requirements.txt` | |
| Claude Code (VS Code) | – | scripts are generated from project skills (`SKILL.md`) |

`spark_session.get_spark()` always starts Spark workers with the Python that runs the script, so an
inherited `PYSPARK_PYTHON` from another project cannot break this one.

## Project structure

```
.claude/skills/              Claude Code skills - each one generates / updates a script
  csv-json-schema-reader/    sqlserver-raw-loader/    sqlserver-parquet-exporter/
  bronze-ingest/             iceberg-setup/
config/
  datasets.yaml              per-dataset settings: header map, types, keys, relationships, masking
  pipeline.yaml              lake paths, Spark settings, Iceberg catalog
  silver_rules.yaml          Silver cleaning maps, business parameters and rule catalogue
  schemas/                   generated schema, comparison and privacy-check files (masked)
sql/ddl/                     generated DDL: schemas, load log, stg, payer, foreign keys
src/common/                  schema_reader, db_config, sqlserver_loader, sqlserver_exporter, spark_session
src/bronze/                  bronze_ingest
tools/                       spark / Iceberg smoke tests, Bronze SQL viewer, ingest_ts check
jars/                        local Iceberg runtime jar (not published)
data/                        raw, export, lake (bronze / silver / gold) - files not published
```

## Run it (Windows PowerShell, project root)

```powershell
py -3.11 -m venv .venv
.\.venv\Scripts\Activate.ps1
pip install -r requirements.txt
# Iceberg jar (once): download iceberg-spark-runtime-4.1_2.13-1.11.0.jar from Maven Central into jars\

python src\common\schema_reader.py                         # profile raw files + privacy check
python src\common\sqlserver_loader.py create                # create schemas and tables (safe to re-run)
python src\common\sqlserver_loader.py load
python src\common\sqlserver_loader.py verify
python src\common\sqlserver_exporter.py export
python src\common\sqlserver_exporter.py verify --date <YYYY-MM-DD>
python src\bronze\bronze_ingest.py ingest
python src\bronze\bronze_ingest.py verify --date <YYYY-MM-DD>

python tools\spark_smoke_test.py                            # Spark + Python worker check
python tools\iceberg_smoke_test.py                          # Iceberg toy SCD2 test (cleanup: add "cleanup")
python tools\bronze_sql.py "SELECT * FROM plan"             # read-only SQL on Bronze (local only)
```

Database settings are read from a local `.env` file, which is not published.

## How the scripts are built

Each script is generated once by a Claude Code skill (`.claude/skills/<name>/SKILL.md`) and then
updated in place: the skill is versioned (change log at the end of each `SKILL.md`), and an update is
a request to "sync the script with skill vX.Y". Every script is reviewed before it is first run, and
each layer has a `verify` command. Reviews and verify checks have caught, for example, a missing foreign key
(SQL Server Msg 1753), a `timestamp[s]` vs `[ms]` export mismatch and a UTC time-zone bug in Bronze.

## Data protection

Built with synthetic data only, following HIPAA-aligned practices. This is not a compliance certification.

- Sensitive columns are classified in `config/datasets.yaml` (names, DOB, address, ZIP, hire date,
  identifiers) and masked in every generated output, preview and log
- An automated privacy check scans all outputs after each schema-reader run
  (`config/schemas/privacy_check.json`: PASS / FAIL, never the values)
- Pipeline scripts log counts, schemas and paths only; they never print data rows
- `.env`, data files, logs, jars and virtual environments are excluded via `.gitignore`

## Roadmap

- [x] Config-driven schema reader with privacy check (9 datasets)
- [x] SQL Server raw load (stg → payer, keys and foreign keys)
- [x] Parquet export with manifest
- [x] Bronze layer (PySpark, partitioned history, lineage, control log)
- [x] Iceberg local catalog + SCD2 MERGE smoke test
- [x] Silver design and rule catalogue (`silver_rules.yaml`)
- [ ] Silver part A: reference datasets (account, product, plan, account_plan, transaction_code)
- [ ] Silver part B: subscriber, member, enrollment, coverage transactions (family and span rules)
- [ ] COBRA enhancement: structured qualifying-event columns, schema evolution and SCD2 corrections
- [ ] Gold layer
- [ ] AWS: S3 + Glue 6.0 + Glue Data Catalog

## Author

**Saranya** – SQL developer moving into data engineering, with a US healthcare payer background.
