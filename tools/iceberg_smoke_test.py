"""Iceberg smoke test for us-healthcare-de (run from the project root). Uses TOY data only.

    python tools/iceberg_smoke_test.py            # run the test (drops and rebuilds the sandbox table)
    python tools/iceberg_smoke_test.py cleanup    # drop the sandbox table and namespace

Builds lake.sandbox.smoke_scd (a tiny SCD2 table), merges a second snapshot, shows snapshots, time travel,
schema evolution and the folders Iceberg wrote. Reads no real data; writes only under <warehouse>/sandbox/.
"""
import logging
import platform
import sys
from datetime import date
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src" / "common"))
from spark_session import get_spark, load_pipeline_config, iceberg_catalog, resolve_path  # noqa: E402

logging.basicConfig(level=logging.INFO, format="%(message)s")


class StepFailed(Exception):
    """A smoke-test step failed; carries the step name for the final FAIL line."""

    def __init__(self, step: str, reason: str):
        super().__init__(reason)
        self.step = step
        self.reason = reason


def ok(n: int, message: str) -> None:
    """Print a STEP n OK line."""
    print(f"STEP {n} OK  {message}")


def expect(step: str, what: str, expected, actual) -> None:
    """Raise StepFailed with expected vs actual numbers if they differ."""
    if expected != actual:
        raise StepFailed(step, f"{what}: expected {expected}, got {actual}")


def scalar(spark, sql: str):
    """Run a SQL query and return the first column of the first row."""
    return spark.sql(sql).collect()[0][0]


def check_session(cfg: dict):
    """Step 1: start the session and show the Spark version and catalog class."""
    spark = get_spark("iceberg-smoke", cfg)
    cat = iceberg_catalog(cfg)
    ok(1, f"Spark {spark.version}, spark.sql.catalog.{cat} = {spark.conf.get(f'spark.sql.catalog.{cat}')}")
    return spark


def check_worker_python(spark) -> None:
    """Step 2: a Python UDF must run on the same Python version as the driver."""
    from pyspark.sql import functions as F

    worker_udf = F.udf(lambda: platform.python_version(), "string")
    worker = spark.range(1).select(worker_udf().alias("v")).collect()[0]["v"]
    driver = platform.python_version()
    expect("worker Python", "Python version (driver vs worker)", driver, worker)
    ok(2, f"worker Python {worker} = driver Python {driver}")


def create_table(spark, ns: str, table: str, fmt: int) -> None:
    """Step 3: create the namespace and a fresh toy SCD2 table."""
    spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {ns}")
    spark.sql(f"DROP TABLE IF EXISTS {table} PURGE")
    spark.sql(f"""
        CREATE TABLE {table} (
          id INT, label STRING, row_hash STRING,
          valid_from DATE, valid_to DATE, is_current BOOLEAN
        ) USING iceberg
        TBLPROPERTIES ('format-version' = '{fmt}')
    """)
    ok(3, f"created {table} (format-version {fmt})")


def load_snapshot1(spark, table: str) -> None:
    """Step 4: insert 3 rows (snapshot 1)."""
    spark.sql(f"""
        INSERT INTO {table}
        SELECT id, label, sha2(label, 256), DATE'2026-11-29', DATE'9999-12-31', true
        FROM VALUES (1, 'alpha'), (2, 'beta'), (3, 'gamma') AS v(id, label)
    """)
    expect("snapshot 1", "row count", 3, scalar(spark, f"SELECT count(*) FROM {table}"))
    ok(4, "snapshot 1 loaded: 3 rows")


def merge_snapshot2(spark, table: str) -> None:
    """Step 5a: SCD2 MERGE of the next toy snapshot (1 unchanged, 2 changed, 4 new)."""
    from pyspark.sql import functions as F

    src = (spark.createDataFrame([(1, "alpha"), (2, "beta-v2"), (4, "delta")], "id INT, label STRING")
           .withColumn("row_hash", F.sha2(F.col("label"), 256))
           .withColumn("valid_from", F.lit(date(2026, 11, 30))))
    src.createOrReplaceTempView("src")
    spark.sql(f"""
        MERGE INTO {table} t
        USING (
          SELECT s.id AS merge_key, s.* FROM src s
          UNION ALL
          SELECT CAST(NULL AS INT) AS merge_key, s.*
          FROM src s JOIN {table} c ON s.id = c.id AND c.is_current AND s.row_hash <> c.row_hash
        ) m
        ON t.id = m.merge_key AND t.is_current
        WHEN MATCHED AND t.row_hash <> m.row_hash THEN
          UPDATE SET is_current = false, valid_to = m.valid_from
        WHEN NOT MATCHED THEN
          INSERT (id, label, row_hash, valid_from, valid_to, is_current)
          VALUES (m.id, m.label, m.row_hash, m.valid_from, DATE'9999-12-31', true)
    """)


def check_scd2(spark, table: str) -> None:
    """Step 5b: verify the SCD2 result of the MERGE."""
    s = "SCD2 merge"
    expect(s, "total rows", 5, scalar(spark, f"SELECT count(*) FROM {table}"))
    expect(s, "current rows", 4, scalar(spark, f"SELECT count(*) FROM {table} WHERE is_current"))
    v2 = spark.sql(f"SELECT label, valid_to, is_current FROM {table} WHERE id = 2 ORDER BY valid_from").collect()
    expect(s, "versions of id 2", 2, len(v2))
    old, new = v2
    expect(s, "id 2 old version", ("beta", date(2026, 11, 30), False), (old.label, old.valid_to, old.is_current))
    expect(s, "id 2 new version", ("beta-v2", True), (new.label, new.is_current))
    expect(s, "versions of id 1", 1, scalar(spark, f"SELECT count(*) FROM {table} WHERE id = 1"))
    expect(s, "current versions of id 4", 1,
           scalar(spark, f"SELECT count(*) FROM {table} WHERE id = 4 AND is_current"))
    expect(s, "current versions of id 3", 1,
           scalar(spark, f"SELECT count(*) FROM {table} WHERE id = 3 AND is_current"))
    ok(5, "SCD2 MERGE: 5 rows, 4 current; id 2 has 2 versions; id 1 unchanged; id 4 new; id 3 kept")


def show_table(spark, table: str) -> None:
    """Step 6: print the toy table (toy data only, so printing is allowed here)."""
    spark.table(table).orderBy("id", "valid_from").show(truncate=False)
    ok(6, "table shown")


def show_snapshots(spark, table: str) -> None:
    """Step 7: list snapshots and time-travel to the first one."""
    snaps = spark.sql(f"SELECT snapshot_id, committed_at, operation FROM {table}.snapshots ORDER BY committed_at")
    snaps.show(truncate=False)
    rows = snaps.collect()
    expect("snapshots", "snapshot operations", ["append", "overwrite"], [r.operation for r in rows])
    first = rows[0].snapshot_id
    expect("time travel", "row count at first snapshot", 3,
           scalar(spark, f"SELECT count(*) FROM {table} VERSION AS OF {first}"))
    ok(7, f"2 snapshots (append, overwrite); VERSION AS OF {first} has 3 rows")
    print("     time travel works, but snapshots are deleted when expired - SCD2 columns are the durable history")


def check_schema_evolution(spark, table: str) -> None:
    """Step 8: ADD COLUMN must not rewrite data files; old rows get NULL."""
    s = "schema evolution"
    before = scalar(spark, f"SELECT count(*) FROM {table}.files")
    spark.sql(f"ALTER TABLE {table} ADD COLUMN note STRING")
    if "note" not in spark.table(table).columns:
        raise StepFailed(s, "column 'note' not found after ALTER TABLE")
    expect(s, "rows with note IS NULL", 5, scalar(spark, f"SELECT count(*) FROM {table} WHERE note IS NULL"))
    after = scalar(spark, f"SELECT count(*) FROM {table}.files")
    expect(s, "data file count (no rewrite)", before, after)
    ok(8, f"column 'note' added; 5 rows have NULL; data files unchanged ({after})")


def list_folders(cfg: dict) -> None:
    """Step 9: list the data and metadata files Iceberg wrote (names only; local warehouse only)."""
    warehouse = cfg["iceberg"]["warehouse"]
    if str(warehouse).startswith(("s3://", "s3a://")):
        ok(9, "warehouse is on S3: folder listing skipped")
        return
    base = Path(resolve_path(warehouse)) / "sandbox" / "smoke_scd"
    shown = f"{str(warehouse).rstrip('/')}/sandbox/smoke_scd"
    print(f"     folder: {shown}")
    for sub in ("data", "metadata"):
        names = sorted(p.name for p in (base / sub).rglob("*") if p.is_file())
        print(f"     {sub}/: {len(names)} files")
        for name in names:
            print(f"       {name}")
    ok(9, "folders listed")


def cleanup(spark, ns: str, table: str) -> None:
    """Drop the sandbox table and namespace."""
    spark.sql(f"DROP TABLE IF EXISTS {table} PURGE")
    spark.sql(f"DROP NAMESPACE IF EXISTS {ns}")
    print(f"Dropped table {table} and namespace {ns} (if they existed).")


def short_error(exc: BaseException) -> str:
    """Class name plus the first line of the message, max 300 characters."""
    text = str(exc).strip()
    first = text.splitlines()[0] if text else ""
    return f"{type(exc).__name__}: {first}"[:300]


def main(argv: list) -> int:
    """Run the smoke test (or cleanup) and return the exit code."""
    cfg = load_pipeline_config()
    catalog = iceberg_catalog(cfg)
    ns, table = f"{catalog}.sandbox", f"{catalog}.sandbox.smoke_scd"
    command = argv[1] if len(argv) > 1 else "run"
    if command not in ("run", "cleanup"):
        print("Usage: python tools/iceberg_smoke_test.py [cleanup]")
        return 2
    spark, step = None, "session"
    try:
        spark = check_session(cfg)
        if command == "cleanup":
            cleanup(spark, ns, table)
            return 0
        step = "worker Python"
        check_worker_python(spark)
        step = "create table"
        create_table(spark, ns, table, cfg["iceberg"]["format_version"])
        step = "snapshot 1"
        load_snapshot1(spark, table)
        step = "SCD2 merge"
        merge_snapshot2(spark, table)
        check_scd2(spark, table)
        step = "show table"
        show_table(spark, table)
        step = "snapshots"
        show_snapshots(spark, table)
        step = "schema evolution"
        check_schema_evolution(spark, table)
        step = "folders"
        list_folders(cfg)
        print("ICEBERG SMOKE TEST: PASS")
        return 0
    except StepFailed as exc:
        print(f"ICEBERG SMOKE TEST: FAIL {exc.step}: {exc.reason}")
        return 1
    except Exception as exc:
        print(f"ICEBERG SMOKE TEST: FAIL {step}: {short_error(exc)}")
        return 1
    finally:
        if spark is not None:
            spark.stop()


if __name__ == "__main__":
    sys.exit(main(sys.argv))
