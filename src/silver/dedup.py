"""Silver DEDUPLICATE step (v0.2): row hash, exact duplicates, same-key conflicts.

Runs on the CLEANED frame. Built-in Spark functions only (no UDFs, no .rdd, no collect of data rows).
Counts are the only thing returned to the caller; no data values are printed or logged.
"""
from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F
from pyspark.sql.types import ArrayType

SEP = "\u001f"   # unit separator: does not occur in the data
ORDER_CANDIDATES = ["source_path", "ingest_ts"]


def _as_text(df: DataFrame, name: str):
    """Column value as text: ISO dates, true/false, arrays joined with ','. T-SQL: CAST(col AS VARCHAR)."""
    dtype = df.schema[name].dataType
    if isinstance(dtype, ArrayType):
        return F.array_join(F.col(name).cast("array<string>"), ",")
    return F.col(name).cast("string")


def add_row_hash(df: DataFrame, hash_cols: list) -> DataFrame:
    """Add row_hash = SHA-256 over 'COL=value' parts of the sorted hash columns, NULL parts skipped.

    hash_cols = business columns of the BRONZE frame (no lineage, audit or derived columns).
    T-SQL: HASHBYTES('SHA2_256', CONCAT_WS(CHAR(31), 'COL1=' + c1, 'COL2=' + c2, ...)) (CONCAT_WS skips NULLs).
    """
    parts = [F.when(F.col(c).isNotNull(), F.concat(F.lit(f"{c}="), _as_text(df, c)))
             for c in sorted(hash_cols) if c in df.columns]
    return df.withColumn("row_hash", F.sha2(F.concat_ws(SEP, *parts), 256))


def drop_exact_duplicates(df: DataFrame):
    """Keep one row per row_hash. Returns (df, stats). T-SQL: ROW_NUMBER() OVER (PARTITION BY row_hash ORDER BY source_path) = 1."""
    order = [F.col(c).asc_nulls_last() for c in ORDER_CANDIDATES if c in df.columns] or [F.col("row_hash")]
    w = Window.partitionBy("row_hash").orderBy(*order)
    kept = df.withColumn("_rn", F.row_number().over(w)).where("_rn = 1").drop("_rn")
    rows_in, rows_kept = df.count(), kept.count()
    groups = df.groupBy("row_hash").count().where("count > 1").count()
    return kept, {"exact_duplicate_rows_dropped": rows_in - rows_kept, "exact_duplicate_groups": groups}


def split_key_conflicts(df: DataFrame, pk: list):
    """Rows sharing a primary key (after exact dedup) are different versions -> reject ALL of them (GEN-02).

    Rows with a NULL key column are not checked here (GEN-01 handles them in A3).
    Returns (valid_df, conflict_df, stats). T-SQL: COUNT(*) OVER (PARTITION BY key) > 1.
    """
    any_null = F.lit(False)
    for c in pk:
        any_null = any_null | F.col(c).isNull()
    counted = df.withColumn("_versions", F.when(any_null, F.lit(1)).otherwise(F.count(F.lit(1)).over(Window.partitionBy(*pk))))
    conflict = (counted.where("_versions > 1")
                .withColumn("reject_rules", F.array(F.lit("GEN-02")))
                .withColumn("reject_reasons", F.array(F.concat(
                    F.lit("DUP_KEY_CONFLICT: "), F.col("_versions").cast("string"),
                    F.lit(" different versions of this key in one snapshot"))))
                .drop("_versions"))
    valid = counted.where("_versions = 1").drop("_versions")
    return valid, conflict, {"conflict_keys": conflict.select(*pk).distinct().count(), "conflict_rows": conflict.count()}


def deduplicate(df: DataFrame, hash_cols: list, pk: list):
    """add_row_hash -> drop_exact_duplicates -> split_key_conflicts. Returns (valid_df, conflict_df, stats)."""
    rows_in = df.count()
    hashed = add_row_hash(df, hash_cols)
    unique, exact = drop_exact_duplicates(hashed)
    valid, conflict, conf = split_key_conflicts(unique, pk)
    stats = {"hash_columns": len(hash_cols), "rows_in": rows_in,
             "distinct_hashes": rows_in - exact["exact_duplicate_rows_dropped"],
             **exact, **conf, "rows_valid": valid.count()}
    return valid, conflict, stats
