"""Tests for the Silver DEDUPLICATE step. Toy, made-up values only (never real data)."""
from dedup import add_row_hash, deduplicate, drop_exact_duplicates
from toy import toy_df


def hashes(spark, rows, ddl, hash_cols):
    """row_hash values of a toy frame, in row order."""
    df = add_row_hash(toy_df(spark, rows, ddl), hash_cols)
    return [r["row_hash"] for r in df.collect()]


def test_null_is_skipped(spark):
    a = hashes(spark, [("K1", "a")], "ID string, A string", ["ID", "A"])[0]
    b = hashes(spark, [("K1", "a", None)], "ID string, A string, B string", ["ID", "A", "B"])[0]
    assert a == b, "a new all-NULL column must not change the hash"
    assert len(a) == 64, "row_hash must be 64 hex characters"


def test_column_order_and_values(spark):
    one = hashes(spark, [("K1", "x", "y")], "ID string, A string, B string", ["ID", "A", "B"])[0]
    two = hashes(spark, [("y", "K1", "x")], "B string, ID string, A string", ["B", "ID", "A"])[0]
    assert one == two, "column order must not change the hash"
    changed = hashes(spark, [("K1", "x", "z")], "ID string, A string, B string", ["ID", "A", "B"])[0]
    assert one != changed, "a changed value must change the hash"
    left = hashes(spark, [("K1", "x", None)], "ID string, A string, B string", ["ID", "A", "B"])[0]
    right = hashes(spark, [("K1", None, "x")], "ID string, A string, B string", ["ID", "A", "B"])[0]
    assert left != right, "A='x' and B='x' must hash differently (COL= prefix)"


def test_only_hash_cols_count(spark):
    ddl = "ID string, A string, LOAD_TS string, STATUS_DERIVED string"
    got = hashes(spark, [("K1", "a", "t1", "Active"), ("K1", "a", "t2", "Termed")], ddl, ["ID", "A"])
    assert got[0] == got[1], "audit / derived columns outside hash_cols must not change the hash"


def test_exact_duplicates(spark):
    df = add_row_hash(toy_df(spark, [("K1", "a")] * 3 + [("K2", "b")], "ID string, A string"), ["ID", "A"])
    kept, stats = drop_exact_duplicates(df)
    assert kept.count() == 2, "3 identical rows + 1 other should leave 2 rows"
    assert stats["exact_duplicate_rows_dropped"] == 2
    assert stats["exact_duplicate_groups"] == 1


def test_key_conflict(spark):
    df = toy_df(spark, [("K1", "a"), ("K1", "b"), ("K2", "c")], "ID string, A string")
    valid, conflict, stats = deduplicate(df, ["ID", "A"], ["ID"])
    assert [r["ID"] for r in valid.collect()] == ["K2"], "only K2 should stay valid"
    rows = conflict.collect()
    assert len(rows) == 2 and {r["ID"] for r in rows} == {"K1"}, "both K1 rows must be rejected"
    for r in rows:
        assert list(r["reject_rules"]) == ["GEN-02"], "reject_rules must be ['GEN-02']"
        assert r["reject_reasons"][0].startswith("DUP_KEY_CONFLICT"), "reason must start with DUP_KEY_CONFLICT"
    assert stats["conflict_keys"] == 1 and stats["conflict_rows"] == 2


def test_exact_and_conflict(spark):
    df = toy_df(spark, [("K1", "a"), ("K1", "a"), ("K1", "b")], "ID string, A string")
    valid, conflict, stats = deduplicate(df, ["ID", "A"], ["ID"])
    assert stats["exact_duplicate_rows_dropped"] == 1, "one identical copy should be dropped"
    assert stats["conflict_rows"] == 2, "the 2 remaining versions of K1 must both be rejected"
    assert valid.count() == 0 and conflict.count() == 2


def test_null_key_not_a_conflict(spark):
    df = toy_df(spark, [(None, "a"), (None, "b")], "ID string, A string")
    valid, conflict, stats = deduplicate(df, ["ID", "A"], ["ID"])
    assert conflict.count() == 0, "NULL keys are left to GEN-01, not GEN-02"
    assert stats["conflict_rows"] == 0 and valid.count() == 2
