"""Tests for the Silver CLEAN / DERIVE step. Toy, made-up values only (never real data)."""
from datetime import date
from decimal import Decimal

from clean import clean_dataset
from silver_io import sensitive_columns

AS_OF = "2026-11-29"
DASH = "–"   # en dash, as in the source text "332710 – Machine Shops"


def sql_literal(value) -> str:
    """Python value -> Spark SQL literal: None -> NULL, date -> DATE'YYYY-MM-DD', text -> 'quoted' (' doubled)."""
    if value is None:
        return "NULL"
    if isinstance(value, date):
        return f"DATE'{value.isoformat()}'"
    return "'" + str(value).replace("'", "''") + "'"


def toy_df(spark, rows, ddl):
    """Toy DataFrame from SQL VALUES (stays in the JVM; spark.createDataFrame would make a Python RDD).

    T-SQL: SELECT CAST(c1 AS type) AS name, ... FROM (VALUES (...), (...)) AS t(c1, ...)
    """
    cols = [part.strip().split(None, 1) for part in ddl.split(",")]
    aliases = [f"c{i + 1}" for i in range(len(cols))]
    values = ", ".join("(" + ", ".join(sql_literal(v) for v in row) + ")" for row in rows)
    select = ", ".join(f"CAST({a} AS {typ}) AS {name}" for a, (name, typ) in zip(aliases, cols))
    return spark.sql(f"SELECT {select} FROM VALUES {values} AS t({', '.join(aliases)})")


def run(spark, rules, datasets_cfg, dataset, rows, ddl, as_of=AS_OF):
    """Clean a toy frame; return (cleaned rows as dicts keyed by position, log rows as a list of dicts)."""
    df = toy_df(spark, rows, ddl)
    ds_cfg = datasets_cfg["datasets"][dataset]
    sens = sensitive_columns(ds_cfg, datasets_cfg["defaults"])
    cleaned, log = clean_dataset(df, dataset, rules, ds_cfg, sens, as_of)
    return [r.asDict() for r in cleaned.collect()], [r.asDict() for r in log.collect()]


def by_key(rows, key):
    """{key value: row dict}."""
    return {r[key]: r for r in rows}


def logged(log, column, rule, key=None):
    """True if the log holds a row for this column and rule (optionally for one record key)."""
    return any(r["column_name"] == column and r["rule"] == rule and (key is None or r["record_key"] == key)
               for r in log)


def test_trim_and_empty_to_null(spark, rules, datasets_cfg):
    rows, log = run(spark, rules, datasets_cfg, "product",
                    [("P1", "  Active ", "   ")],
                    "PRODUCT_ID string, PRODUCT_STATUS string, PRODUCT_NAME string")
    r = rows[0]
    assert r["PRODUCT_STATUS"] == "Active", "'  Active ' should be trimmed to 'Active'"
    assert r["PRODUCT_NAME"] is None, "whitespace-only should become NULL"
    assert logged(log, "PRODUCT_STATUS", "trim", "P1"), "trim of PRODUCT_STATUS not logged"
    assert logged(log, "PRODUCT_NAME", "trim", "P1"), "trim of the blank value not logged"
    assert logged(log, "PRODUCT_NAME", "empty_to_null", "P1"), "empty_to_null not logged"


def test_null_token(spark, rules, datasets_cfg):
    rows, log = run(spark, rules, datasets_cfg, "product",
                    [("P1", "N/A", "N/A (not state-filed)"), ("P2", "None", "NY")],
                    "PRODUCT_ID string, NETWORK_FAMILY string, FILING_STATE_CODE string")
    got = by_key(rows, "PRODUCT_ID")
    assert got["P1"]["NETWORK_FAMILY"] is None, "'N/A' should become NULL"
    assert logged(log, "NETWORK_FAMILY", "null_token", "P1"), "null_token not logged"
    assert got["P2"]["NETWORK_FAMILY"] == "None", "'None' is a real value and must stay"
    assert not logged(log, "FILING_STATE_CODE", "null_token"), "FILING_STATE_CODE is exempt from null_token"


def test_value_map_case_insensitive(spark, rules, datasets_cfg):
    rows, _ = run(spark, rules, datasets_cfg, "account_plan",
                  [("S1", " yes ", "TERMINATED"), ("S2", "Maybe", "Active")],
                  "PLAN_SELECTION_ID string, DEFAULT_PLAN_FLAG string, SELECTION_STATUS string")
    got = by_key(rows, "PLAN_SELECTION_ID")
    assert got["S1"]["DEFAULT_PLAN_FLAG"] == "Y", "' yes ' should map to Y"
    assert got["S1"]["SELECTION_STATUS"] == "Termed", "'TERMINATED' should map to Termed"
    assert got["S2"]["DEFAULT_PLAN_FLAG"] == "Maybe", "unknown value must stay unchanged"
    emp, _ = run(spark, rules, datasets_cfg, "subscriber", [("U1", "Terminated")],
                 "SUBSCRIBER_ID string, EMPLOYMENT_STATUS string")
    assert emp[0]["EMPLOYMENT_STATUS"] == "Terminated", "EMPLOYMENT_STATUS 'Terminated' must not become Termed"


def test_sensitive_column_not_logged(spark, rules, datasets_cfg):
    _, log = run(spark, rules, datasets_cfg, "account",
                 [("A1", " 12-3456789 ")], "ACCOUNT_HCC_ID string, TAX_ID_EIN string")
    rows = [r for r in log if r["column_name"] == "TAX_ID_EIN"]
    assert rows, "the TAX_ID_EIN change should be logged"
    for r in rows:
        assert r["before_value"] is None and r["after_value"] is None, "values of a sensitive column must be NULL in the log"
        assert r["is_sensitive"] is True, "is_sensitive must be true"


def test_pattern_derive(spark, rules, datasets_cfg):
    rows, _ = run(spark, rules, datasets_cfg, "account",
                  [("A1", f"332710 {DASH} Machine Shops"), ("A2", "garbage")],
                  "ACCOUNT_HCC_ID string, INDUSTRY_NAICS string")
    got = by_key(rows, "ACCOUNT_HCC_ID")
    assert (got["A1"]["NAICS_CODE"], got["A1"]["NAICS_DESCRIPTION"]) == ("332710", "Machine Shops")
    assert got["A2"]["NAICS_CODE"] is None and got["A2"]["NAICS_DESCRIPTION"] is None, "no match -> both NULL"
    tc, _ = run(spark, rules, datasets_cfg, "transaction_code", [("AD", "021 - Addition")],
                "TRANSACTION_CODE string, X12_834_MAINTENANCE_TYPE string")
    assert (tc[0]["X12_834_MAINT_TYPE_CODE"], tc[0]["X12_834_MAINT_TYPE_TEXT"]) == ("021", "Addition"), \
        "hyphen form must work and keep the leading zero"


def test_copay_derive(spark, rules, datasets_cfg):
    rows, _ = run(spark, rules, datasets_cfg, "plan",
                  [("B1", "$25.00"), ("B2", "$1,250.00"), ("B3", "Deductible, then 10%"), ("B4", "call us")],
                  "BENEFIT_PLAN_ID string, PCP_COPAY string")
    got = by_key(rows, "BENEFIT_PLAN_ID")
    assert got["B1"]["PCP_COPAY_AMT"] == Decimal("25.00") and got["B1"]["PCP_DEDUCTIBLE_FIRST_FLAG"] == "N"
    assert got["B1"]["PCP_AFTER_DEDUCTIBLE_PCT"] is None
    assert got["B2"]["PCP_COPAY_AMT"] == Decimal("1250.00"), "comma in amount must be removed"
    assert got["B3"]["PCP_COPAY_AMT"] is None and got["B3"]["PCP_DEDUCTIBLE_FIRST_FLAG"] == "Y"
    assert got["B3"]["PCP_AFTER_DEDUCTIBLE_PCT"] == Decimal("0.1000"), "10% should be 0.1000"
    b4 = got["B4"]
    assert b4["PCP_COPAY_AMT"] is None and b4["PCP_DEDUCTIBLE_FIRST_FLAG"] is None \
        and b4["PCP_AFTER_DEDUCTIBLE_PCT"] is None, "unmatched text -> all three NULL"


def test_tiers_list(spark, rules, datasets_cfg):
    rows, _ = run(spark, rules, datasets_cfg, "account_plan",
                  [("S1", "EE / EE+Children / Family")],
                  "PLAN_SELECTION_ID string, COVERAGE_TIERS_OFFERED string")
    assert rows[0]["COVERAGE_TIERS_OFFERED_LIST"] == ["EE", "EE+Child(ren)", "Family"]


def test_status_derived(spark, rules, datasets_cfg):
    data = [("A1", date(2026, 12, 1), None),
            ("A2", date(2026, 1, 1), date(2026, 11, 28)),
            ("A3", date(2026, 1, 1), date(2026, 11, 29)),
            ("A4", date(2026, 1, 1), None)]
    rows, _ = run(spark, rules, datasets_cfg, "account", data,
                  "ACCOUNT_HCC_ID string, EFFECTIVE_DATE date, TERMINATION_DATE date")
    got = by_key(rows, "ACCOUNT_HCC_ID")
    assert got["A1"]["STATUS_DERIVED"] == "Pending", "effective in the future -> Pending"
    assert got["A2"]["STATUS_DERIVED"] == "Termed", "terminated yesterday -> Termed"
    assert got["A3"]["STATUS_DERIVED"] == "Active", "termination = as_of is still Active"
    assert got["A4"]["STATUS_DERIVED"] == "Active", "no termination date -> Active"
