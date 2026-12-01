"""Silver CLEAN and DERIVE steps (built-in Spark functions only: no UDFs, no .rdd, no collect of data rows).

clean_dataset() cleans the business columns of one Bronze DataFrame, adds the derived columns and returns
(cleaned DataFrame, clean-log DataFrame). The clean log holds one row per changed value; for sensitive
columns before/after are NULL. derive_report() returns count-only text lines for the plan output.
Functions receive DataFrames; there is no global Spark session here.
"""
from dataclasses import dataclass
from functools import reduce

from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import BooleanType, StringType, StructField, StructType

from silver_io import NON_BUSINESS

LOG_SCHEMA = StructType([
    StructField("dataset", StringType()), StructField("record_key", StringType()),
    StructField("column_name", StringType()), StructField("rule", StringType()),
    StructField("before_value", StringType()), StructField("after_value", StringType()),
    StructField("is_sensitive", BooleanType()),
])

STATUS_COLUMN = {"account": "ACCOUNT_STATUS", "plan": "PLAN_STATUS",
                 "account_plan": "SELECTION_STATUS", "member_enrollment": "ENROLLMENT_STATUS"}

AMT_RE = r"^\$([0-9,]+(\.[0-9]{1,2})?)$"
DED_RE = r"(?i)^Deductible, then ([0-9]+(\.[0-9]+)?)%$"
ZIP_RE = r"^(\d{5})-?(\d{4})$"


@dataclass
class Ctx:
    """What every step needs: dataset name, primary key columns, sensitive columns, the `clean` rules."""
    dataset: str
    pk: list
    sensitive: set
    clean: dict


# --------------------------------------------------------------------------- #
# Helpers
# --------------------------------------------------------------------------- #
def business_columns(df: DataFrame) -> list:
    """All columns except the Bronze lineage columns and the source audit columns (NON_BUSINESS)."""
    return [c for c in df.columns if c not in NON_BUSINESS]


def string_columns(df: DataFrame) -> list:
    """Business columns of string type (lineage and source audit excluded). T-SQL: columns of type VARCHAR/NVARCHAR."""
    return [f.name for f in df.schema.fields if f.name not in NON_BUSINESS and isinstance(f.dataType, StringType)]


def _null_str() -> Column:
    """A typed NULL string literal."""
    return F.lit(None).cast("string")


def _empty_log(df: DataFrame) -> DataFrame:
    """Empty clean log with the right schema, built in the JVM (no Python RDD, no Python worker processes).

    T-SQL: SELECT ... WHERE 1 = 0
    """
    return df.limit(0).select([F.lit(None).cast(f.dataType).alias(f.name) for f in LOG_SCHEMA.fields])


def _union(logs: list, df: DataFrame) -> DataFrame:
    """Union clean-log frames (or an empty one). T-SQL: UNION ALL."""
    return reduce(DataFrame.unionByName, logs) if logs else _empty_log(df)


def _record_key(df: DataFrame, pk: list) -> Column:
    """Primary key columns joined with '|' as text. T-SQL: CONCAT_WS('|', k1, k2)."""
    missing = [c for c in pk if c not in df.columns]
    if not pk or missing:
        raise ValueError(f"primary key column(s) not in data: {', '.join(missing) or '(none configured)'}")
    return F.concat_ws("|", *[F.coalesce(F.col(c).cast("string"), F.lit("")) for c in pk])


def _map_expr(mapping: dict) -> Column:
    """Literal Spark map from a dict (lower-case source -> standard value). T-SQL: a lookup table."""
    items = []
    for key, value in mapping.items():
        items += [F.lit(str(key)), F.lit(str(value))]
    return F.create_map(*items)


def _apply(df: DataFrame, ctx: Ctx, rule: str, new_cols: dict):
    """Replace columns with new expressions and log every changed value.

    Changed = NOT (before <=> after) (null-safe). T-SQL: ISNULL(before,'~') <> ISNULL(after,'~').
    Returns (new df, log df).
    """
    if not new_cols:
        return df, _empty_log(df)
    key = _record_key(df, ctx.pk)
    parts = []
    for name, new in new_cols.items():
        before, sens = F.col(name), name in ctx.sensitive
        parts.append(df.where(~before.eqNullSafe(new)).select(
            F.lit(ctx.dataset).alias("dataset"), key.alias("record_key"),
            F.lit(name).alias("column_name"), F.lit(rule).alias("rule"),
            (_null_str() if sens else before.cast("string")).alias("before_value"),
            (_null_str() if sens else new.cast("string")).alias("after_value"),
            F.lit(sens).alias("is_sensitive")))
    return df.withColumns(new_cols), _union(parts, df)


# --------------------------------------------------------------------------- #
# CLEAN steps (each returns (df, log))
# --------------------------------------------------------------------------- #
def step_trim(df: DataFrame, ctx: Ctx):
    """Rule `trim`. T-SQL: LTRIM(RTRIM(col))."""
    if not ctx.clean.get("trim_text", True):
        return df, _empty_log(df)
    return _apply(df, ctx, "trim", {c: F.trim(F.col(c)) for c in string_columns(df)})


def step_empty_to_null(df: DataFrame, ctx: Ctx):
    """Rule `empty_to_null`. T-SQL: NULLIF(col, '')."""
    if not ctx.clean.get("empty_to_null", True):
        return df, _empty_log(df)
    return _apply(df, ctx, "empty_to_null",
                  {c: F.when(F.col(c) == "", _null_str()).otherwise(F.col(c)) for c in string_columns(df)})


def step_null_token(df: DataFrame, ctx: Ctx):
    """Rule `null_token`: whole value equal (any case) to a token -> NULL. T-SQL: CASE WHEN UPPER(col) IN ('N/A','NA') THEN NULL ELSE col END."""
    tokens = [str(t).upper() for t in ctx.clean.get("null_tokens") or []]
    exempt = set(ctx.clean.get("null_token_exempt_columns") or [])
    if not tokens:
        return df, _empty_log(df)
    new = {c: F.when(F.upper(F.col(c)).isin(tokens), _null_str()).otherwise(F.col(c))
           for c in string_columns(df) if c not in exempt}
    return _apply(df, ctx, "null_token", new)


def step_value_maps(df: DataFrame, ctx: Ctx):
    """Rules `value_map:<name>`: lower-case lookup; not found -> value unchanged. T-SQL: LEFT JOIN map ON LOWER(col) = key, COALESCE(map.value, col)."""
    logs = []
    for name, spec in (ctx.clean.get("value_maps") or {}).items():
        strings = set(string_columns(df))
        cols = [c for c in spec.get("columns") or [] if c in strings]
        if not cols:
            continue
        mapping = _map_expr(spec["map"])
        new = {c: F.coalesce(F.try_element_at(mapping, F.lower(F.col(c))), F.col(c)) for c in cols}
        df, log = _apply(df, ctx, f"value_map:{name}", new)
        logs.append(log)
    return df, _union(logs, df)


def step_upper_case(df: DataFrame, ctx: Ctx):
    """Rule `upper_case`. T-SQL: UPPER(col)."""
    strings = set(string_columns(df))
    cols = [c for c in ctx.clean.get("upper_case_columns") or [] if c in strings]
    return _apply(df, ctx, "upper_case", {c: F.upper(F.col(c)) for c in cols})


def step_zip(df: DataFrame, ctx: Ctx):
    """Rule `zip`: NNNNN-NNNN or 9 digits -> 5 digits + new column ZIP4_CODE. T-SQL: LEFT(zip,5), RIGHT(zip,4)."""
    strings = set(string_columns(df))
    cols = [c for c in (ctx.clean.get("zip") or {}).get("columns") or [] if c in strings]
    logs = []
    for c in cols:
        matched = F.col(c).rlike(ZIP_RE)
        df = df.withColumn("ZIP4_CODE", F.when(matched, F.regexp_extract(F.col(c), ZIP_RE, 2)))
        df, log = _apply(df, ctx, "zip", {c: F.when(matched, F.regexp_extract(F.col(c), ZIP_RE, 1)).otherwise(F.col(c))})
        logs.append(log)
    return df, _union(logs, df)


# --------------------------------------------------------------------------- #
# DERIVE steps (each returns (df, log); only derive:set_null writes to the log)
# --------------------------------------------------------------------------- #
def _entry_kind(entry: dict) -> str:
    """Which derive kind a silver_rules.yaml entry is."""
    if "pattern" in entry:
        return "pattern"
    if "when_value" in entry:
        return "when_value"
    if "split_on" in entry:
        return "split"
    return "copay"


def derive_pattern(df: DataFrame, entry: dict):
    """Split 'NNN - text' into code + text. T-SQL: SUBSTRING / PATINDEX, NULLIF(x, '')."""
    src, (t_code, t_text), pat = entry["source"], entry["targets"], entry["pattern"]
    out = {}
    for target, idx in ((t_code, 1), (t_text, 2)):
        extracted = F.regexp_extract(F.col(src), pat, idx)
        out[target] = F.when(extracted != "", extracted)
    return df.withColumns(out)


def derive_when_value(df: DataFrame, ctx: Ctx, entry: dict):
    """Value equal to when_value -> flag 'Y' and (set_null) source NULL; otherwise flag 'N'; NULL source -> NULL flag.

    Compared case-insensitively because upper_case may already have changed the text.
    T-SQL: CASE WHEN col IS NULL THEN NULL WHEN UPPER(col) = UPPER(@v) THEN 'Y' ELSE 'N' END.
    """
    src, flag = entry["source"], entry["flag"]
    is_value = F.upper(F.col(src)) == F.lit(str(entry["when_value"]).upper())
    df = df.withColumn(flag, F.when(F.col(src).isNull(), _null_str()).when(is_value, F.lit("Y")).otherwise(F.lit("N")))
    if not entry.get("set_null"):
        return df, _empty_log(df)
    return _apply(df, ctx, "derive:set_null", {src: F.when(is_value, _null_str()).otherwise(F.col(src))})


def derive_copay(df: DataFrame, entry: dict):
    """'$25.00' -> AMT 25.00 / flag N; 'Deductible, then 10%' -> flag Y / PCT 0.10; else all NULL.

    T-SQL: CASE WHEN col LIKE '$%' THEN TRY_CAST(REPLACE(SUBSTRING(col,2,20), ',', '') AS DECIMAL(10,2)) END.
    """
    src = F.col(entry["source"])
    t_amt, t_flag, t_pct = entry["targets"]
    is_amt, is_ded = src.rlike(AMT_RE), src.rlike(DED_RE)
    amt = F.regexp_replace(F.regexp_extract(src, AMT_RE, 1), ",", "").try_cast("decimal(10,2)")
    pct = (F.regexp_extract(src, DED_RE, 1).try_cast("decimal(10,4)") / F.lit(100)).cast("decimal(5,4)")
    return df.withColumns({
        t_amt: F.when(is_amt, amt),
        t_flag: F.when(is_amt, F.lit("N")).when(is_ded, F.lit("Y")),
        t_pct: F.when(is_ded, pct),
    })


def derive_split(df: DataFrame, entry: dict, rules: dict):
    """'EE / Family' -> array ['EE','Family'], each element through the coverage_tier map. T-SQL: STRING_SPLIT + join to a tier map."""
    tier_map = _map_expr(rules["clean"]["value_maps"][entry["each_value_map"]]["map"])
    parts = F.split(F.col(entry["source"]), entry["split_on"])
    mapped = F.transform(parts, lambda x: F.coalesce(F.try_element_at(tier_map, F.lower(F.trim(x))), F.trim(x)))
    return df.withColumn(entry["target"], mapped)


def derive_status(df: DataFrame, as_of: str):
    """STATUS_DERIVED: Pending if EFFECTIVE_DATE > as_of; Termed if TERMINATION_DATE < as_of; else Active.

    TERMINATION_DATE = as_of is still Active (last covered day). T-SQL: CASE WHEN eff > @asof THEN 'Pending' WHEN term < @asof THEN 'Termed' ELSE 'Active' END.
    """
    as_of_col = F.lit(as_of).cast("date")
    eff, term = F.col("EFFECTIVE_DATE").try_cast("date"), F.col("TERMINATION_DATE").try_cast("date")
    return df.withColumn("STATUS_DERIVED", F.when(eff > as_of_col, F.lit("Pending"))
                         .when(term < as_of_col, F.lit("Termed")).otherwise(F.lit("Active")))


def derive_dataset(df: DataFrame, ctx: Ctx, rules: dict, as_of: str):
    """Apply every derive entry of the dataset, then the `all` entries. Missing source columns are skipped quietly."""
    logs = []
    for entry in (rules["derive"].get(ctx.dataset) or []):
        if entry.get("source") not in df.columns:
            continue
        kind = _entry_kind(entry)
        if kind == "pattern":
            df = derive_pattern(df, entry)
        elif kind == "when_value":
            df, log = derive_when_value(df, ctx, entry)
            logs.append(log)
        elif kind == "split":
            df = derive_split(df, entry, rules)
        else:
            df = derive_copay(df, entry)
    for entry in (rules["derive"].get("all") or []):
        if ctx.dataset not in (entry.get("datasets") or []):
            continue
        if entry.get("target") == "STATUS_DERIVED" and {"EFFECTIVE_DATE", "TERMINATION_DATE"} <= set(df.columns):
            df = derive_status(df, as_of)
        elif entry.get("target") == "RETRO_FLAG_DERIVED" and {"PROCESSED_DATE", "EFFECTIVE_DATE"} <= set(df.columns):
            df = df.withColumn("RETRO_FLAG_DERIVED",
                               F.when(F.col("PROCESSED_DATE") > F.col("EFFECTIVE_DATE"), F.lit("Y")).otherwise(F.lit("N")))
    return df, _union(logs, df)


# --------------------------------------------------------------------------- #
# Public entry point
# --------------------------------------------------------------------------- #
def clean_dataset(df: DataFrame, dataset: str, rules: dict, ds_cfg: dict, sensitive: set, as_of: str):
    """CLEAN the business columns, then DERIVE. Returns (cleaned df, clean_log df). Writes nothing."""
    ctx = Ctx(dataset, list(ds_cfg.get("primary_key") or []), set(sensitive), rules["clean"])
    logs = []
    for step in (step_trim, step_empty_to_null, step_null_token, step_value_maps, step_upper_case, step_zip):
        df, log = step(df, ctx)
        logs.append(log)
    df, log = derive_dataset(df, ctx, rules, as_of)
    logs.append(log)
    return df, _union(logs, df)


# --------------------------------------------------------------------------- #
# Count-only report of the derived columns (for the plan output)
# --------------------------------------------------------------------------- #
def _counts(df: DataFrame, conds: dict) -> dict:
    """Several COUNT(CASE WHEN ...) in one pass; returns {name: count}. T-SQL: COUNT(CASE WHEN cond THEN 1 END)."""
    row = df.agg(*[F.count(F.when(cond, 1)).alias(name) for name, cond in conds.items()]).first()
    return {name: row[name] for name in conds}


def _group_line(label: str, c: dict) -> str:
    """One report line: matched / unmatched / null source."""
    return f"  {label:<44} matched={c['matched']} unmatched={c['unmatched']} null source={c['null_source']}"


def _report_entry(df: DataFrame, entry: dict, rules: dict) -> list:
    """Report lines for one derive entry."""
    src, kind = F.col(entry["source"]), _entry_kind(entry)
    if kind == "pattern":
        first = F.col(entry["targets"][0])
        c = _counts(df, {"matched": first.isNotNull(), "unmatched": src.isNotNull() & first.isNull(),
                         "null_source": src.isNull()})
        return [_group_line("+".join(entry["targets"]), c)]
    if kind == "when_value":
        flag = F.col(entry["flag"])
        c = _counts(df, {"Y": flag == "Y", "N": flag == "N", "NULL": flag.isNull()})
        return [f"  {entry['flag']:<22} Y={c['Y']} N={c['N']} NULL={c['NULL']}"]
    if kind == "split":
        lst = F.col(entry["target"])
        n_rows = _counts(df, {"rows": lst.isNotNull()})["rows"]
        values = df.select(F.explode(lst).alias("t"))
        known = {str(v) for v in rules["clean"]["value_maps"][entry["each_value_map"]]["map"].values()}
        distinct = values.distinct().count()
        unknown = values.where(~F.col("t").isin(list(known))).distinct().count()
        return [f"  {entry['target']:<28} rows={n_rows} distinct tier values={distinct} unknown={unknown}"]
    flag = F.col(entry["targets"][1])
    c = _counts(df, {"matched": flag.isNotNull(), "unmatched": src.isNotNull() & flag.isNull(),
                     "null_source": src.isNull()})
    return [_group_line("/".join(entry["targets"]), c)]


def derive_report(df: DataFrame, dataset: str, rules: dict) -> list:
    """Count-only text lines describing the derived columns of the cleaned df (never data values)."""
    lines = []
    for entry in (rules["derive"].get(dataset) or []):
        if entry.get("source") in df.columns:
            lines += _report_entry(df, entry, rules)
    zip_cols = [c for c in (rules["clean"].get("zip") or {}).get("columns") or [] if c in df.columns]
    for c in zip_cols:
        col = F.col(c)
        n = _counts(df, {"bad": col.isNotNull() & ~col.rlike(r"^\d{5}$")})["bad"]
        lines.append(f"  {c:<44} zip_format={n}")
    if "STATUS_DERIVED" in df.columns:
        sd = F.col("STATUS_DERIVED")
        conds = {"Active": sd == "Active", "Pending": sd == "Pending", "Termed": sd == "Termed"}
        src_col = STATUS_COLUMN.get(dataset)
        if src_col in df.columns:
            conds["differs"] = ~sd.eqNullSafe(F.col(src_col))
        c = _counts(df, conds)
        text = f"  STATUS_DERIVED         Active={c['Active']} Pending={c['Pending']} Termed={c['Termed']}"
        if "differs" in c:
            text += f"   differs from {src_col}: {c['differs']}"
        lines.append(text)
    if "RETRO_FLAG_DERIVED" in df.columns:
        rf = F.col("RETRO_FLAG_DERIVED")
        c = _counts(df, {"Y": rf == "Y", "N": rf == "N"})
        lines.append(f"  RETRO_FLAG_DERIVED     Y={c['Y']} N={c['N']}")
    return lines
