"""Shared helpers for the Silver tests: toy DataFrames built from SQL VALUES (toy values only, never real data)."""
from datetime import date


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
