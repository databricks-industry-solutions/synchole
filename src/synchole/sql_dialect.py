from __future__ import annotations

from typing import Literal

from synchole.common import quote_sql_string

SqlDialect = Literal["postgres", "sqlserver", "oracle", "unknown"]


def connection_jdbc_url(connection_name: str, connection: object) -> str:
    """URL of a Unity Catalog connection that Spark reads with the databricks.connection option.

    Spark accepts only JDBC connections there: Lakehouse Federation connections (SQLSERVER, POSTGRESQL,
    ORACLE, ...) fail with CONNECTION_TYPE_NOT_SUPPORTED_FOR_OPTIONS_INJECTION.
    """
    connection_type = getattr(connection, "connection_type", None)
    type_name = str(getattr(connection_type, "value", connection_type) or "").upper()
    if type_name != "JDBC":
        raise ValueError(
            f"Unity Catalog connection '{connection_name}' has type {type_name or 'unknown'}. SyncHole reads "
            "with spark.read.format('jdbc') and the databricks.connection option, which accepts only JDBC "
            "connections (CREATE CONNECTION ... TYPE JDBC). Create a JDBC connection, or set jdbc_url instead."
        )
    options = getattr(connection, "options", None) or {}
    url = getattr(connection, "url", None) or options.get("url")
    if not url:
        raise ValueError(
            f"Cannot read the URL of JDBC connection '{connection_name}', which SyncHole needs to pick the SQL dialect"
        )
    return str(url)


def detect_sql_dialect(jdbc_url: str, extra: str = "") -> SqlDialect:
    blob = f"{jdbc_url} {extra}".lower()
    if any(token in blob for token in ("sqlserver", "jtds", "microsoft.sqlserver")):
        return "sqlserver"
    if "oracle" in blob:
        return "oracle"
    if "postgres" in blob:
        return "postgres"
    return "unknown"


def sql_timestamp_literal(value: str, dialect: SqlDialect) -> str:
    quoted = quote_sql_string(value)
    if dialect == "sqlserver":
        return f"CAST('{quoted}' AS DATETIME2)"
    if dialect == "oracle":
        return f"TO_TIMESTAMP('{quoted}', 'YYYY-MM-DD HH24:MI:SS')"
    return f"CAST('{quoted}' AS TIMESTAMP)"


def sql_bigint_cast(expr: str, dialect: SqlDialect) -> str:
    if dialect == "oracle":
        return f"CAST({expr} AS NUMBER(19))"
    return f"CAST({expr} AS BIGINT)"


def watermark_window_predicate(
    column: str,
    last_watermark: str,
    cutoff: str | None,
    dialect: SqlDialect,
) -> str:
    predicates = [f"{column} > {sql_timestamp_literal(last_watermark, dialect)}"]
    if cutoff:
        predicates.append(f"{column} <= {sql_timestamp_literal(cutoff, dialect)}")
    return " AND ".join(predicates)


def sql_exists_subquery(table: str, where_predicate: str, dialect: SqlDialect) -> str:
    """Single-row JDBC subquery: 1 if any matching row exists."""
    if dialect == "sqlserver":
        inner = (
            f"SELECT TOP 1 1 AS has_rows FROM {table} WHERE {where_predicate}"
        )
    elif dialect == "oracle":
        inner = (
            f"SELECT 1 AS has_rows FROM {table} "
            f"WHERE {where_predicate} AND ROWNUM = 1"
        )
    else:
        inner = (
            f"SELECT 1 AS has_rows FROM {table} WHERE {where_predicate} LIMIT 1"
        )
    return f"({inner}) change_check"
