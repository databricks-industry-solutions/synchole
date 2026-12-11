from __future__ import annotations

from typing import Literal

from synchole.common import quote_sql_string

SqlDialect = Literal["postgres", "sqlserver", "oracle", "unknown"]


def connection_dialect(connection_name: str, connection: object) -> SqlDialect:
    """SQL dialect of a Unity Catalog connection that Spark reads with the databricks.connection option.

    Spark accepts only JDBC connections there: Lakehouse Federation connections (SQLSERVER, POSTGRESQL,
    ORACLE, ...) fail with CONNECTION_TYPE_NOT_SUPPORTED_FOR_OPTIONS_INJECTION. The API doesn't return the URL of a
    JDBC connection (only jdbc://host:port/), so the dialect comes from its driver, in java_dependencies.
    """
    connection_type = getattr(connection, "connection_type", None)
    type_name = str(getattr(connection_type, "value", connection_type) or "").upper()
    if type_name != "JDBC":
        raise ValueError(
            f"Unity Catalog connection '{connection_name}' has type {type_name or 'unknown'}. SyncHole reads "
            "with spark.read.format('jdbc') and the databricks.connection option, which accepts only JDBC "
            "connections (CREATE CONNECTION ... TYPE JDBC). Create a JDBC connection, or set jdbc_url instead."
        )
    settings = getattr(connection, "environment_settings", None)
    dependencies = list(getattr(settings, "java_dependencies", None) or [])
    dialect = detect_sql_dialect(" ".join(dependencies))
    if dialect == "unknown":
        raise ValueError(
            f"Cannot tell the SQL dialect of JDBC connection '{connection_name}' from its driver "
            f"({', '.join(dependencies) or 'no java_dependencies'}). SyncHole supports SQL Server, PostgreSQL and "
            "Oracle: use the driver's Maven coordinate, or keep mssql, postgresql or ojdbc in the JAR file name"
        )
    return dialect


def detect_sql_dialect(jdbc_url: str, extra: str = "") -> SqlDialect:
    blob = f"{jdbc_url} {extra}".lower()
    if any(token in blob for token in ("sqlserver", "jtds", "mssql")):
        return "sqlserver"
    if "oracle" in blob or "ojdbc" in blob:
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
