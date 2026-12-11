from __future__ import annotations

from typing import Literal

from synchole.common import quote_sql_string

SqlDialect = Literal["postgres", "sqlserver", "oracle", "unknown"]


# Lakehouse Federation connection types SyncHole reads with remote_query.
FEDERATION_DIALECTS: dict[str, SqlDialect] = {"SQLSERVER": "sqlserver", "POSTGRESQL": "postgres", "ORACLE": "oracle"}


def connection_type_name(connection: object) -> str:
    connection_type = getattr(connection, "connection_type", None)
    return str(getattr(connection_type, "value", connection_type) or "").upper()


def connection_dialect(connection_name: str, connection: object) -> SqlDialect:
    """SQL dialect of a Unity Catalog connection SyncHole can read.

    Lakehouse Federation connections (SQLSERVER, POSTGRESQL, ORACLE) are read with remote_query and named by their
    type. JDBC connections are read with spark.read.format("jdbc") and the databricks.connection option; the API
    doesn't return their URL (only jdbc://host:port/), so the dialect comes from the driver, in java_dependencies.
    """
    type_name = connection_type_name(connection)
    if type_name in FEDERATION_DIALECTS:
        return FEDERATION_DIALECTS[type_name]
    if type_name != "JDBC":
        raise ValueError(
            f"Unity Catalog connection '{connection_name}' has type {type_name or 'unknown'}. SyncHole reads JDBC "
            "connections and Lakehouse Federation connections of type SQLSERVER, POSTGRESQL or ORACLE."
        )
    settings = getattr(connection, "environment_settings", None)
    dependencies = list(getattr(settings, "java_dependencies", None) or [])
    dialect = driver_dialect(dependencies)
    if dialect == "unknown":
        raise ValueError(
            f"Cannot tell the SQL dialect of JDBC connection '{connection_name}' from its driver "
            f"({', '.join(dependencies) or 'no java_dependencies'}). SyncHole supports SQL Server, PostgreSQL and "
            "Oracle: use the driver's Maven coordinate, or keep mssql, postgresql or ojdbc in the JAR file name"
        )
    return dialect


def detect_sql_dialect(jdbc_url: str, extra: str = "") -> SqlDialect:
    blob = f"{jdbc_url} {extra}".lower()
    if any(token in blob for token in ("sqlserver", "jtds", "microsoft.sqlserver")):
        return "sqlserver"
    if "oracle" in blob:
        return "oracle"
    if "postgres" in blob:
        return "postgres"
    return "unknown"


def driver_dialect(java_dependencies: list[str]) -> SqlDialect:
    """SQL dialect of a JDBC driver, from its Maven coordinate or JAR file name."""
    for dependency in java_dependencies:
        name = dependency.lower().rsplit("/", 1)[-1]  # the JAR name, not the volume path
        if "mssql" in name or "sqlserver" in name or "jtds" in name:
            return "sqlserver"
        if "ojdbc" in name or "oracle" in name:
            return "oracle"
        if "postgresql" in name:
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
