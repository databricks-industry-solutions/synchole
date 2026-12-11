from __future__ import annotations

import sys
import types
import unittest

delta_tables = types.ModuleType("delta.tables")
delta_tables.DeltaTable = object
sys.modules.setdefault("delta.tables", delta_tables)

from synchole.sql_dialect import (
    connection_dialect,
    detect_sql_dialect,
    sql_bigint_cast,
    sql_exists_subquery,
    sql_timestamp_literal,
    watermark_window_predicate,
)


class SqlDialectTest(unittest.TestCase):
    def test_detect_from_jdbc_url(self) -> None:
        self.assertEqual(
            detect_sql_dialect("jdbc:postgresql://host:5432/db"), "postgres"
        )
        self.assertEqual(
            detect_sql_dialect("jdbc:sqlserver://host:1433;databaseName=db"),
            "sqlserver",
        )
        self.assertEqual(
            detect_sql_dialect("jdbc:oracle:thin:@//host:1521/orcl"), "oracle"
        )
        self.assertEqual(detect_sql_dialect(""), "unknown")
        # Driver names don't change URL detection: this host is PostgreSQL.
        self.assertEqual(detect_sql_dialect("jdbc:postgresql://mssql-migration.corp:5432/db"), "postgres")

    def test_jdbc_connection_dialect_comes_from_the_driver(self) -> None:
        def connection(*dependencies: str) -> types.SimpleNamespace:
            return types.SimpleNamespace(
                connection_type=types.SimpleNamespace(value="JDBC"),
                url="jdbc://host:5432/",  # what the API returns: no subprotocol
                environment_settings=types.SimpleNamespace(java_dependencies=list(dependencies)),
            )

        self.assertEqual(connection_dialect("c", connection("org.postgresql:postgresql:42.7.7")), "postgres")
        self.assertEqual(
            connection_dialect("c", connection("com.microsoft.sqlserver:mssql-jdbc:12.8.1.jre11")), "sqlserver"
        )
        self.assertEqual(
            connection_dialect("c", connection("/Volumes/main/libs/drivers/mssql-jdbc-12.8.1.jre11.jar")), "sqlserver"
        )
        self.assertEqual(connection_dialect("c", connection("/Volumes/main/libs/drivers/ojdbc11.jar")), "oracle")
        # Only the JAR name counts, not the volume path.
        self.assertEqual(
            connection_dialect("c", connection("/Volumes/main/mssql_drivers/libs/postgresql-42.7.7.jar")), "postgres"
        )

    def test_federation_connection_dialect_comes_from_its_type(self) -> None:
        for type_name, dialect in (("SQLSERVER", "sqlserver"), ("POSTGRESQL", "postgres"), ("ORACLE", "oracle")):
            connection = types.SimpleNamespace(connection_type=types.SimpleNamespace(value=type_name))
            self.assertEqual(connection_dialect("omop", connection), dialect)

    def test_other_connection_types_are_rejected(self) -> None:
        connection = types.SimpleNamespace(connection_type=types.SimpleNamespace(value="MYSQL"))
        with self.assertRaisesRegex(ValueError, "'shop' has type MYSQL. SyncHole reads JDBC connections"):
            connection_dialect("shop", connection)

    def test_jdbc_connection_with_unknown_driver_is_rejected(self) -> None:
        connection = types.SimpleNamespace(
            connection_type="JDBC", environment_settings=types.SimpleNamespace(java_dependencies=["/Volumes/x/driver.jar"])
        )
        with self.assertRaisesRegex(ValueError, r"dialect of JDBC connection 'conn' from its driver \(/Volumes/x/driver.jar\)"):
            connection_dialect("conn", connection)

    def test_timestamp_literal_per_engine(self) -> None:
        value = "2024-01-02 03:04:05"
        self.assertEqual(
            sql_timestamp_literal(value, "postgres"),
            "CAST('2024-01-02 03:04:05' AS TIMESTAMP)",
        )
        self.assertEqual(
            sql_timestamp_literal(value, "sqlserver"),
            "CAST('2024-01-02 03:04:05' AS DATETIME2)",
        )
        self.assertEqual(
            sql_timestamp_literal(value, "oracle"),
            "TO_TIMESTAMP('2024-01-02 03:04:05', 'YYYY-MM-DD HH24:MI:SS')",
        )

    def test_exists_subquery_per_engine(self) -> None:
        where = "updated_at > CAST('x' AS TIMESTAMP)"
        self.assertIn(
            "LIMIT 1",
            sql_exists_subquery("dbo.t", where, "postgres"),
        )
        self.assertIn(
            "SELECT TOP 1",
            sql_exists_subquery("dbo.t", where, "sqlserver"),
        )
        self.assertIn(
            "ROWNUM = 1",
            sql_exists_subquery("dbo.t", where, "oracle"),
        )
        self.assertNotIn(" AS change_check", sql_exists_subquery("dbo.t", where, "oracle"))

    def test_watermark_window_and_bigint(self) -> None:
        pred = watermark_window_predicate(
            "updated_at", "2024-01-01 00:00:00", "2024-01-02 00:00:00", "oracle"
        )
        self.assertIn("TO_TIMESTAMP", pred)
        self.assertEqual(
            sql_bigint_cast("chg.CHANGE_SEQ", "oracle"),
            "CAST(chg.CHANGE_SEQ AS NUMBER(19))",
        )
        self.assertEqual(
            sql_bigint_cast("chg.CHANGE_SEQ", "sqlserver"),
            "CAST(chg.CHANGE_SEQ AS BIGINT)",
        )


if __name__ == "__main__":
    unittest.main()
