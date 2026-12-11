from __future__ import annotations

import sys
import types
import unittest

delta_tables = types.ModuleType("delta.tables")
delta_tables.DeltaTable = object
sys.modules.setdefault("delta.tables", delta_tables)

from synchole.sql_dialect import (
    connection_jdbc_url,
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

    def test_jdbc_connection_url(self) -> None:
        url = "jdbc:sqlserver://host:1433;databaseName=db"
        connection = types.SimpleNamespace(connection_type=types.SimpleNamespace(value="JDBC"), url=url)
        self.assertEqual(connection_jdbc_url("conn", connection), url)
        from_options = types.SimpleNamespace(connection_type="JDBC", url=None, options={"url": url})
        self.assertEqual(connection_jdbc_url("conn", from_options), url)

    def test_federation_connection_is_rejected(self) -> None:
        connection = types.SimpleNamespace(
            connection_type=types.SimpleNamespace(value="SQLSERVER"), url=None, options={"host": "host"}
        )
        with self.assertRaisesRegex(ValueError, "'omop' has type SQLSERVER.*TYPE JDBC"):
            connection_jdbc_url("omop", connection)

    def test_jdbc_connection_without_url_is_rejected(self) -> None:
        connection = types.SimpleNamespace(connection_type="JDBC", url=None, options={})
        with self.assertRaisesRegex(ValueError, "Cannot read the URL of JDBC connection 'conn'"):
            connection_jdbc_url("conn", connection)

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
