from __future__ import annotations

import sys
import types
import unittest
from dataclasses import replace
from unittest.mock import MagicMock, patch

delta_tables = types.ModuleType("delta.tables")
delta_tables.DeltaTable = object
sys.modules.setdefault("delta.tables", delta_tables)

from synchole.models import IngestionConfig, JdbcRuntimeSettings
from synchole.workers import TimestampWatermarkIngestionWorker

RUNTIME = JdbcRuntimeSettings(
    configuration_fqn="main.synchole.jdbc_ingestion_config",
    watermark_fqn="main.synchole.jdbc_ingestion_watermark",
)
CONFIG = IngestionConfig(
    ingestion_group="sales",
    source_table_name="dbo.orders",
    staging_table_fqn="main.synchole.staging_orders",
    target_table_fqn="main.synchole.orders",
    ingestion_type="incremental",
    key_columns="order_id",
    watermark_column="updated_at",
    partition_column="",
    predicate_column="",
    connection_name="omop_jdbc",
    fetch_size=5000,
)


class FakeReader:
    def __init__(self) -> None:
        self.values: dict[str, str] = {}

    def format(self, _source: str) -> FakeReader:
        return self

    def option(self, key: str, value) -> FakeReader:
        self.values[key] = value
        return self

    def options(self, **values) -> FakeReader:
        self.values.update(values)
        return self


def connection(connection_type: str, driver: str | None = None) -> types.SimpleNamespace:
    settings = types.SimpleNamespace(java_dependencies=[driver] if driver else [])
    return types.SimpleNamespace(connection_type=connection_type, environment_settings=settings)


class WorkerReaderTest(unittest.TestCase):
    def read_options(self, config: IngestionConfig, uc_connection: types.SimpleNamespace) -> dict[str, str]:
        reader = FakeReader()
        spark = MagicMock()
        spark.read = reader
        worker = TimestampWatermarkIngestionWorker(spark, RUNTIME, config)
        with patch("synchole.workers.base.WorkspaceClient") as client:
            client.return_value.connections.get.return_value = uc_connection
            worker.build_jdbc_reader("dbo.orders")
        return reader.values

    def test_jdbc_connection_passes_only_allow_listed_options(self) -> None:
        options = self.read_options(
            replace(CONFIG, jdbc_user="ignored", jdbc_secret_scope="scope", jdbc_secret_key="key"),
            connection("JDBC", "com.microsoft.sqlserver:mssql-jdbc:12.8.1.jre11"),
        )
        self.assertEqual(
            options, {"dbtable": "dbo.orders", "databricks.connection": "omop_jdbc", "fetchsize": "5000"}
        )

    def test_dialect_comes_from_the_connection_driver(self) -> None:
        worker = TimestampWatermarkIngestionWorker(MagicMock(), RUNTIME, CONFIG)
        with patch("synchole.workers.base.WorkspaceClient") as client:
            client.return_value.connections.get.return_value = connection(
                "JDBC", "/Volumes/main/libs/drivers/ojdbc11.jar"
            )
            self.assertEqual(worker.sql_dialect, "oracle")

    def test_federation_connection_fails_before_the_read(self) -> None:
        with self.assertRaisesRegex(ValueError, "has type SQLSERVER"):
            self.read_options(CONFIG, connection("SQLSERVER"))

    def test_connection_database_is_passed_for_sql_server(self) -> None:
        options = self.read_options(
            replace(CONFIG, connection_database="omop_cdm"),
            connection("JDBC", "com.microsoft.sqlserver:mssql-jdbc:12.8.1.jre11"),
        )
        self.assertEqual(options["database"], "omop_cdm")

    def test_connection_database_is_rejected_for_other_sources(self) -> None:
        with self.assertRaisesRegex(ValueError, "works only with SQL Server"):
            self.read_options(
                replace(CONFIG, connection_database="other"),
                connection("JDBC", "org.postgresql:postgresql:42.7.7"),
            )


if __name__ == "__main__":
    unittest.main()
