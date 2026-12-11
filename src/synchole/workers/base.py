from __future__ import annotations

import logging
from abc import ABC, abstractmethod
from datetime import datetime, timedelta
from functools import cached_property
from typing import Any

from databricks.sdk import WorkspaceClient
from delta.tables import DeltaTable
from pyspark.sql import functions as F

from synchole.common import quote_sql_string
from synchole.models import IngestionConfig, JdbcRuntimeSettings, ReadResult
from synchole.remote_query import RemoteQueryReader
from synchole.sql_dialect import (
    FEDERATION_DIALECTS,
    SqlDialect,
    connection_dialect,
    connection_type_name,
    detect_sql_dialect,
    watermark_window_predicate,
)

logger = logging.getLogger(__name__)


class JdbcIngestionWorker(ABC):
    def __init__(self, spark: Any, runtime: JdbcRuntimeSettings, config: IngestionConfig):
        self.spark = spark
        self.runtime = runtime
        self.config = config
        self.staging_table_fqn = config.staging_table_fqn
        self.write_table_fqn = (
            config.target_table_fqn
            if config.ingestion_type == "full" and not config.auto_cdc_from_snapshot
            else self.staging_table_fqn
        )

    @cached_property
    def effective_full_refresh(self) -> bool:
        """True when the table should be fully refreshed.

        This is triggered either by the global runtime flag (full_refresh widget)
        or by a per-table FULL_REFRESH status in the watermark table (set from
        the control-plane UI).
        """
        if self.runtime.full_refresh:
            return True
        status = self._get_watermark_status()
        return status == "FULL_REFRESH"

    def _get_watermark_status(self) -> str | None:
        """Read the current status from the watermark table for this table."""
        row = self.spark.sql(
            f"""
            SELECT status
            FROM {self.runtime.state_table}
            WHERE ingestion_group = '{quote_sql_string(self.config.ingestion_group)}'
              AND source_table_name = '{quote_sql_string(self.config.source_table_name)}'
            ORDER BY last_run_timestamp DESC
            LIMIT 1
            """
        ).first()
        return str(row["status"]) if row and row["status"] is not None else None

    @cached_property
    def uc_connection(self):
        """The Unity Catalog connection of a row without jdbc_url."""
        return WorkspaceClient().connections.get(name=self.config.connection_name)

    @cached_property
    def sql_dialect(self) -> SqlDialect:
        if self.config.jdbc_url:
            return detect_sql_dialect(self.config.jdbc_url)
        return connection_dialect(self.config.connection_name, self.uc_connection)

    @property
    def reads_with_remote_query(self) -> bool:
        """Lakehouse Federation connections can't be read with databricks.connection, only with remote_query."""
        return not self.config.jdbc_url and connection_type_name(self.uc_connection) in FEDERATION_DIALECTS

    def process(self) -> dict[str, Any]:
        _ctx = {
            "ingestion_group": self.config.ingestion_group,
            "source_table": self.config.source_table_name,
        }
        logger.info(
            "[START] %s / %s  type=%s  target=%s",
            self.config.ingestion_group,
            self.config.source_table_name,
            self.config.ingestion_type,
            self.staging_table_fqn,
            extra=_ctx,
        )
        read_result = self.read_source()
        if read_result.skip:
            logger.info(
                "[SKIP]  %s — no new data in watermark window",
                self.config.source_table_name,
                extra=_ctx,
            )
            self.update_watermark_state(None, "SKIPPED", None)
            return self._result("SKIPPED")

        _, max_staging_watermark = self.write_to_staging(read_result.df)
        watermark_to_store = self.resolve_watermark_to_store(read_result, max_staging_watermark)
        self.update_watermark_state(watermark_to_store, "SUCCESS", None)
        logger.info(
            "[DONE]  %s — status=SUCCESS  new_watermark=%s",
            self.config.source_table_name,
            watermark_to_store,
            extra=_ctx,
        )
        return self._result("SUCCESS", watermark_to_store)

    def _result(
        self,
        status: str,
        watermark: str | None = None,
        error: str | None = None,
    ) -> dict[str, Any]:
        payload = {
            "group": self.config.ingestion_group,
            "table": self.config.source_table_name,
            "target": self.write_table_fqn,
            "ingestion_type": self.config.ingestion_type,
            "status": status,
        }
        if watermark is not None:
            payload["watermark"] = watermark
        if error is not None:
            payload["error"] = error
        return payload

    @abstractmethod
    def read_source(self) -> ReadResult:
        raise NotImplementedError

    def resolve_watermark_to_store(
        self,
        read_result: ReadResult,
        max_staging_watermark: Any,
    ) -> str | None:
        if read_result.persisted_watermark is not None:
            return read_result.persisted_watermark
        if max_staging_watermark is None:
            return None
        return str(max_staging_watermark)[:19]

    def build_jdbc_reader(
        self,
        dbtable: str,
        partition_column: str | None = None,
        lower_bound: int | None = None,
        upper_bound: int | None = None,
        prepare_query: str | None = None,
    ):
        if self.config.jdbc_url:
            reader = (
                self.spark.read.format("jdbc")
                .option("url", self.config.jdbc_url)
                .options(**self.config.jdbc_properties)
            )
        elif not self.config.connection_name:
            raise ValueError("Either jdbc_url or connection_name is required in the configuration row")
        elif self.reads_with_remote_query:
            # remote_query needs the database: a federation connection to SQL Server or PostgreSQL has none.
            if not self.config.connection_database:
                raise ValueError(
                    f"Connection '{self.config.connection_name}' is a Lakehouse Federation connection, read with "
                    "remote_query, which needs the database: set connection_database (Oracle: the service name)"
                )
            database_option = "service_name" if self.sql_dialect == "oracle" else "database"
            reader = (
                RemoteQueryReader(self.spark, self.config.connection_name)
                .option(database_option, self.config.connection_database)
                .option("fetchsize", self.config.fetch_size)
            )
        else:
            # Looking up the dialect also rejects connections SyncHole can't read, before the read fails.
            dialect = self.sql_dialect
            # The connection holds the credentials: Spark rejects user or password next to it.
            reader = (
                self.spark.read.format("jdbc")
                .option("databricks.connection", self.config.connection_name)
                .option("fetchsize", str(self.config.fetch_size))
            )
            if self.config.connection_database:
                # Only the SQL Server driver takes the database as a connection property; other sources read the
                # database in the connection URL. The connection must allow-list the option.
                if dialect != "sqlserver":
                    raise ValueError(
                        f"connection_database works only with SQL Server; put the {dialect} database in the URL "
                        f"of connection '{self.config.connection_name}' instead (one connection per database)"
                    )
                reader = reader.option("database", self.config.connection_database)
        reader = reader.option("dbtable", dbtable)
        if prepare_query:
            # Prefixed to every query Spark sends on the same connection (schema probe and data read).
            reader = reader.option("prepareQuery", prepare_query)

        if (
            partition_column
            and lower_bound is not None
            and upper_bound is not None
            and lower_bound != upper_bound
        ):
            reader = (
                reader.option("partitionColumn", partition_column)
                .option("lowerBound", lower_bound)
                .option("upperBound", upper_bound)
                .option("numPartitions", self.config.num_partitions)
            )
        return reader

    def build_jdbc_reader_with_predicates(self, dbtable: str, predicates: list[str]):
        if not self.config.jdbc_url:
            raise ValueError("Predicate-based parallel reads require config.jdbc_url")
        return self.spark.read.jdbc(
            url=self.config.jdbc_url,
            table=dbtable,
            predicates=predicates,
            properties=self.config.jdbc_properties,
        )

    def get_last_watermark(self) -> str:
        row = self.spark.sql(
            f"""
            SELECT last_watermark
            FROM {self.runtime.state_table}
            WHERE ingestion_group = '{quote_sql_string(self.config.ingestion_group)}'
              AND source_table_name = '{quote_sql_string(self.config.source_table_name)}'
              AND staging_table_fqn = '{quote_sql_string(self.config.staging_table_fqn)}'
              AND ingestion_type = '{quote_sql_string(self.config.ingestion_type)}'
              AND last_watermark IS NOT NULL
            ORDER BY last_run_timestamp DESC
            LIMIT 1
            """
        ).first()
        watermark = str(row["last_watermark"]) if row and row["last_watermark"] is not None else "1900-01-01 00:00:00"
        logger.debug(
            "[WATERMARK] %s — last_watermark=%s",
            self.config.source_table_name,
            watermark,
            extra={
                "ingestion_group": self.config.ingestion_group,
                "source_table": self.config.source_table_name,
            },
        )
        return watermark

    def get_partition_bounds(
        self,
        last_watermark: str | None = None,
        cutoff: str | None = None,
    ) -> tuple[int | None, int | None]:
        if not self.config.partition_column:
            return None, None

        if self.config.ingestion_type == "incremental" and last_watermark:
            where_clause = "WHERE " + watermark_window_predicate(
                self.config.watermark_column,
                last_watermark,
                cutoff,
                self.sql_dialect,
            )
        else:
            where_clause = ""

        bounds_query = (
            f"(SELECT MIN({self.config.partition_column}) AS min_val, "
            f"MAX({self.config.partition_column}) AS max_val "
            f"FROM {self.config.source_table_name} {where_clause}) bounds"
        )
        row = self.build_jdbc_reader(bounds_query).load().first()
        if row is None or row["min_val"] is None or row["max_val"] is None:
            return None, None
        return int(row["min_val"]), int(row["max_val"])

    def build_predicate_boundaries(
        self,
        last_watermark: str | None = None,
        cutoff: str | None = None,
    ) -> list[str]:
        if not self.config.predicate_column:
            return []

        if self.config.ingestion_type == "incremental" and last_watermark:
            where_clause = "WHERE " + watermark_window_predicate(
                self.config.watermark_column,
                last_watermark,
                cutoff,
                self.sql_dialect,
            )
        else:
            where_clause = ""

        bounds_query = (
            f"(SELECT MIN({self.config.predicate_column}) AS boundary_val FROM ("
            f"SELECT {self.config.predicate_column}, "
            f"NTILE({self.config.num_partitions}) OVER (ORDER BY {self.config.predicate_column}) AS bucket "
            f"FROM {self.config.source_table_name} {where_clause}"
            f") sub WHERE bucket > 1 GROUP BY bucket) bounds"
        )
        return sorted(
            row["boundary_val"]
            for row in self.build_jdbc_reader(bounds_query).load().collect()
            if row["boundary_val"] is not None
        )

    @staticmethod
    def build_string_predicates(
        predicate_column: str,
        boundaries: list[str],
    ) -> list[str]:
        if not boundaries:
            return ["1=1"]

        predicates = [
            f"({predicate_column} < '{quote_sql_string(boundaries[0])}' OR {predicate_column} IS NULL)"
        ]
        for idx in range(len(boundaries) - 1):
            lower = quote_sql_string(boundaries[idx])
            upper = quote_sql_string(boundaries[idx + 1])
            predicates.append(
                f"{predicate_column} >= '{lower}' AND {predicate_column} < '{upper}'"
            )
        predicates.append(
            f"{predicate_column} >= '{quote_sql_string(boundaries[-1])}'"
        )
        return predicates

    def read_source_jdbc_standard(self, last_watermark: str | None = None):
        if self.config.ingestion_type == "incremental":
            cutoff = (
                datetime.now()
                - timedelta(minutes=self.config.watermark_threshold_minutes)
            ).strftime("%Y-%m-%d %H:%M:%S")
            source_query = (
                f"(SELECT * FROM {self.config.source_table_name} "
                f"WHERE {watermark_window_predicate(self.config.watermark_column, last_watermark or '1900-01-01 00:00:00', cutoff, self.sql_dialect)}"
                f") source_data"
            )
        else:
            cutoff = None
            source_query = f"(SELECT * FROM {self.config.source_table_name}) source_data"

        if self.config.predicate_column:
            boundaries = self.build_predicate_boundaries(last_watermark, cutoff)
            predicates = self.build_string_predicates(
                self.config.predicate_column,
                boundaries,
            )
            return self.build_jdbc_reader_with_predicates(source_query, predicates)

        if self.config.partition_column:
            lower_bound, upper_bound = self.get_partition_bounds(last_watermark, cutoff)
            return self.build_jdbc_reader(
                source_query,
                self.config.partition_column,
                lower_bound,
                upper_bound,
            ).load()

        return self.build_jdbc_reader(source_query).load()

    def write_to_staging(self, df):
        _ctx = {
            "ingestion_group": self.config.ingestion_group,
            "source_table": self.config.source_table_name,
        }
        is_full = self.config.ingestion_type == "full" or self.effective_full_refresh
        write_mode = "overwrite" if is_full else "append"
        logger.info(
            "[WRITE]  %s → %s  mode=%s",
            self.config.source_table_name,
            self.write_table_fqn,
            write_mode,
            extra=_ctx,
        )
        df_with_metadata = df.withColumn("_ingested_at", F.current_timestamp())
        if not (self.config.ingestion_type == "full" and not self.effective_full_refresh):
            df_with_metadata = (
                df_with_metadata.withColumn("_source_table", F.lit(self.config.source_table_name))
                .withColumn("_ingestion_group", F.lit(self.config.ingestion_group))
                .withColumn("_ingestion_type", F.lit(self.config.ingestion_type))
            )
        writer = df_with_metadata.write.format("delta")
        if is_full:
            writer = writer.mode("overwrite").option("overwriteSchema", "true").option("clusterByAuto", "true")
        else:
            writer = writer.mode("append").option("mergeSchema", "true")
        writer.saveAsTable(self.write_table_fqn)

        max_watermark = None
        # Full loads read the whole table, so a configured watermark column is not used.
        if self.config.ingestion_type == "incremental" and self.config.watermark_column:
            max_watermark = (
                self.spark.table(self.write_table_fqn)
                .select(F.max(F.col(self.config.watermark_column)).alias("max_wm"))
                .first()["max_wm"]
            )
        logger.info(
            "[WRITE]  %s — staging write complete  max_watermark=%s",
            self.write_table_fqn,
            max_watermark,
            extra=_ctx,
        )
        return self.write_table_fqn, max_watermark

    def update_watermark_state(
        self,
        max_watermark: Any,
        status: str,
        error_message: str | None = None,
    ) -> None:
        _ctx = {
            "ingestion_group": self.config.ingestion_group,
            "source_table": self.config.source_table_name,
        }
        logger.debug(
            "[STATE]  %s — storing watermark=%s  status=%s%s",
            self.config.source_table_name,
            max_watermark,
            status,
            f"  error={error_message[:120]}" if error_message else "",
            extra=_ctx,
        )
        now = datetime.now()
        state_df = self.spark.createDataFrame(
            [
                (
                    self.config.ingestion_group,
                    self.config.source_table_name,
                    self.config.staging_table_fqn,
                    self.config.ingestion_type,
                    str(max_watermark)[:19] if max_watermark is not None else None,
                    now,
                    status,
                    error_message,
                )
            ],
            schema=(
                "ingestion_group STRING, source_table_name STRING, "
                "staging_table_fqn STRING, ingestion_type STRING, "
                "last_watermark STRING, last_run_timestamp TIMESTAMP, "
                "status STRING, last_error STRING"
            ),
        )
        delta_state = DeltaTable.forName(self.spark, self.runtime.state_table)
        (
            delta_state.alias("target")
            .merge(
                state_df.alias("source"),
                " AND ".join(
                    [
                        "target.ingestion_group = source.ingestion_group",
                        "target.source_table_name = source.source_table_name",
                        "target.staging_table_fqn = source.staging_table_fqn",
                        "target.ingestion_type = source.ingestion_type",
                    ]
                ),
            )
            .whenMatchedUpdate(
                set={
                    "last_watermark": "COALESCE(source.last_watermark, target.last_watermark)",
                    "last_run_timestamp": "source.last_run_timestamp",
                    "status": "source.status",
                    "last_error": "source.last_error",
                }
            )
            .whenNotMatchedInsertAll()
            .execute()
        )
