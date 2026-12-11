from __future__ import annotations

from typing import Any

# remote_query options for SQL Server, PostgreSQL (database) and Oracle (service_name) connections.
REMOTE_QUERY_OPTIONS = frozenset(
    {
        "database",
        "service_name",
        "dbtable",
        "query",
        "fetchsize",
        "partitionColumn",
        "lowerBound",
        "upperBound",
        "numPartitions",
    }
)


class RemoteQueryReader:
    """Reads a Lakehouse Federation connection with remote_query, behind the reader calls the workers make.

    Spark rejects federation connections (TYPE SQLSERVER, POSTGRESQL, ORACLE) in the databricks.connection option,
    but remote_query reads them with the same options, a dbtable subquery and partitioned reads included.
    """

    def __init__(self, spark: Any, connection_name: str):
        self.spark = spark
        self.connection_name = connection_name
        self.values: dict[str, str] = {}

    def option(self, key: str, value: Any) -> RemoteQueryReader:
        if key not in REMOTE_QUERY_OPTIONS:
            raise ValueError(
                f"Connection '{self.connection_name}' is a Lakehouse Federation connection, read with remote_query, "
                f"which doesn't accept the '{key}' option. Use jdbc_url or a TYPE JDBC connection for this table."
            )
        self.values[key] = str(value)
        return self

    def options(self, **values: Any) -> RemoteQueryReader:
        for key, value in values.items():
            self.option(key, value)
        return self

    def load(self):
        # Option names are fixed above, so only the values are parameters.
        arguments = "".join(f", {key} => :{key}" for key in self.values)
        return self.spark.sql(
            f"SELECT * FROM remote_query(:connection_name{arguments})",
            args={"connection_name": self.connection_name, **self.values},
        )
