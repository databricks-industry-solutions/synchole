# Configuration Table

`jdbc_ingestion_config` drives all ingestion. Each row represents one source table.

| Column | Type | Required | Description |
|---|---|---|---|
| `ingestion_group` | STRING | yes | Logical group — all rows with the same group run in one job |
| `source_table_name` | STRING | yes | Source table as `schema.table` (e.g. `dbo.SALES_ORDER`) |
| `staging_table_fqn` | STRING | no | Bronze staging table in `catalog.schema.table` form; defaults to `<config_catalog>.<config_schema>.staging_<table>` |
| `target_table_fqn` | STRING | yes | Final destination in `catalog.schema.table` form. Full loads write here directly unless `auto_cdc_from_snapshot` is set; otherwise the CDC pipeline publishes Silver SCD Type 2 history here |
| `ingestion_type` | STRING | no | `incremental` (default) or `full` |
| `key_columns` | STRING | yes* | Comma-separated business keys (*required for CDC, change tables and change procedures) |
| `watermark_column` | STRING | yes* | Timestamp column for incremental loads (*required for `incremental` with `change_tracking = 'watermark'`; ignored and saved empty by the app for full loads, change tables and change procedures) |
| `partition_column` | STRING | no | Numeric column for parallel JDBC partitioning |
| `predicate_column` | STRING | no | String column for predicate-based parallel reads (requires `jdbc_url`) |
| `change_tracking` | STRING | no | How incremental changes are found: `watermark` (default, the timestamp `watermark_column`), `change_table` or `change_procedure` (incremental only) |
| `change_profile` | STRING | yes* | The [change-tracking profile](Change-Tracking-Profiles) that describes the change table or change procedure (*required for `change_table` and `change_procedure`) |
| `auto_cdc_from_snapshot` | BOOLEAN | no | For `full` sources, stage each snapshot and maintain SCD Type 2 history in the target |
| `jdbc_url` | STRING | one of* | JDBC URL to the source (*set `jdbc_url` or `connection_name`; at least one is required) |
| `jdbc_user` | STRING | no | JDBC username |
| `jdbc_secret_scope` / `jdbc_secret_key` | STRING | no | Databricks secret holding the JDBC password (set both or neither) |
| `uc_secret_name` | STRING | no | Unity Catalog secret as `catalog.schema.secret_name`, used instead of a scope/key |
| `connection_name` | STRING | one of* | Unity Catalog connection used instead of `jdbc_url`: a `TYPE JDBC` connection, or a Lakehouse Federation connection of type `SQLSERVER`, `POSTGRESQL` or `ORACLE` (read with `remote_query`). See [Source Connections](Source-Connections) |
| `connection_database` | STRING | no* | With a federation connection: the database to read (Oracle: the service name); *required. With a JDBC connection on SQL Server: the database to read instead of the one in the connection URL (the connection must allow-list `database`); rejected for other JDBC sources. Ignored without a connection |
| `watermark_threshold_minutes` | INT | no | Incremental cutoff lag behind `now()` (default 5) |
| `fetch_size` | INT | no | JDBC fetch size (default 10000) |
| `num_partitions` | INT | no | JDBC parallelism (default 8) |
| `update_dttm` | TIMESTAMP | no | Last update of the config row |
| `enabled` | BOOLEAN | yes | Set `false` to skip the row without deleting it |

Every row needs a way to reach the source system: set either `connection_name` (a Unity Catalog connection) or `jdbc_url`. Rows with neither fail validation. A row using `jdbc_url` must also reference a password secret (`jdbc_secret_scope`/`jdbc_secret_key` or `uc_secret_name`). Never store plaintext passwords.

Lakeflow Jobs take four parameters: `configuration_fqn`, `watermark_fqn`, `ingestion_group`, and `full_refresh` (default `false`).

### Adding config rows

Use the Control Plane app's **Configuration** page, the `synchole-add-config` agent skill in `.agents/skills`, or SQL:

```sql
INSERT INTO main.synchole.jdbc_ingestion_config
  (ingestion_group, source_table_name, staging_table_fqn, target_table_fqn,
   ingestion_type, key_columns, watermark_column, change_tracking, change_profile,
   auto_cdc_from_snapshot, connection_name, watermark_threshold_minutes,
   fetch_size, num_partitions, update_dttm, enabled)
VALUES
  -- Table whose changes are listed in a change table (profile source-change-tables)
  ('sales', 'dbo.SALES_ORDER', 'main.bronze_source.staging_sales_order', 'main.silver_source.sales_order',
   'incremental', 'SALES_ORDER_ID', NULL, 'change_table', 'source-change-tables',
   false, 'source_conn', 5, 10000, 8, current_timestamp(), true),
  -- Timestamp-watermark table
  ('sales', 'dbo.SHIPMENT_EVENT', 'main.bronze_source.staging_shipment_event', 'main.silver_source.shipment_event',
   'incremental', 'EVENT_ID', 'UPDATE_DATE', 'watermark', NULL,
   false, 'source_conn', 5, 10000, 8, current_timestamp(), true);
```

The profile must exist in `change_tracking_profiles` before the job runs; see [Change-Tracking Profiles](Change-Tracking-Profiles). To load a table through the source system's change procedure instead, pick **Change procedure** and its profile in the Control Plane app, or set it with SQL:

```sql
UPDATE main.synchole.jdbc_ingestion_config
SET change_tracking = 'change_procedure',
    change_profile = 'source-change-procedure',
    update_dttm = current_timestamp()
WHERE ingestion_group = 'sales' AND source_table_name = 'dbo.SALES_ORDER';
```

With a change procedure, `source_table_name` must be a plain name (`schema.table` or `database.schema.table`, without brackets or quotes) and `key_columns` comma-separated column names. The ingestion job rejects other values.

On an existing config table, selecting its location in the Control Plane app adds the columns; otherwise run `UnityCatalogSetup.create_config_table()` (or the notebook's `setup_uc` action) first.

## JDBC Connection Options

Connections are configured per config row, and every row must use one of these three modes:

- **JDBC URL** — set `jdbc_url`, `jdbc_user`, and either `jdbc_secret_scope` + `jdbc_secret_key` or `uc_secret_name`. The SQL dialect is detected from the URL.
- **Unity Catalog JDBC connection** — set `connection_name` to a connection created with `CREATE CONNECTION ... TYPE JDBC`, and leave `jdbc_url`, `jdbc_user` and the secret columns empty. The dialect is detected from the connection's driver (`java_dependencies`): its Maven coordinate or JAR name must contain `mssql`, `postgresql` or `ojdbc`. Its `externalOptionsAllowList` must include the options SyncHole sets, at least `dbtable` and `fetchsize`. On SQL Server, set `connection_database` to read another database than the one in the connection URL.
- **Lakehouse Federation connection** — set `connection_name` to a connection of `TYPE SQLSERVER`, `TYPE POSTGRESQL` or `TYPE ORACLE`, and `connection_database` to the database (Oracle: the service name). SyncHole reads it with `remote_query`, because Spark rejects these connections in the `databricks.connection` option. The dialect comes from the connection type. SQL Server change procedures aren't supported this way.

Supported dialects: SQL Server, Oracle, and PostgreSQL. [Source Connections](Source-Connections) has connectivity tests, sample JDBC queries for each source, and `CREATE CONNECTION` examples.
