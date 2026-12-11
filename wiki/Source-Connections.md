# Source Connections

Every config row reads its source in one of three ways:

| Mode                                | Config row columns                                                                         | SyncHole reads with                                         | Credentials live in                |
| ----------------------------------- | ------------------------------------------------------------------------------------------ | ----------------------------------------------------------- | ---------------------------------- |
| **JDBC URL**                        | `jdbc_url`, `jdbc_user`, and `jdbc_secret_scope` + `jdbc_secret_key` or `uc_secret_name`    | `spark.read.format("jdbc")` with the URL                    | A Databricks secret or a UC secret |
| **Unity Catalog JDBC connection**   | `connection_name` (and optionally `connection_database`, SQL Server only)                  | `spark.read.format("jdbc")` with `databricks.connection`    | The connection                     |
| **Lakehouse Federation connection** | `connection_name` and `connection_database` (required)                                     | `remote_query`                                              | The connection                     |

SyncHole supports **SQL Server**, **PostgreSQL** (including [Lakebase](Lakebase-Test-Setup)) and **Oracle**. The SQL
dialect comes from the row's `jdbc_url`, from the type of a federation connection (`SQLSERVER`, `POSTGRESQL`,
`ORACLE`), or from the driver of a JDBC connection: the API doesn't return a JDBC connection's URL, so SyncHole reads
its `java_dependencies`.

Spark rejects federation connections in the `databricks.connection` option, with
`CONNECTION_TYPE_NOT_SUPPORTED_FOR_OPTIONS_INJECTION`, so SyncHole reads them with `remote_query`, which takes the same
options. Which connection to pick:

|                                   | JDBC connection (`TYPE JDBC`)                                           | Federation connection (`TYPE SQLSERVER` / `POSTGRESQL` / `ORACLE`)          |
| --------------------------------- | ----------------------------------------------------------------------- | --------------------------------------------------------------------------- |
| Driver                            | Yours, in `java_dependencies`                                           | Built in                                                                     |
| Database                          | In the URL; SQL Server rows may override it with `connection_database`   | Set per row in `connection_database` (Oracle: the service name)              |
| Options SyncHole may set          | Those listed in `externalOptionsAllowList`                              | `remote_query`'s: `dbtable`, `fetchsize`, partitioning, database             |
| SQL Server change procedures      | Supported (add `prepareQuery,sessionInitStatement` to the allow-list)   | Not supported: `remote_query` has no `prepareQuery` / `sessionInitStatement` |
| Compute                           | Serverless, or Databricks Runtime 17.3 LTS and above                     | Serverless, or Databricks Runtime 18 LTS and above                           |
| Also usable for                   | `remote_query`, the Spark data source API                               | Foreign catalogs, `remote_query`, table discovery in the [app](Control-Plane-App) |

Work through the steps below in a notebook on the **same compute** the ingestion job will use (serverless or a
classic cluster). Network routes, drivers and connection support differ between compute types, so a test on other
compute doesn't prove much.

---

## 1. Test network connectivity

Before checking credentials, check that the compute can resolve the host and open the port:

```python
import socket

host, port = "<host>", 1433   # SQL Server 1433, PostgreSQL 5432, Oracle 1521

try:
    addresses = sorted({info[4][0] for info in socket.getaddrinfo(host, port, proto=socket.IPPROTO_TCP)})
    print("DNS OK:", addresses)
except OSError as error:
    print("DNS FAILED:", error)

try:
    with socket.create_connection((host, port), timeout=10):
        print("TCP OK: the port is reachable")
except OSError as error:
    print("TCP FAILED:", error)
```

| Result                     | Meaning                                                                                                                                                                                                  |
| -------------------------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `DNS FAILED`               | The compute can't resolve the host name. Try the IP address, or make the private DNS zone visible to the workspace network.                                                                             |
| `TCP FAILED` (timeout)     | A firewall, security group or NSG drops the traffic. Serverless compute reaches private or on-premises hosts only through a network connectivity configuration (NCC) or private endpoint. Azure SQL also needs a firewall rule for the compute's outbound IPs. |
| `TCP FAILED` (refused)     | The host answers but nothing listens on that port. Check the port. A SQL Server named instance (`host\INSTANCE`) often listens on a dynamic port, not 1433.                                              |
| `TCP OK`                   | The network path works. Go on to step 2.                                                                                                                                                                 |

---

## 2. Test credentials with a plain JDBC query

This reads with the same Spark JDBC reader SyncHole uses for rows with a `jdbc_url`. Keep the password in a secret:

```python
def jdbc_test(url: str, user: str, password: str, query: str):
    return (
        spark.read.format("jdbc")
        .option("url", url)
        .option("user", user)
        .option("password", password)
        .option("query", query)
        .load()
    )

password = dbutils.secrets.get("<scope>", "<key>")
```

Databricks Runtime ships the SQL Server and PostgreSQL drivers. For Oracle, install the driver on a classic cluster
as a Maven library (for example `com.oracle.database.jdbc:ojdbc11:23.5.0.24.07`). Serverless notebooks can't install
JARs; use a [JDBC connection](#3-create-a-unity-catalog-jdbc-connection) there instead.

### SQL Server

```python
url = "jdbc:sqlserver://<host>:1433;databaseName=<database>;encrypt=true;trustServerCertificate=true;loginTimeout=30"

display(jdbc_test(url, "<user>", password,
    "SELECT @@VERSION AS version, DB_NAME() AS db, SUSER_SNAME() AS login, SYSDATETIME() AS now"))
```

### PostgreSQL and Lakebase

```python
url = "jdbc:postgresql://<host>:5432/<database>?sslmode=require&connectTimeout=30"

display(jdbc_test(url, "<user>", password,
    "SELECT version() AS version, current_database() AS db, current_user AS login, now() AS now"))
```

For Lakebase, the host is the instance's read-write DNS name and the default database is `databricks_postgres`. See
[Lakebase Test Setup](Lakebase-Test-Setup).

### Oracle

```python
url = "jdbc:oracle:thin:@//<host>:1521/<service_name>"

display(jdbc_test(url, "<user>", password,
    "SELECT SYS_CONTEXT('USERENV', 'DB_NAME') AS db, USER AS login, SYSTIMESTAMP AS now FROM dual"))
```

### Sample the table and its watermark column

Once the login works, check that the user can read the table and that the watermark column holds what you expect:

| Source     | Query                                                                                                       |
| ---------- | ----------------------------------------------------------------------------------------------------------- |
| SQL Server | `SELECT COUNT(*) AS row_count, MIN(modified_at) AS first_change, MAX(modified_at) AS last_change FROM dbo.orders` |
| PostgreSQL | `SELECT COUNT(*) AS row_count, MIN(modified_at) AS first_change, MAX(modified_at) AS last_change FROM public.orders` |
| Oracle     | `SELECT COUNT(*) AS row_count, MIN(MODIFIED_AT) AS first_change, MAX(MODIFIED_AT) AS last_change FROM SALES.ORDERS` |

```python
display(jdbc_test(url, "<user>", password, "<query from the table>"))
```

Spark wraps `query` in a subquery, so leave out `ORDER BY` on SQL Server unless the query also uses `TOP`.

If the plain JDBC query works, you can already set `jdbc_url`, `jdbc_user` and the secret columns on the config row.
Leave the password out of `jdbc_url`: SyncHole rejects URLs that contain one.

---

## 3. Create a Unity Catalog JDBC connection

A JDBC connection keeps the URL, credentials and driver in Unity Catalog, and access to it is granted with
`USE CONNECTION`. See [JDBC Unity Catalog connection](https://docs.databricks.com/aws/en/connect/jdbc-connection) for
the full reference. Requirements:

- Serverless compute, or Databricks Runtime 17.3 LTS and above in standard or dedicated access mode. JDBC connections
  are generally available from Databricks Runtime 19.
- `CREATE CONNECTION` on the metastore. On dedicated access mode, the user must own or manage the connection.
- No driver is built in: every connection names its driver in `java_dependencies`, as a Maven Central coordinate or
  a JAR in a Unity Catalog volume. Maven coordinates need serverless, Databricks Runtime 19 and above, or SQL
  warehouses 2026.43 and above; otherwise use a volume JAR. Pin the driver version you tested.
- SyncHole picks the SQL dialect from that driver: use its Maven coordinate, or keep `mssql`, `postgresql` or `ojdbc`
  in the JAR file name (as in the examples below). Other names are rejected.

`externalOptionsAllowList` lists the options a reader may set. SyncHole always sets `dbtable` and `fetchsize`. Add the
others SyncHole needs for your rows:

| Option                                             | Needed when                                               |
| -------------------------------------------------- | --------------------------------------------------------- |
| `dbtable`, `fetchsize`                             | Always                                                    |
| `partitionColumn`, `lowerBound`, `upperBound`, `numPartitions` | The row sets `partition_column`, or a change procedure reads key ranges |
| `prepareQuery`, `sessionInitStatement`            | Change-procedure ingestion on SQL Server                  |
| `database`                                         | SQL Server rows that set `connection_database`            |
| `query`                                            | Only for the tests in step 4                              |

The connection's options can't be overridden at query time, so a config row that uses `connection_name` must leave
`jdbc_url`, `jdbc_user` and the secret columns empty.

### SQL Server

```sql
CREATE CONNECTION sqlserver_jdbc TYPE JDBC
ENVIRONMENT (
  java_dependencies '["com.microsoft.sqlserver:mssql-jdbc:12.8.1.jre11"]'
)
OPTIONS (
  url 'jdbc:sqlserver://<host>:1433;databaseName=<database>;encrypt=true;trustServerCertificate=true',
  user '<user>',
  password '<password>',
  externalOptionsAllowList 'dbtable,query,fetchsize,partitionColumn,lowerBound,upperBound,numPartitions,prepareQuery,sessionInitStatement,database'
);
```

### PostgreSQL and Lakebase

```sql
CREATE CONNECTION postgres_jdbc TYPE JDBC
ENVIRONMENT (
  java_dependencies '["org.postgresql:postgresql:42.7.7"]'
)
OPTIONS (
  url 'jdbc:postgresql://<host>:5432/<database>?sslmode=require',
  user '<user>',
  password '<password>',
  externalOptionsAllowList 'dbtable,query,fetchsize,partitionColumn,lowerBound,upperBound,numPartitions'
);
```

### Oracle

```sql
CREATE CONNECTION oracle_jdbc TYPE JDBC
ENVIRONMENT (
  java_dependencies '["com.oracle.database.jdbc:ojdbc11:23.5.0.24.07"]'
)
OPTIONS (
  url 'jdbc:oracle:thin:@//<host>:1521/<service_name>',
  user '<user>',
  password '<password>',
  externalOptionsAllowList 'dbtable,query,fetchsize,partitionColumn,lowerBound,upperBound,numPartitions'
);
```

### Driver JAR in a volume

Where Maven coordinates aren't available, upload the driver JAR to a volume and point `java_dependencies` at it:

```sql
CREATE VOLUME IF NOT EXISTS main.synchole.jdbc_drivers;
-- Upload the JAR, for example with: databricks fs cp mssql-jdbc-12.8.1.jre11.jar dbfs:/Volumes/main/synchole/jdbc_drivers/
GRANT READ VOLUME ON VOLUME main.synchole.jdbc_drivers TO `account users`;

CREATE CONNECTION sqlserver_jdbc TYPE JDBC
ENVIRONMENT (
  java_dependencies '["/Volumes/main/synchole/jdbc_drivers/mssql-jdbc-12.8.1.jre11.jar"]'
)
OPTIONS ( ... same options as above ... );
```

### Grant access and inspect

The identity each ingestion job runs as needs `USE CONNECTION`, and `READ VOLUME` when the driver is a volume JAR:

```sql
GRANT USE CONNECTION ON CONNECTION sqlserver_jdbc TO `<user, group or service principal>`;
DESCRIBE CONNECTION sqlserver_jdbc;   -- shows the type (JDBC), externalOptionsAllowList and the driver
```

Don't keep a real password in a saved notebook or query. Type it in when you create the connection, then clear the
cell.

### One connection per database

SQL Server is the only source where a row can pick the database at read time: set `connection_database`, and add
`database` to the allow-list. PostgreSQL and Oracle read the database (or service name) in the connection's URL, so
create one connection per database. SyncHole rejects `connection_database` on those sources.

---

## 4. Test the connection the way SyncHole reads it

This reads through the connection with the options SyncHole sets, so a missing allow-list entry or driver shows up
now rather than in the first job run:

```python
connection_name = "sqlserver_jdbc"

display(
    spark.read.format("jdbc")
    .option("databricks.connection", connection_name)
    .option("dbtable", "(SELECT COUNT(*) AS row_count, MAX(modified_at) AS last_change FROM dbo.orders) t")
    .option("fetchsize", "10000")
    # .option("database", "<database>")   # SQL Server rows that set connection_database
    .load()
)
```

Change the subquery to the source's dialect (`public.orders` on PostgreSQL, `SALES.ORDERS` on Oracle). The same
connection also works from SQL:

```sql
SELECT * FROM remote_query('sqlserver_jdbc', query => 'SELECT TOP 10 * FROM dbo.orders');
```

Then set the config row: `connection_name = 'sqlserver_jdbc'`, with `jdbc_url`, `jdbc_user` and the secret columns
left empty. See [Configuration Table](Configuration-Table#adding-config-rows).

---

## 5. Or use a Lakehouse Federation connection

An existing federation connection works without a driver or an allow-list. Create one if needed:

```sql
-- SQL Server
CREATE CONNECTION sqlserver_federation TYPE SQLSERVER
OPTIONS (host '<host>', port '1433', user '<user>', password secret('<scope>', '<key>'), trustServerCertificate 'true');

-- PostgreSQL and Lakebase
CREATE CONNECTION postgres_federation TYPE POSTGRESQL
OPTIONS (host '<host>', port '5432', user '<user>', password secret('<scope>', '<key>'));

-- Oracle
CREATE CONNECTION oracle_federation TYPE ORACLE
OPTIONS (host '<host>', port '1521', user '<user>', password secret('<scope>', '<key>'));

GRANT USE CONNECTION ON CONNECTION sqlserver_federation TO `<user, group or service principal>`;
```

Test it with the call SyncHole makes. `database` is required (Oracle: `service_name`), and `dbtable` can be a
subquery in the source's dialect:

```python
display(spark.sql(
    """SELECT * FROM remote_query(:conn, database => :database, fetchsize => '10000',
         dbtable => '(SELECT COUNT(*) AS row_count, MAX(modified_at) AS last_change FROM dbo.orders) t')""",
    args={"conn": "sqlserver_federation", "database": "<database>"},
))
```

Then set the config row: `connection_name = 'sqlserver_federation'` and `connection_database = '<database>'`, with
`jdbc_url`, `jdbc_user` and the secret columns left empty. Rows that use a change procedure on SQL Server need a JDBC
connection or `jdbc_url` instead: SyncHole rejects them with `doesn't accept the 'prepareQuery' option`.

---

## Troubleshooting

| Error                                                                         | Cause and fix                                                                                                                                                     |
| ----------------------------------------------------------------------------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `CONNECTION_TYPE_NOT_SUPPORTED_FOR_OPTIONS_INJECTION`                         | You read a federation connection with `spark.read.format(...)` and `databricks.connection`. Use `remote_query` (step 5); SyncHole does so for these connections. |
| `Unity Catalog connection '…' has type MYSQL` (or another type)               | SyncHole reads JDBC connections and federation connections of type `SQLSERVER`, `POSTGRESQL` or `ORACLE` only.                                                   |
| `… read with remote_query, which needs the database`                          | Set `connection_database` on the row (Oracle: the service name). Federation connections to SQL Server and PostgreSQL don't store a database.                     |
| `… doesn't accept the 'prepareQuery' option`                                  | A SQL Server change procedure over a federation connection. Use a JDBC connection (step 3) or `jdbc_url` for that table.                                         |
| `DATA_SOURCE_OPTION_IS_REQUIRED] Option database is required`                 | A `remote_query` call without `database`. Add it (Oracle: `service_name`).                                                                                       |
| `FAILED_JDBC.CONNECTION` / `Failed to connect`                                | A generic wrapper. Expand the stack trace and read the last `Caused by:` line, then run steps 1 and 2 on the same compute.                                        |
| An option is not allowed for the connection                                    | Add the option to `externalOptionsAllowList` (step 3), or drop `user` / `password` from the read: they come from the connection.                                 |
| `Cannot tell the SQL dialect of JDBC connection`                              | The driver's Maven coordinate or JAR name doesn't say which database it is for. Use the Maven coordinate, or rename the JAR to keep `mssql`, `postgresql` or `ojdbc` in it, then recreate the connection. |
| `connection_database works only with SQL Server`                              | Put the database in the connection URL and create one connection per database.                                                                                  |
| `Login failed for user` (SQL Server 18456)                                    | Wrong user or password, SQL authentication is turned off, or the login can't open that database. Try `databaseName=master` to tell them apart.                  |
| `Cannot open database "…"` (SQL Server 4060)                                  | The login works but has no access to that database, or the name is wrong.                                                                                        |
| `password authentication failed` (PostgreSQL)                                 | Wrong user or password. For Lakebase, check that the role exists and the token or password is current.                                                           |
| `ORA-01017` / `ORA-12514` (Oracle)                                            | Wrong user or password / unknown service name. Check the service name in the URL.                                                                               |
| `PKIX path building failed` or another SSL error                              | The server certificate isn't trusted. On SQL Server, add `trustServerCertificate=true` to test; for a server without TLS, `encrypt=false`.                       |
| `No suitable driver` / `ClassNotFoundException`                               | The driver isn't on the compute. Install it (step 2), or use a JDBC connection with `java_dependencies`.                                                         |
