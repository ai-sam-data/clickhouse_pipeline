# MSSQL to ClickHouse full-load pipeline

This Rust pipeline reads configured SQL Server tables through ADBC as Arrow record batches and streams them into ClickHouse through its ADBC driver. Each run fully refreshes each configured target table. It does not use PostgreSQL staging.

## Run it on Windows (PowerShell)

Install Rust/Cargo and the `dbc` driver manager first. Then run these commands from PowerShell, filling in your connection details:

```powershell
cd C:\Users\ankitm\Music\codex\clickhouse_pipeline
Copy-Item config\pipeline.example.yml config\pipeline.yml

# Set these for this PowerShell session.
$env:MSSQL_SERVER = "your-sql-server,1433"
$env:MSSQL_DATABASE = "your-source-database"
$env:MSSQL_USER = "your-sql-user"
$env:MSSQL_PASSWORD = "your-sql-password"
$env:CLICKHOUSE_HOST = "your-clickhouse-host"
$env:CLICKHOUSE_DATABASE = "your-target-database"
$env:CLICKHOUSE_USER = "your-clickhouse-user"
$env:CLICKHOUSE_PASSWORD = "your-clickhouse-password"

dbc install mssql
dbc install clickhouse
cargo run --release -- config/pipeline.yml
```

The run builds the Rust app and starts a full refresh. Pass a different YAML path as the final argument if you keep the configuration elsewhere.

## Configuration

The example file lists the table groups under `table_types`, then names tables in each group. Each group can set a SQL Server `where_clause`; use `"1=1"` to refresh the entire source table. The selected rows replace the ClickHouse table on every run.

SQL Server connection values are `MSSQL_SERVER`, `MSSQL_DATABASE`, `MSSQL_USER`, and `MSSQL_PASSWORD`. A server with a non-default port can use `host,port`. ClickHouse values are `CLICKHOUSE_HOST`, `CLICKHOUSE_DATABASE`, `CLICKHOUSE_USER`, and `CLICKHOUSE_PASSWORD`; the sample uses HTTP port 8123.

## Full refresh behavior

For each table, the app first reads its Arrow schema, creates a uniquely named ClickHouse staging table, then streams the filtered source rows into it. After the stream finishes, it replaces the old table with the completed staging table. If extraction or insertion fails, the previous target remains in place.

During a load, the terminal reports when SQL Server extraction starts, each batch as it is sent to ClickHouse, and the cumulative row count after each successful insert.

The schema mapper handles common SQL Server scalar types (integers, floats, booleans, strings, binary, dates, timestamps, and decimals). Unsupported Arrow types stop that table with a clear error rather than silently changing the data.

## ADBC dependencies

The Rust client dependencies are declared in `Cargo.toml`. To add them interactively to a fresh Cargo project, use:

```powershell
cargo add adbc_core adbc_driver_manager arrow-array arrow-schema serde serde_yaml regex url uuid anyhow
```
