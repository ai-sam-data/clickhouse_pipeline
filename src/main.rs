use std::{collections::HashSet, env, fs};

use adbc_core::{
    Connection, Database, Driver, Statement, LOAD_FLAG_DEFAULT,
    options::{AdbcVersion, OptionDatabase},
};
use adbc_driver_manager::ManagedDriver;
use anyhow::{Context, Result, bail};
use arrow_schema::{DataType, Field, Schema};
use serde::Deserialize;
use url::Url;
use uuid::Uuid;

#[derive(Debug, Deserialize)]
struct Config {
    databases: Databases,
    table_types: Vec<String>,
    #[serde(flatten)]
    groups: std::collections::HashMap<String, serde_yaml::Value>,
}

#[derive(Debug, Deserialize)]
struct Databases {
    source: SourceConfig,
    target: TargetConfig,
}

#[derive(Debug, Deserialize)]
struct SourceConfig {
    server: String,
    database: String,
    user: String,
    password: String,
}

#[derive(Debug, Deserialize)]
struct TargetConfig {
    host: String,
    #[serde(default = "default_clickhouse_port")]
    port: u16,
    database: String,
    user: String,
    password: String,
}

#[derive(Debug, Deserialize)]
struct TableGroup {
    tables: Vec<String>,
    #[serde(default)]
    where_clause: Option<String>,
}

fn default_clickhouse_port() -> u16 { 8123 }

fn main() -> Result<()> {
    let config_path = env::args().nth(1).unwrap_or_else(|| "config/pipeline.yml".into());
    let raw = fs::read_to_string(&config_path).with_context(|| format!("Reading {config_path}"))?;
    let config: Config = serde_yaml::from_str(&expand_environment(&raw)?)
        .with_context(|| format!("Parsing {config_path}"))?;

    let mut groups = HashSet::new();
    let mut seen_tables = HashSet::new();
    let mut jobs: Vec<(String, Option<String>)> = Vec::new();
    for group_name in &config.table_types {
        if !groups.insert(group_name.to_lowercase()) {
            bail!("Table group {group_name:?} is listed more than once");
        }
        let group_value = config.groups.get(group_name)
            .with_context(|| format!("Missing table group {group_name:?}"))?;
        let group: TableGroup = serde_yaml::from_value(group_value.clone())
            .with_context(|| format!("Invalid table group {group_name:?}"))?;
        for table in &group.tables {
            if !seen_tables.insert(table.to_lowercase()) {
                bail!("Table {table:?} is listed in more than one configured table group");
            }
            jobs.push((table.clone(), group.where_clause.clone()));
        }
    }
    if jobs.is_empty() { bail!("No tables configured in table_types"); }

    let mut source_driver = ManagedDriver::load_from_name(
        "mssql", None, AdbcVersion::default(), LOAD_FLAG_DEFAULT, None,
    ).context("Loading the ADBC MSSQL driver; install it with `dbc install mssql`")?;
    let source_db = source_driver.new_database_with_opts([
        (OptionDatabase::Uri, mssql_uri(&config.databases.source)?.into()),
    ])?;
    let mut source = source_db.new_connection()?;

    let mut target_driver = ManagedDriver::load_from_name(
        "clickhouse", None, AdbcVersion::default(), LOAD_FLAG_DEFAULT, None,
    ).context("Loading the ADBC ClickHouse driver; install it with `dbc install clickhouse`")?;
    let target_db = target_driver.new_database_with_opts([
        (OptionDatabase::Uri, clickhouse_uri(&config.databases.target)?.into()),
        (OptionDatabase::Username, config.databases.target.user.clone().into()),
        (OptionDatabase::Password, config.databases.target.password.clone().into()),
    ])?;
    let mut target = target_db.new_connection()?;

    execute_update(&mut target, &format!("CREATE DATABASE IF NOT EXISTS {}", quote_ch(&config.databases.target.database)))?;
    println!("Starting full refresh of {} configured tables", jobs.len());
    for (index, (table, filter)) in jobs.iter().enumerate() {
        println!("[{}/{}] Loading {table}", index + 1, jobs.len());
        full_refresh_table(&mut source, &mut target, &config, table, filter.as_deref())
            .with_context(|| format!("Full refresh failed for {table}"))?;
        println!("[{}/{}] Loaded {table}", index + 1, jobs.len());
    }
    println!("Full refresh complete");
    Ok(())
}

fn mssql_uri(source: &SourceConfig) -> Result<String> {
    // SQL Server commonly writes a non-default port as host,port.
    let (host, port) = match source.server.rsplit_once(',') {
        Some((host, port)) if port.parse::<u16>().is_ok() => (host, Some(port.parse::<u16>()?)),
        _ => (source.server.as_str(), None),
    };
    let authority = match port { Some(port) => format!("mssql://{host}:{port}"), None => format!("mssql://{host}") };
    let mut uri = Url::parse(&authority).context("Invalid MSSQL server host")?;
    uri.set_username(&source.user).map_err(|_| anyhow::anyhow!("Invalid MSSQL username"))?;
    uri.set_password(Some(&source.password)).map_err(|_| anyhow::anyhow!("Invalid MSSQL password"))?;
    uri.query_pairs_mut().append_pair("database", &source.database);
    Ok(uri.into())
}

fn clickhouse_uri(target: &TargetConfig) -> Result<String> {
    let authority = format!("http://{}:{}/", target.host, target.port);
    Ok(Url::parse(&authority).context("Invalid ClickHouse host")?.into())
}

fn full_refresh_table(
    source: &mut impl Connection,
    target: &mut impl Connection,
    config: &Config,
    table: &str,
    filter: Option<&str>,
) -> Result<()> {
    let source_table = format!(
        "{}.[dbo].{}",
        quote_mssql(&config.databases.source.database),
        quote_mssql(table)
    );
    let where_sql = filter.map(|sql| format!(" WHERE ({sql})")).unwrap_or_default();
    let raw_schema_query = format!("SELECT TOP (0) * FROM {source_table}{where_sql}");
    let mut raw_schema_stmt = source.new_statement()?;
    raw_schema_stmt.set_sql_query(&raw_schema_query)?;
    let raw_schema_reader = raw_schema_stmt.execute()?;
    let projection = source_projection(raw_schema_reader.schema().as_ref());
    drop(raw_schema_reader);

    let schema_query = format!("SELECT TOP (0) {projection} FROM {source_table}{where_sql}");
    let mut schema_stmt = source.new_statement()?;
    schema_stmt.set_sql_query(&schema_query)?;
    let schema_reader = schema_stmt.execute()?;
    let schema = schema_reader.schema();
    drop(schema_reader);

    let stage = format!("__mssql_load_{}", Uuid::new_v4().simple());
    let db = quote_ch(&config.databases.target.database);
    let stage_q = quote_ch(&stage);
    let target_q = quote_ch(table);
    let create_sql = create_table_sql(&db, &stage_q, schema.as_ref())?;
    execute_update(target, &create_sql)?;

    let query = format!("SELECT {projection} FROM {source_table}{where_sql}");
    let mut read_stmt = source.new_statement()?;
    read_stmt.set_sql_query(&query)?;
    eprintln!("  Reading rows from SQL Server...");
    let mut reader = read_stmt.execute()?;
    let insert_sql = format!("INSERT INTO {db}.{stage_q} FORMAT ArrowStream");
    let mut batch_number = 0usize;
    let mut total_rows = 0usize;
    while let Some(batch) = reader.next() {
        let batch = batch?;
        batch_number += 1;
        let batch_rows = batch.num_rows();
        eprintln!(
            "  Batch {batch_number}: read {batch_rows} rows; inserting into ClickHouse..."
        );

        let mut insert_stmt = target.new_statement()?;
        insert_stmt.set_sql_query(&insert_sql)?;
        insert_stmt.bind(batch)?;
        insert_stmt.execute_update()?;

        total_rows += batch_rows;
        eprintln!("  Inserted {total_rows} rows so far");
    }
    if batch_number == 0 {
        eprintln!("  SQL Server returned no rows");
    }

    // The staging table is complete before the old target is removed. This keeps
    // the last successful load available if extraction or insertion fails.
    execute_update(target, &format!("DROP TABLE IF EXISTS {db}.{target_q}"))?;
    execute_update(target, &format!("RENAME TABLE {db}.{stage_q} TO {db}.{target_q}"))
        .context("Renaming the completed staging table to the target; staging data remains available")?;
    Ok(())
}

fn create_table_sql(database: &str, table: &str, schema: &Schema) -> Result<String> {
    let columns = schema
        .fields()
        .iter()
        .map(|field| clickhouse_column(field.as_ref()))
        .collect::<Result<Vec<_>>>()?;
    if columns.is_empty() { bail!("Source table has no columns"); }
    Ok(format!(
        "CREATE TABLE {database}.{table} ({}) ENGINE = MergeTree ORDER BY tuple()",
        columns.join(", ")
    ))
}

fn source_projection(schema: &Schema) -> String {
    schema
        .fields()
        .iter()
        .map(|field| {
            let identifier = quote_mssql(field.name());
            match field.data_type() {
                DataType::Time32(_) | DataType::Time64(_) => {
                    format!("CONVERT(varchar(32), {identifier}) AS {identifier}")
                }
                _ => identifier,
            }
        })
        .collect::<Vec<_>>()
        .join(", ")
}

fn clickhouse_column(field: &Field) -> Result<String> {
    let mut ty = match field.data_type() {
        DataType::Boolean => "Bool".to_owned(),
        DataType::Int8 => "Int8".to_owned(),
        DataType::Int16 => "Int16".to_owned(),
        DataType::Int32 => "Int32".to_owned(),
        DataType::Int64 => "Int64".to_owned(),
        DataType::UInt8 => "UInt8".to_owned(),
        DataType::UInt16 => "UInt16".to_owned(),
        DataType::UInt32 => "UInt32".to_owned(),
        DataType::UInt64 => "UInt64".to_owned(),
        DataType::Float16 | DataType::Float32 => "Float32".to_owned(),
        DataType::Float64 => "Float64".to_owned(),
        DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View => "String".to_owned(),
        DataType::Binary | DataType::LargeBinary | DataType::BinaryView | DataType::FixedSizeBinary(_) => "String".to_owned(),
        DataType::Date32 | DataType::Date64 => "Date32".to_owned(),
        DataType::Timestamp(_, _) => "DateTime64(6, 'UTC')".to_owned(),
        DataType::Decimal128(precision, scale) => format!("Decimal({precision}, {scale})"),
        other => bail!("Unsupported SQL Server Arrow type for column {:?}: {other:?}", field.name()),
    };
    if field.is_nullable() { ty = format!("Nullable({ty})"); }
    Ok(format!("{} {ty}", quote_ch(field.name())))
}

fn execute_update(connection: &mut impl Connection, sql: &str) -> Result<()> {
    let mut statement = connection.new_statement()?;
    statement.set_sql_query(sql)?;
    statement.execute_update()?;
    Ok(())
}

fn quote_mssql(value: &str) -> String { format!("[{}]", value.replace(']', "]]")) }
fn quote_ch(value: &str) -> String { format!("`{}`", value.replace('`', "``")) }

fn expand_environment(raw: &str) -> Result<String> {
    let pattern = regex::Regex::new(r"\$\{([A-Z0-9_]+)\}")?;
    let mut expanded = raw.to_owned();
    for captures in pattern.captures_iter(raw) {
        let token = &captures[0];
        let name = &captures[1];
        let value = env::var(name).with_context(|| format!("Required environment variable {name} is not set"))?;
        expanded = expanded.replace(token, &value);
    }
    Ok(expanded)
}
