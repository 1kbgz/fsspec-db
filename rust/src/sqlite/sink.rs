//! Transactional, positioned writes to sink-managed SQLite tables.
use arrow::{
    array::RecordBatch,
    datatypes::{DataType, SchemaRef},
};
use fsspec_data::sink::{DataSink, WriteMode};
use fsspec_rs::{ErrorKind, OperationError};
use sqlx::{
    sqlite::{SqlitePool, SqlitePoolOptions},
    AssertSqlSafe, Row, Sqlite, Transaction,
};
use std::path::Path;
use tokio::runtime::Runtime;

use super::bind_arrow_value;
use crate::sink::{error, runtime, to_i64, Result, State, Storage};
pub use crate::sink::{
    BatchReceipt as SqliteBatchReceipt, PublicationReceipt as SqlitePublicationReceipt,
    RecoveryToken as SqliteRecoveryToken, SinkOptions as SqliteSinkOptions,
    TableWriter as SqliteTableWriter,
};
use crate::{quote_identifier, Dialect};

#[derive(Clone, Debug)]
pub struct SqliteTableSink {
    database: String,
    table: String,
}

impl SqliteTableSink {
    /// Bind a file-backed SQLite database and a table in its main schema.
    pub fn new(database: impl AsRef<Path>, table: &str) -> Result<Self> {
        let path = database.as_ref();
        if path.as_os_str().is_empty()
            || path == Path::new(":memory:")
            || path.to_string_lossy().starts_with("sqlite:")
        {
            return Err(error(
                ErrorKind::Invalid,
                "use a file path, not an in-memory database or URL",
            ));
        }
        let path =
            std::path::absolute(path).map_err(|e| error(ErrorKind::Invalid, e.to_string()))?;
        let path = if path.exists() {
            path.canonicalize()
        } else {
            path.parent()
                .unwrap()
                .canonicalize()
                .map(|p| p.join(path.file_name().unwrap()))
        }
        .map_err(|e| error(ErrorKind::Invalid, e.to_string()))?;
        let table = table.to_ascii_lowercase();
        if table.is_empty()
            || table.starts_with("sqlite_")
            || table.starts_with("__fsspec_")
            || table.contains('\0')
        {
            return Err(error(ErrorKind::Invalid, "invalid or reserved table name"));
        }
        Ok(Self {
            database: path
                .to_str()
                .ok_or_else(|| error(ErrorKind::Invalid, "database path must be UTF-8"))?
                .to_owned(),
            table,
        })
    }

    /// Find a durable publication receipt after reopening the database.
    /// An absent marker is an unknown outcome, not permission to replay blindly.
    pub fn resolve(&self, token: &SqliteRecoveryToken) -> Result<SqlitePublicationReceipt> {
        if token.database != self.database || token.table != self.table {
            return Err(error(
                ErrorKind::Invalid,
                "recovery token belongs to another destination",
            ));
        }
        let runtime = runtime()?;
        runtime.block_on(async {
            let pool = connect(&self.database, &SqliteSinkOptions::default(), false).await?;
            let result = lookup_receipt(&pool, token).await;
            pool.close().await;
            result
        })
    }
}

impl DataSink for SqliteTableSink {
    type Options = SqliteSinkOptions;
    type Writer = SqliteTableWriter;

    fn open_writer(
        &self,
        schema: SchemaRef,
        mode: WriteMode,
        options: Self::Options,
    ) -> Result<Self::Writer> {
        validate_schema(&schema)?;
        if options.max_batch_bytes == 0 {
            return Err(error(
                ErrorKind::Invalid,
                "max_batch_bytes must be positive",
            ));
        }
        let runtime = runtime()?;

        let (pool, previous) = runtime.block_on(async {
            let pool = connect(&self.database, &options, true).await?;
            initialize(&pool).await?;
            let previous = state(&pool, &self.table).await?;
            let exists: i64 = sqlx::query_scalar(
                "SELECT count(*) FROM sqlite_master WHERE name = ? COLLATE NOCASE",
            )
            .bind(&self.table)
            .fetch_one(&pool)
            .await
            .map_err(db_error)?;
            if matches!(mode, WriteMode::Create) && exists != 0 {
                return Err(error(ErrorKind::AlreadyExists, "table already exists"));
            }
            if previous.is_some() && exists != 1 {
                return Err(error(ErrorKind::Corrupt, "managed table is missing"));
            }
            Ok((pool, previous))
        })?;
        let storage = SqliteStorage {
            sink: self.clone(),
            runtime,
            pool,
            tx: None,
            options: options.clone(),
        };
        SqliteTableWriter::open(
            Box::new(storage),
            self.database.clone(),
            self.table.clone(),
            schema,
            mode,
            options,
            previous,
        )
    }
}

struct SqliteStorage {
    sink: SqliteTableSink,
    runtime: Runtime,
    pool: SqlitePool,
    options: SqliteSinkOptions,
    tx: Option<Transaction<'static, Sqlite>>,
}

impl Storage for SqliteStorage {
    fn begin(
        &mut self,
        previous: Option<&State>,
        mode: WriteMode,
        schema: &SchemaRef,
    ) -> Result<()> {
        let tx = self.runtime.block_on(async {
            let mut tx = self
                .pool
                .begin_with("BEGIN IMMEDIATE")
                .await
                .map_err(db_error)?;
            let current = state(&mut *tx, &self.sink.table).await?;
            if current.as_ref() != previous {
                return Err(error(
                    ErrorKind::Conflict,
                    "table changed since this writer opened",
                ));
            }
            let table = quoted(&self.sink.table)?;
            if matches!(mode, WriteMode::Replace) {
                sqlx::query(AssertSqlSafe(format!("DROP TABLE {table}")))
                    .execute(&mut *tx)
                    .await
                    .map_err(db_error)?;
            }
            if !matches!(mode, WriteMode::Append) {
                let columns = schema
                    .fields()
                    .iter()
                    .map(|f| {
                        Ok(format!(
                            "{} {}{}",
                            quoted(f.name())?,
                            sqlite_type(f.data_type())?,
                            if f.is_nullable() { "" } else { " NOT NULL" }
                        ))
                    })
                    .collect::<Result<Vec<_>>>()?
                    .join(", ");
                sqlx::query(AssertSqlSafe(format!("CREATE TABLE {table} ({columns})")))
                    .execute(&mut *tx)
                    .await
                    .map_err(db_error)?;
            }
            Ok(tx)
        })?;
        self.tx = Some(tx);
        Ok(())
    }

    fn stage(&mut self, receipt: &SqlitePublicationReceipt, schema: &str) -> Result<()> {
        let tx = self.tx.as_mut().unwrap();
        let encoded =
            serde_json::to_string(receipt).map_err(|e| error(ErrorKind::Invalid, e.to_string()))?;
        self.runtime.block_on(async {
            sqlx::query("INSERT INTO __fsspec_sink_tables (name, table_id, revision, position, complete, schema_json) VALUES (?, ?, ?, ?, ?, ?) ON CONFLICT(name) DO UPDATE SET table_id=excluded.table_id, revision=excluded.revision, position=excluded.position, complete=excluded.complete, schema_json=excluded.schema_json")
                .bind(&self.sink.table).bind(&receipt.recovery.table_id).bind(to_i64(receipt.revision)?).bind(to_i64(receipt.progress)?).bind(receipt.complete).bind(schema)
                .execute(&mut **tx).await.map_err(db_error)?;
            sqlx::query("INSERT INTO __fsspec_sink_commits (id, receipt) VALUES (?, ?)").bind(&receipt.recovery.publication_id).bind(encoded)
                .execute(&mut **tx).await.map_err(db_error)?;
            Ok(())
        })
    }
    fn commit(&mut self) -> Result<()> {
        self.runtime
            .block_on(self.tx.take().unwrap().commit())
            .map_err(|e| {
                error(
                    ErrorKind::UnknownOutcome,
                    format!("SQLite commit outcome needs resolution: {e}"),
                )
            })
    }
    fn resolve(&mut self, token: &SqliteRecoveryToken) -> Result<SqlitePublicationReceipt> {
        let receipt = self.sink.resolve(token)?;
        self.pool = self
            .runtime
            .block_on(connect(&self.sink.database, &self.options, false))?;
        Ok(receipt)
    }
    fn batch(&mut self, table_id: &str, key: &str) -> Result<Option<String>> {
        self.runtime
            .block_on(
                sqlx::query_scalar(
                    "SELECT receipt FROM __fsspec_sink_batches WHERE table_id=? AND key=?",
                )
                .bind(table_id)
                .bind(key)
                .fetch_optional(&mut **self.tx.as_mut().unwrap()),
            )
            .map_err(db_error)
    }
    fn insert(
        &mut self,
        table_id: &str,
        receipt: &SqliteBatchReceipt,
        batch: &RecordBatch,
    ) -> Result<()> {
        let tx = self.tx.as_mut().unwrap();
        self.runtime.block_on(async {
            let table = quoted(&self.sink.table)?;
            let columns = batch
                .schema()
                .fields()
                .iter()
                .map(|f| quoted(f.name()))
                .collect::<Result<Vec<_>>>()?
                .join(",");
            let params = vec!["?"; batch.num_columns()].join(",");
            let sql = format!("INSERT INTO {table} ({columns}) VALUES ({params})");
            let encoded = serde_json::to_string(&receipt)
                .map_err(|e| error(ErrorKind::Invalid, e.to_string()))?;

            for row in 0..batch.num_rows() {
                let mut query = sqlx::query(AssertSqlSafe(sql.clone()));
                for array in batch.columns() {
                    query = bind_arrow_value(query, array.as_ref(), row)
                        .map_err(|e| error(ErrorKind::Invalid, e.to_string()))?;
                }
                query.execute(&mut **tx).await.map_err(db_error)?;
            }
            sqlx::query(
                "INSERT INTO __fsspec_sink_batches (table_id, key, receipt) VALUES (?, ?, ?)",
            )
            .bind(table_id)
            .bind(&receipt.key)
            .bind(encoded)
            .execute(&mut **tx)
            .await
            .map_err(db_error)?;
            Ok(())
        })
    }
    fn close(&mut self) -> Result<()> {
        let result = if let Some(tx) = self.tx.take() {
            self.runtime.block_on(tx.rollback()).map_err(db_error)
        } else {
            Ok(())
        };
        self.runtime.block_on(self.pool.close());
        result
    }
}
async fn connect(path: &str, options: &SqliteSinkOptions, create: bool) -> Result<SqlitePool> {
    let options = sqlx::sqlite::SqliteConnectOptions::new()
        .filename(path)
        .create_if_missing(create)
        .busy_timeout(options.busy_timeout)
        .synchronous(sqlx::sqlite::SqliteSynchronous::Full);
    SqlitePoolOptions::new()
        .max_connections(1)
        .connect_with(options)
        .await
        .map_err(db_error)
}
async fn initialize(pool: &SqlitePool) -> Result<()> {
    sqlx::raw_sql("CREATE TABLE IF NOT EXISTS __fsspec_sink_tables (name TEXT PRIMARY KEY, table_id TEXT NOT NULL, revision INTEGER NOT NULL, position INTEGER NOT NULL, complete INTEGER NOT NULL, schema_json TEXT NOT NULL); CREATE TABLE IF NOT EXISTS __fsspec_sink_batches (table_id TEXT NOT NULL, key TEXT NOT NULL, receipt TEXT NOT NULL, PRIMARY KEY(table_id,key)); CREATE TABLE IF NOT EXISTS __fsspec_sink_commits (id TEXT PRIMARY KEY, receipt TEXT NOT NULL);")
        .execute(pool).await.map_err(db_error)?;
    Ok(())
}
async fn state<'e, E: sqlx::Executor<'e, Database = Sqlite>>(
    executor: E,
    table: &str,
) -> Result<Option<State>> {
    sqlx::query("SELECT table_id, revision, position, complete, schema_json FROM __fsspec_sink_tables WHERE name=?")
        .bind(table).fetch_optional(executor).await.map_err(db_error)?.map(|r| {
            let revision: i64 = r.try_get("revision").map_err(db_error)?;
            let position: i64 = r.try_get("position").map_err(db_error)?;
            if revision < 0 || position < 0 { return Err(error(ErrorKind::Corrupt, "negative table progress")); }
            Ok(State { table_id: r.try_get("table_id").map_err(db_error)?, revision: revision as u64, position: position as u64, complete: r.try_get("complete").map_err(db_error)?, schema: r.try_get("schema_json").map_err(db_error)? })
        }).transpose()
}
async fn lookup_receipt(
    pool: &SqlitePool,
    token: &SqliteRecoveryToken,
) -> Result<SqlitePublicationReceipt> {
    let row: Option<String> =
        sqlx::query_scalar("SELECT receipt FROM __fsspec_sink_commits WHERE id=?")
            .bind(&token.publication_id)
            .fetch_optional(pool)
            .await
            .map_err(db_error)?;
    let receipt: SqlitePublicationReceipt = serde_json::from_str(&row.ok_or_else(|| {
        error(
            ErrorKind::UnknownOutcome,
            "no committed receipt for this publication",
        )
    })?)
    .map_err(|e| error(ErrorKind::Corrupt, e.to_string()))?;
    if receipt.recovery != *token {
        return Err(error(
            ErrorKind::Invalid,
            "recovery token does not match the stored publication",
        ));
    }
    Ok(receipt)
}
fn quoted(name: &str) -> Result<String> {
    quote_identifier(&Dialect::Sqlite, name).map_err(|e| error(ErrorKind::Invalid, e.to_string()))
}
fn sqlite_type(dtype: &DataType) -> Result<&'static str> {
    match dtype {
        DataType::Boolean
        | DataType::Int8
        | DataType::Int16
        | DataType::Int32
        | DataType::Int64
        | DataType::UInt8
        | DataType::UInt16
        | DataType::UInt32
        | DataType::UInt64 => Ok("INTEGER"),
        DataType::Float32 | DataType::Float64 => Ok("REAL"),
        DataType::Utf8 | DataType::LargeUtf8 => Ok("TEXT"),
        DataType::Binary | DataType::LargeBinary => Ok("BLOB"),
        _ => Err(error(
            ErrorKind::NotSupported,
            format!("unsupported SQLite sink type: {dtype}"),
        )),
    }
}
fn validate_schema(schema: &SchemaRef) -> Result<()> {
    if schema.fields().is_empty() {
        return Err(error(
            ErrorKind::Invalid,
            "schema needs at least one column",
        ));
    }
    let mut names = std::collections::BTreeSet::new();
    for field in schema.fields() {
        sqlite_type(field.data_type())?;
        if field.name().is_empty()
            || field.name().contains('\0')
            || !names.insert(field.name().to_ascii_lowercase())
        {
            return Err(error(
                ErrorKind::Invalid,
                "column names must be nonempty and unique",
            ));
        }
    }
    Ok(())
}
fn db_error(e: sqlx::Error) -> OperationError {
    let kind = match &e {
        sqlx::Error::Database(d) => match d
            .code()
            .and_then(|s| s.parse::<i32>().ok())
            .map(|c| c & 255)
        {
            Some(5 | 6) => ErrorKind::Unavailable,
            Some(3 | 8 | 23) => ErrorKind::PermissionDenied,
            Some(11 | 26) => ErrorKind::Corrupt,
            Some(19) => ErrorKind::Conflict,
            _ => ErrorKind::Io,
        },
        sqlx::Error::PoolTimedOut => ErrorKind::Timeout,
        _ => ErrorKind::Io,
    };
    error(kind, e.to_string())
}
