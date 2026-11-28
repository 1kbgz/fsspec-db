//! Transactional, positioned writes to sink-managed SQLite tables.
use std::{path::Path, sync::Arc, time::Duration};

use arrow::{
    array::*,
    datatypes::{DataType, SchemaRef},
};
use fsspec_data::sink::{DataSink, DataWriter, RecoveryAction, WriteMode};
use fsspec_rs::{ErrorKind, OperationError};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use sqlx::{
    sqlite::{SqlitePool, SqlitePoolOptions},
    AssertSqlSafe, Row, Sqlite, Transaction,
};
use tokio::runtime::Runtime;
use uuid::Uuid;

use super::bind_arrow_value;
use crate::{quote_identifier, Dialect};

type Result<T> = std::result::Result<T, OperationError>;

#[derive(Clone, Debug)]
pub struct SqliteSinkOptions {
    pub max_batch_bytes: usize,
    pub busy_timeout: Duration,
}
impl Default for SqliteSinkOptions {
    fn default() -> Self {
        Self {
            max_batch_bytes: 8 * 1024 * 1024,
            busy_timeout: Duration::from_secs(1),
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct SqliteRecoveryToken {
    pub database: String,
    pub table: String,
    pub table_id: String,
    pub publication_id: String,
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct SqliteBatchReceipt {
    pub key: String,
    pub start: u64,
    pub end: u64,
    pub sha256: String,
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct SqlitePublicationReceipt {
    pub recovery: SqliteRecoveryToken,
    pub revision: u64,
    pub progress: u64,
    pub complete: bool,
}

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
        let schema_json = schema_json(&schema)?;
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
            match mode {
                WriteMode::Create if exists != 0 => {
                    return Err(error(ErrorKind::AlreadyExists, "table already exists"))
                }
                WriteMode::Append | WriteMode::Replace if previous.is_none() => {
                    return Err(error(
                        ErrorKind::NotFound,
                        "table is not managed by this sink",
                    ))
                }
                _ => {}
            }
            if let Some(previous) = &previous {
                if exists != 1 {
                    return Err(error(ErrorKind::Corrupt, "managed table is missing"));
                }
                if matches!(mode, WriteMode::Append)
                    && (previous.schema != schema_json || previous.complete)
                {
                    return Err(error(
                        ErrorKind::Conflict,
                        "table is complete or schema differs",
                    ));
                }
            }
            Ok((pool, previous))
        })?;
        let (table_id, position) = if matches!(mode, WriteMode::Append) {
            let previous = previous.as_ref().unwrap();
            (previous.table_id.clone(), previous.position)
        } else {
            (Uuid::new_v4().to_string(), 0)
        };
        let token = SqliteRecoveryToken {
            database: self.database.clone(),
            table: self.table.clone(),
            table_id,
            publication_id: Uuid::new_v4().to_string(),
        };
        Ok(SqliteTableWriter {
            sink: self.clone(),
            runtime,
            pool,
            schema,
            schema_json,
            options,
            previous,
            mode,
            position,
            token,
            tx: None,
            closed: false,
            uncertain: false,
            #[cfg(test)]
            lose_commit_ack: false,
        })
    }
}

#[derive(Debug, PartialEq, Eq)]
struct State {
    table_id: String,
    revision: u64,
    position: u64,
    complete: bool,
    schema: String,
}

pub struct SqliteTableWriter {
    sink: SqliteTableSink,
    runtime: Runtime,
    pool: SqlitePool,
    schema: SchemaRef,
    schema_json: String,
    options: SqliteSinkOptions,
    previous: Option<State>,
    mode: WriteMode,
    position: u64,
    token: SqliteRecoveryToken,
    tx: Option<Transaction<'static, Sqlite>>,
    closed: bool,
    uncertain: bool,
    #[cfg(test)]
    lose_commit_ack: bool,
}

impl SqliteTableWriter {
    fn ready(&self) -> Result<()> {
        if self.uncertain {
            return Err(error(
                ErrorKind::UnknownOutcome,
                "resolve the pending publication first",
            ));
        }
        if self.closed {
            return Err(error(ErrorKind::Invalid, "writer is closed"));
        }
        Ok(())
    }

    fn begin(&mut self) -> Result<()> {
        self.ready()?;
        if self.tx.is_some() {
            return Ok(());
        }
        let tx = self.runtime.block_on(async {
            let mut tx = self
                .pool
                .begin_with("BEGIN IMMEDIATE")
                .await
                .map_err(db_error)?;
            let current = state(&mut *tx, &self.sink.table).await?;
            if current != self.previous {
                return Err(error(
                    ErrorKind::Conflict,
                    "table changed since this writer opened",
                ));
            }
            let table = quoted(&self.sink.table)?;
            if matches!(self.mode, WriteMode::Replace) {
                sqlx::query(AssertSqlSafe(format!("DROP TABLE {table}")))
                    .execute(&mut *tx)
                    .await
                    .map_err(db_error)?;
            }
            if !matches!(self.mode, WriteMode::Append) {
                let columns = self
                    .schema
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

    fn publish(&mut self, complete: bool) -> Result<SqlitePublicationReceipt> {
        self.begin()?;
        let revision = self.previous.as_ref().map_or(Ok(0), |s| {
            s.revision
                .checked_add(1)
                .ok_or_else(|| error(ErrorKind::Invalid, "revision overflow"))
        })?;
        let receipt = SqlitePublicationReceipt {
            recovery: self.token.clone(),
            revision,
            progress: self.position,
            complete,
        };
        let encoded = serde_json::to_string(&receipt)
            .map_err(|e| error(ErrorKind::Invalid, e.to_string()))?;
        let mut tx = self.tx.take().unwrap();
        let staged = self.runtime.block_on(async {
            sqlx::query("INSERT INTO __fsspec_sink_tables (name, table_id, revision, position, complete, schema_json) VALUES (?, ?, ?, ?, ?, ?) ON CONFLICT(name) DO UPDATE SET table_id=excluded.table_id, revision=excluded.revision, position=excluded.position, complete=excluded.complete, schema_json=excluded.schema_json")
                .bind(&self.sink.table).bind(&self.token.table_id).bind(to_i64(revision)?).bind(to_i64(self.position)?).bind(complete).bind(&self.schema_json)
                .execute(&mut *tx).await.map_err(db_error)?;
            sqlx::query("INSERT INTO __fsspec_sink_commits (id, receipt) VALUES (?, ?)").bind(&self.token.publication_id).bind(encoded)
                .execute(&mut *tx).await.map_err(db_error)?;
            Ok(())
        });
        if let Err(e) = staged {
            self.closed = true;
            let _ = self.runtime.block_on(tx.rollback());
            self.runtime.block_on(self.pool.close());
            return Err(e);
        }
        let outcome = self.runtime.block_on(tx.commit());
        #[cfg(test)]
        let outcome = if self.lose_commit_ack && outcome.is_ok() {
            Err(sqlx::Error::Protocol("lost commit acknowledgement".into()))
        } else {
            outcome
        };
        if let Err(e) = outcome {
            self.uncertain = true;
            self.runtime.block_on(self.pool.close());
            return Err(error(
                ErrorKind::UnknownOutcome,
                format!("SQLite commit outcome needs resolution: {e}"),
            ));
        }
        self.accept(&receipt);
        Ok(receipt)
    }

    fn accept(&mut self, receipt: &SqlitePublicationReceipt) {
        self.previous = Some(State {
            table_id: self.token.table_id.clone(),
            revision: receipt.revision,
            position: receipt.progress,
            complete: receipt.complete,
            schema: self.schema_json.clone(),
        });
        self.position = receipt.progress;
        self.mode = WriteMode::Append;
        self.closed = receipt.complete;
        self.uncertain = false;
        self.token.publication_id = Uuid::new_v4().to_string();
        if self.closed {
            self.runtime.block_on(self.pool.close());
        }
    }
}

impl DataWriter for SqliteTableWriter {
    type BatchReceipt = SqliteBatchReceipt;
    type PublicationReceipt = SqlitePublicationReceipt;
    type RecoveryToken = SqliteRecoveryToken;
    fn schema(&self) -> SchemaRef {
        Arc::clone(&self.schema)
    }
    fn progress_unit(&self) -> &str {
        "rows"
    }
    fn position(&self) -> u64 {
        self.position
    }
    fn recovery_token(&self) -> SqliteRecoveryToken {
        self.token.clone()
    }
    fn resolve(&mut self, _action: RecoveryAction) -> Result<SqlitePublicationReceipt> {
        if !self.uncertain {
            return Err(error(ErrorKind::Invalid, "no unresolved publication"));
        }
        let receipt = self.sink.resolve(&self.token)?;
        self.pool = self
            .runtime
            .block_on(connect(&self.sink.database, &self.options, false))?;
        self.accept(&receipt);
        Ok(receipt)
    }
    fn write_batch(
        &mut self,
        expected_position: u64,
        key: &str,
        batch: &RecordBatch,
    ) -> Result<SqliteBatchReceipt> {
        self.ready()?;
        if key.is_empty() || key.len() > 1024 {
            return Err(error(
                ErrorKind::Invalid,
                "retry key must contain 1 to 1024 bytes",
            ));
        }
        if batch.schema() != self.schema || batch.num_rows() == 0 {
            return Err(error(
                ErrorKind::Invalid,
                "batch must be nonempty with the writer's schema",
            ));
        }
        if batch.get_array_memory_size() > self.options.max_batch_bytes {
            return Err(error(ErrorKind::Invalid, "batch exceeds max_batch_bytes"));
        }
        let end = expected_position
            .checked_add(batch.num_rows() as u64)
            .filter(|n| *n <= i64::MAX as u64)
            .ok_or_else(|| error(ErrorKind::Invalid, "position overflow"))?;
        let receipt = SqliteBatchReceipt {
            key: key.to_owned(),
            start: expected_position,
            end,
            sha256: fingerprint(batch, expected_position)?,
        };
        self.begin()?;
        let tx = self.tx.as_mut().unwrap();
        let mut storage_failed = false;
        let mut mutation_started = false;
        let result = self.runtime.block_on(async {
            let old: Option<String> = sqlx::query_scalar(
                "SELECT receipt FROM __fsspec_sink_batches WHERE table_id=? AND key=?",
            )
            .bind(&self.token.table_id)
            .bind(key)
            .fetch_optional(&mut **tx)
            .await
            .map_err(|e| {
                storage_failed = true;
                db_error(e)
            })?;
            if let Some(old) = old {
                let old: SqliteBatchReceipt = serde_json::from_str(&old)
                    .map_err(|e| error(ErrorKind::Corrupt, e.to_string()))?;
                return if old == receipt {
                    Ok(old)
                } else {
                    Err(error(
                        ErrorKind::Conflict,
                        "retry key was used for a different batch or position",
                    ))
                };
            }
            if expected_position != self.position {
                return Err(error(
                    if expected_position > self.position {
                        ErrorKind::Gap
                    } else {
                        ErrorKind::Conflict
                    },
                    "expected position does not match writer position",
                ));
            }
            let table = quoted(&self.sink.table)?;
            let columns = self
                .schema
                .fields()
                .iter()
                .map(|f| quoted(f.name()))
                .collect::<Result<Vec<_>>>()?
                .join(",");
            let params = vec!["?"; batch.num_columns()].join(",");
            let sql = format!("INSERT INTO {table} ({columns}) VALUES ({params})");
            let encoded = serde_json::to_string(&receipt)
                .map_err(|e| error(ErrorKind::Invalid, e.to_string()))?;
            mutation_started = true;
            for row in 0..batch.num_rows() {
                let mut query = sqlx::query(AssertSqlSafe(sql.clone()));
                for array in batch.columns() {
                    query = bind_arrow_value(query, array.as_ref(), row)
                        .map_err(|e| error(ErrorKind::Invalid, e.to_string()))?;
                }
                query.execute(&mut **tx).await.map_err(|e| {
                    storage_failed = true;
                    db_error(e)
                })?;
            }
            sqlx::query(
                "INSERT INTO __fsspec_sink_batches (table_id, key, receipt) VALUES (?, ?, ?)",
            )
            .bind(&self.token.table_id)
            .bind(key)
            .bind(encoded)
            .execute(&mut **tx)
            .await
            .map_err(|e| {
                storage_failed = true;
                db_error(e)
            })?;
            self.position = end;
            Ok(receipt)
        });
        if result.is_err() && (storage_failed || mutation_started) {
            // SQLite may already have rolled back after I/O errors. Never reuse that transaction.
            self.closed = true;
            if let Some(tx) = self.tx.take() {
                let _ = self.runtime.block_on(tx.rollback());
            }
            self.runtime.block_on(self.pool.close());
        }
        result
    }
    fn flush(&mut self) -> Result<()> {
        self.ready()
    }
    fn commit(&mut self) -> Result<SqlitePublicationReceipt> {
        self.publish(false)
    }
    fn finish(&mut self) -> Result<SqlitePublicationReceipt> {
        self.publish(true)
    }
    fn abort(&mut self) -> Result<()> {
        if self.uncertain {
            return Err(error(
                ErrorKind::UnknownOutcome,
                "resolve the pending publication before aborting",
            ));
        }
        self.closed = true;
        let result = if let Some(tx) = self.tx.take() {
            self.runtime.block_on(tx.rollback()).map_err(db_error)
        } else {
            Ok(())
        };
        self.runtime.block_on(self.pool.close());
        result
    }
}
impl Drop for SqliteTableWriter {
    fn drop(&mut self) {
        if let Some(tx) = self.tx.take() {
            let _ = self.runtime.block_on(tx.rollback());
        }
        self.runtime.block_on(self.pool.close());
    }
}

fn runtime() -> Result<Runtime> {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .map_err(|e| error(ErrorKind::Unavailable, e.to_string()))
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
fn to_i64(n: u64) -> Result<i64> {
    i64::try_from(n).map_err(|_| error(ErrorKind::Invalid, "position or revision overflow"))
}
fn schema_json(schema: &SchemaRef) -> Result<String> {
    serde_json::to_value(schema.as_ref())
        .and_then(|v| serde_json::to_string(&v))
        .map_err(|e| error(ErrorKind::Invalid, e.to_string()))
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
fn fingerprint(batch: &RecordBatch, position: u64) -> Result<String> {
    let mut hash = Sha256::new();
    hash.update(b"fsspec-db/sqlite-batch/1\0");
    hash.update(position.to_le_bytes());
    hash.update((batch.num_rows() as u64).to_le_bytes());
    hash.update(schema_json(&batch.schema())?.as_bytes());
    for array in batch.columns() {
        for row in 0..batch.num_rows() {
            hash.update([u8::from(array.is_valid(row))]);
            if array.is_null(row) {
                continue;
            }
            macro_rules! scalar {
                ($ty:ty) => {
                    hash.update(
                        array
                            .as_any()
                            .downcast_ref::<$ty>()
                            .unwrap()
                            .value(row)
                            .to_le_bytes(),
                    )
                };
            }
            macro_rules! bytes {
                ($ty:ty) => {{
                    let value: &[u8] = array
                        .as_any()
                        .downcast_ref::<$ty>()
                        .unwrap()
                        .value(row)
                        .as_ref();
                    hash.update((value.len() as u64).to_le_bytes());
                    hash.update(value);
                }};
            }
            match array.data_type() {
                DataType::Boolean => hash.update([u8::from(
                    array
                        .as_any()
                        .downcast_ref::<BooleanArray>()
                        .unwrap()
                        .value(row),
                )]),
                DataType::Int8 => scalar!(Int8Array),
                DataType::Int16 => scalar!(Int16Array),
                DataType::Int32 => scalar!(Int32Array),
                DataType::Int64 => scalar!(Int64Array),
                DataType::UInt8 => scalar!(UInt8Array),
                DataType::UInt16 => scalar!(UInt16Array),
                DataType::UInt32 => scalar!(UInt32Array),
                DataType::UInt64 => {
                    if array
                        .as_any()
                        .downcast_ref::<UInt64Array>()
                        .unwrap()
                        .value(row)
                        > i64::MAX as u64
                    {
                        return Err(error(ErrorKind::Invalid, "UInt64 exceeds SQLite INTEGER"));
                    }
                    scalar!(UInt64Array);
                }
                DataType::Float32 => {
                    if !array
                        .as_any()
                        .downcast_ref::<Float32Array>()
                        .unwrap()
                        .value(row)
                        .is_finite()
                    {
                        return Err(error(ErrorKind::Invalid, "nonfinite float"));
                    }
                    scalar!(Float32Array);
                }
                DataType::Float64 => {
                    if !array
                        .as_any()
                        .downcast_ref::<Float64Array>()
                        .unwrap()
                        .value(row)
                        .is_finite()
                    {
                        return Err(error(ErrorKind::Invalid, "nonfinite float"));
                    }
                    scalar!(Float64Array);
                }
                DataType::Utf8 => bytes!(StringArray),
                DataType::LargeUtf8 => bytes!(LargeStringArray),
                DataType::Binary => bytes!(BinaryArray),
                DataType::LargeBinary => bytes!(LargeBinaryArray),
                _ => return Err(error(ErrorKind::NotSupported, "unsupported batch type")),
            }
        }
    }
    Ok(format!("{:x}", hash.finalize()))
}
fn error(kind: ErrorKind, message: impl Into<String>) -> OperationError {
    OperationError::Detailed {
        kind,
        message: message.into(),
        retry_safe: matches!(kind, ErrorKind::Unavailable | ErrorKind::Timeout),
    }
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

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn lost_commit_acknowledgement_resolves_and_writer_can_continue() {
        let dir = tempfile::tempdir().unwrap();
        let sink = SqliteTableSink::new(dir.path().join("data.db"), "events").unwrap();
        let batch =
            RecordBatch::try_from_iter([("id", Arc::new(Int64Array::from(vec![1])) as ArrayRef)])
                .unwrap();
        let mut w = sink
            .open_writer(batch.schema(), WriteMode::Create, Default::default())
            .unwrap();
        let token = w.recovery_token();
        let first = w.write_batch(0, "first", &batch).unwrap();
        w.lose_commit_ack = true;
        assert_eq!(w.commit().unwrap_err().kind(), ErrorKind::UnknownOutcome);
        assert_eq!(w.recovery_token(), token);
        assert_eq!(w.abort().unwrap_err().kind(), ErrorKind::UnknownOutcome);
        assert_eq!(
            w.write_batch(1, "next", &batch).unwrap_err().kind(),
            ErrorKind::UnknownOutcome
        );
        assert_eq!(w.resolve(RecoveryAction::Observe).unwrap().progress, 1);
        assert_eq!(w.write_batch(0, "first", &batch).unwrap(), first);
        w.write_batch(1, "next", &batch).unwrap();
        w.lose_commit_ack = false;
        assert!(w.finish().unwrap().complete);
    }
}
