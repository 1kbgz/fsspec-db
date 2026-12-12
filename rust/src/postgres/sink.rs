//! Positioned writes to PostgreSQL using transactional COPY.
use std::str::FromStr;

use arrow::{
    array::RecordBatch,
    datatypes::{DataType, SchemaRef},
};
use fsspec_data::sink::{DataSink, WriteMode};
use fsspec_rs::{ErrorKind, OperationError};
use sqlx::{
    postgres::{PgConnectOptions, PgPoolOptions},
    AssertSqlSafe, PgConnection, PgPool, Postgres, Row, Transaction,
};
use tokio::runtime::Runtime;

use super::{batch_to_copy_csv, copy_in_sql};
use crate::sink::{
    error, runtime, to_i64, BatchReceipt, PublicationReceipt, RecoveryToken, Result, SinkOptions,
    State, Storage, TableWriter,
};
use crate::{quote_identifier, Dialect};

#[derive(Clone)]
pub struct PostgresTableSink {
    options: PgConnectOptions,
    schema: String,
    table: String,
    namespace: String,
    relation: String,
}

fn identifier(name: &str) -> Result<String> {
    if name.len() > 63 {
        return Err(error(
            ErrorKind::Invalid,
            "PostgreSQL identifiers must fit in 63 bytes",
        ));
    }
    quote_identifier(&Dialect::Postgres, name).map_err(|e| error(ErrorKind::Invalid, e.to_string()))
}

impl PostgresTableSink {
    /// Bind a connection URL and an existing schema. Names are case sensitive.
    pub fn new(dsn: &str, schema: &str, table: &str) -> Result<Self> {
        if schema.starts_with("pg_")
            || schema == "information_schema"
            || table.starts_with("__fsspec_")
        {
            return Err(error(ErrorKind::Invalid, "reserved schema or table name"));
        }
        let namespace = identifier(schema)?;
        let relation = format!("{namespace}.{}", identifier(table)?);
        let options = PgConnectOptions::from_str(dsn)
            .map_err(|_| error(ErrorKind::Invalid, "invalid PostgreSQL connection URL"))?;
        Ok(Self {
            options,
            schema: schema.into(),
            table: table.into(),
            namespace,
            relation,
        })
    }

    async fn connect(&self, options: &SinkOptions) -> Result<PgPool> {
        let millis = options.busy_timeout.as_millis().max(1);
        if millis > i32::MAX as u128 {
            return Err(error(
                ErrorKind::Invalid,
                "busy_timeout exceeds PostgreSQL lock_timeout range",
            ));
        }
        let settings = self.options.clone().options([
            ("lock_timeout", format!("{millis}ms")),
            ("synchronous_commit", "on".to_string()),
            ("standard_conforming_strings", "on".to_string()),
            ("search_path", "pg_catalog".to_string()),
        ]);
        PgPoolOptions::new()
            .max_connections(1)
            .connect_with(settings)
            .await
            .map_err(db_error)
    }

    async fn initialize(&self, pool: &PgPool) -> Result<()> {
        let ns = &self.namespace;
        let mut tx = pool.begin().await.map_err(db_error)?;
        // Concurrent CREATE TABLE IF NOT EXISTS can race on the catalog's unique index.
        lock(&mut tx, &format!("fsspec:init:{ns}")).await?;
        let ddl = format!(
            "CREATE TABLE IF NOT EXISTS {ns}.__fsspec_sink_tables (
                name text PRIMARY KEY, relation_id oid NOT NULL, table_id text NOT NULL,
                revision bigint NOT NULL, position bigint NOT NULL, complete boolean NOT NULL, schema_json text NOT NULL);
             CREATE TABLE IF NOT EXISTS {ns}.__fsspec_sink_batches (
                table_id text NOT NULL, key bytea NOT NULL, receipt text NOT NULL, PRIMARY KEY(table_id,key));
             CREATE TABLE IF NOT EXISTS {ns}.__fsspec_sink_commits (id text PRIMARY KEY, receipt text NOT NULL);"
        );
        sqlx::raw_sql(AssertSqlSafe(ddl))
            .execute(&mut *tx)
            .await
            .map_err(db_error)?;
        tx.commit().await.map_err(db_error)
    }

    async fn state(&self, conn: &mut PgConnection, mode: WriteMode) -> Result<Option<State>> {
        let sql = format!(
            "SELECT to_regclass($1)::oid IS NOT NULL AS present, relation_id = to_regclass($1)::oid AS same_relation,
                table_id, revision, position, complete, schema_json
             FROM (SELECT 1) AS anchor LEFT JOIN {}.__fsspec_sink_tables ON name = $2",
            self.namespace
        );
        let row = sqlx::query(AssertSqlSafe(sql))
            .bind(&self.relation)
            .bind(&self.table)
            .fetch_one(conn)
            .await
            .map_err(db_error)?;
        let present: bool = row.try_get("present").map_err(db_error)?;
        if present && matches!(mode, WriteMode::Create) {
            return Err(error(ErrorKind::AlreadyExists, "table already exists"));
        }
        let Some(table_id) = row
            .try_get::<Option<String>, _>("table_id")
            .map_err(db_error)?
        else {
            return Ok(None);
        };
        if !present || !row.try_get::<bool, _>("same_relation").map_err(db_error)? {
            return Err(error(
                ErrorKind::Corrupt,
                "managed relation was removed or replaced",
            ));
        }
        let progress = |key: &str| {
            let n: i64 = row.try_get(key).map_err(db_error)?;
            u64::try_from(n).map_err(|_| error(ErrorKind::Corrupt, "negative table progress"))
        };
        Ok(Some(State {
            table_id,
            revision: progress("revision")?,
            position: progress("position")?,
            complete: row.try_get("complete").map_err(db_error)?,
            schema: row.try_get("schema_json").map_err(db_error)?,
        }))
    }

    /// Read the committed marker using a fresh connection after a lost acknowledgment.
    pub fn resolve(&self, token: &RecoveryToken) -> Result<PublicationReceipt> {
        let rt = runtime()?;
        rt.block_on(async {
            let pool = self.connect(&SinkOptions::default()).await?;
            if token.table != self.relation || token.database != database(&pool).await? {
                return Err(error(
                    ErrorKind::Invalid,
                    "recovery token belongs to another destination",
                ));
            }
            let encoded: Option<String> = sqlx::query_scalar(AssertSqlSafe(format!(
                "SELECT receipt FROM {}.__fsspec_sink_commits WHERE id=$1",
                self.namespace
            )))
            .bind(&token.publication_id)
            .fetch_optional(&pool)
            .await
            .map_err(db_error)?;
            pool.close().await;
            let encoded = encoded.ok_or_else(|| {
                error(
                    ErrorKind::UnknownOutcome,
                    "no committed receipt for this publication",
                )
            })?;
            let receipt: PublicationReceipt = serde_json::from_str(&encoded)
                .map_err(|e| error(ErrorKind::Corrupt, e.to_string()))?;
            if receipt.recovery != *token {
                return Err(error(
                    ErrorKind::Invalid,
                    "recovery token does not match the stored publication",
                ));
            }
            Ok(receipt)
        })
    }
}

async fn database(pool: &PgPool) -> Result<String> {
    sqlx::query_scalar("SELECT current_database()::text")
        .fetch_one(pool)
        .await
        .map_err(db_error)
}

async fn lock(conn: &mut PgConnection, name: &str) -> Result<()> {
    sqlx::query("SELECT pg_advisory_xact_lock(hashtextextended($1, 0))")
        .bind(name)
        .execute(conn)
        .await
        .map_err(db_error)?;
    Ok(())
}

impl DataSink for PostgresTableSink {
    type Options = SinkOptions;
    type Writer = TableWriter;

    fn open_writer(
        &self,
        schema: SchemaRef,
        mode: WriteMode,
        options: SinkOptions,
    ) -> Result<TableWriter> {
        if options.max_batch_bytes == 0 || schema.fields().is_empty() {
            return Err(error(
                ErrorKind::Invalid,
                "expected a positive max_batch_bytes and at least one column",
            ));
        }
        let mut names = std::collections::HashSet::new();
        let mut columns = Vec::new();
        for field in schema.fields() {
            let name = identifier(field.name())?;
            if !names.insert(field.name()) {
                return Err(error(ErrorKind::Invalid, "column names must be unique"));
            }
            let ty = match field.data_type() {
                DataType::Boolean => "boolean",
                DataType::Int8 | DataType::Int16 | DataType::UInt8 => "smallint",
                DataType::Int32 | DataType::UInt16 => "integer",
                DataType::Int64 | DataType::UInt32 | DataType::UInt64 => "bigint",
                DataType::Float32 => "real",
                DataType::Float64 => "double precision",
                DataType::Utf8 | DataType::LargeUtf8 => "text",
                DataType::Binary | DataType::LargeBinary => "bytea",
                other => {
                    return Err(error(
                        ErrorKind::NotSupported,
                        format!("unsupported PostgreSQL sink type: {other}"),
                    ))
                }
            };
            let constraint = if field.is_nullable() { "" } else { " NOT NULL" };
            columns.push(format!("{name} {ty}{constraint}"));
        }
        let runtime = runtime()?;
        let pool = runtime.block_on(self.connect(&options))?;
        runtime.block_on(self.initialize(&pool))?;
        let database = runtime.block_on(database(&pool))?;
        let previous = runtime.block_on(async {
            let mut conn = pool.acquire().await.map_err(db_error)?;
            self.state(&mut conn, mode).await
        })?;
        let storage = PostgresStorage {
            sink: self.clone(),
            pool,
            runtime,
            options: options.clone(),
            tx: None,
            columns: columns.join(", "),
        };
        TableWriter::open(
            Box::new(storage),
            database,
            self.relation.clone(),
            schema,
            mode,
            options,
            previous,
        )
    }
}

struct PostgresStorage {
    sink: PostgresTableSink,
    pool: PgPool,
    runtime: Runtime,
    options: SinkOptions,
    tx: Option<Transaction<'static, Postgres>>,
    columns: String,
}

impl PostgresStorage {
    async fn prepare(
        &self,
        tx: &mut PgConnection,
        previous: Option<&State>,
        mode: WriteMode,
    ) -> Result<()> {
        let table = &self.sink.relation;
        lock(tx, table).await?;
        if previous.is_some() {
            sqlx::query(AssertSqlSafe(format!(
                "LOCK TABLE {table} IN SHARE ROW EXCLUSIVE MODE"
            )))
            .execute(&mut *tx)
            .await
            .map_err(db_error)?;
        }
        if self.sink.state(tx, mode).await?.as_ref() != previous {
            return Err(error(
                ErrorKind::Conflict,
                "table changed since this writer opened",
            ));
        }
        if matches!(mode, WriteMode::Replace) {
            sqlx::query(AssertSqlSafe(format!("DROP TABLE {table}")))
                .execute(&mut *tx)
                .await
                .map_err(db_error)?;
        }
        if !matches!(mode, WriteMode::Append) {
            sqlx::query(AssertSqlSafe(format!(
                "CREATE TABLE {table} ({})",
                self.columns
            )))
            .execute(&mut *tx)
            .await
            .map_err(db_error)?;
        }
        Ok(())
    }
}

impl Storage for PostgresStorage {
    fn begin(
        &mut self,
        previous: Option<&State>,
        mode: WriteMode,
        _schema: &SchemaRef,
    ) -> Result<()> {
        self.tx = Some(self.runtime.block_on(async {
            let mut tx = self
                .pool
                .begin_with("BEGIN ISOLATION LEVEL READ COMMITTED")
                .await
                .map_err(db_error)?;
            if let Err(err) = self.prepare(&mut tx, previous, mode).await {
                // The current-thread runtime stops polling as soon as begin returns.
                // Complete rollback here so an idle, stale writer retains no locks.
                let _ = tx.rollback().await;
                return Err(err);
            }
            Ok(tx)
        })?);
        Ok(())
    }

    fn batch(&mut self, table_id: &str, key: &str) -> Result<Option<String>> {
        self.runtime
            .block_on(
                sqlx::query_scalar(AssertSqlSafe(format!(
                    "SELECT receipt FROM {}.__fsspec_sink_batches WHERE table_id=$1 AND key=$2",
                    self.sink.namespace
                )))
                .bind(table_id)
                .bind(key.as_bytes())
                .fetch_optional(&mut **self.tx.as_mut().unwrap()),
            )
            .map_err(db_error)
    }

    fn insert(
        &mut self,
        table_id: &str,
        receipt: &BatchReceipt,
        batch: &RecordBatch,
    ) -> Result<()> {
        let tx = self.tx.as_mut().unwrap();
        let names = batch
            .schema()
            .fields()
            .iter()
            .map(|f| f.name().clone())
            .collect::<Vec<_>>();
        let sql = copy_in_sql(&self.sink.schema, &self.sink.table, &names)
            .map_err(|e| error(ErrorKind::Invalid, e.to_string()))?;
        let data =
            batch_to_copy_csv(batch).map_err(|e| error(ErrorKind::Invalid, e.to_string()))?;
        self.runtime.block_on(async {
            let mut copy = tx.copy_in_raw(&sql).await.map_err(db_error)?;
            if let Err(e) = copy.send(data).await {
                let _ = copy.abort("fsspec-db COPY input failed").await;
                return Err(db_error(e));
            }
            if copy.finish().await.map_err(db_error)? != batch.num_rows() as u64 {
                return Err(error(
                    ErrorKind::Conflict,
                    "COPY row count differs from input",
                ));
            }
            let encoded = serde_json::to_string(receipt)
                .map_err(|e| error(ErrorKind::Invalid, e.to_string()))?;
            sqlx::query(AssertSqlSafe(format!(
                "INSERT INTO {}.__fsspec_sink_batches (table_id,key,receipt) VALUES ($1,$2,$3)",
                self.sink.namespace
            )))
            .bind(table_id)
            .bind(receipt.key.as_bytes())
            .bind(encoded)
            .execute(&mut **tx)
            .await
            .map_err(db_error)?;
            Ok(())
        })
    }

    fn stage(&mut self, receipt: &PublicationReceipt, schema: &str) -> Result<()> {
        let tx = self.tx.as_mut().unwrap();
        let ns = &self.sink.namespace;
        self.runtime.block_on(async {
            let sql = format!(
                "INSERT INTO {ns}.__fsspec_sink_tables (name,relation_id,table_id,revision,position,complete,schema_json)
                 VALUES ($1,to_regclass($2)::oid,$3,$4,$5,$6,$7) ON CONFLICT(name) DO UPDATE SET
                 relation_id=excluded.relation_id, table_id=excluded.table_id, revision=excluded.revision,
                 position=excluded.position, complete=excluded.complete, schema_json=excluded.schema_json");
            sqlx::query(AssertSqlSafe(sql))
                .bind(&self.sink.table)
                .bind(&self.sink.relation)
                .bind(&receipt.recovery.table_id)
                .bind(to_i64(receipt.revision)?)
                .bind(to_i64(receipt.progress)?)
                .bind(receipt.complete)
                .bind(schema)
                .execute(&mut **tx)
                .await
                .map_err(db_error)?;
            let encoded = serde_json::to_string(receipt).map_err(|e| error(ErrorKind::Invalid, e.to_string()))?;
            let marker = format!("INSERT INTO {ns}.__fsspec_sink_commits (id,receipt) VALUES ($1,$2)");
            sqlx::query(AssertSqlSafe(marker))
                .bind(&receipt.recovery.publication_id)
                .bind(encoded)
                .execute(&mut **tx)
                .await
                .map_err(db_error)?;
            Ok(())
        })
    }

    fn commit(&mut self) -> Result<()> {
        self.runtime
            .block_on(self.tx.take().unwrap().commit())
            .map_err(|err| match err {
                sqlx::Error::Database(ref db)
                    if db.code().is_some_and(|code| {
                        code.starts_with("23")
                            || matches!(code.as_ref(), "40001" | "40P01" | "55P03")
                    }) =>
                {
                    db_error(err)
                }
                _ => error(ErrorKind::UnknownOutcome, err.to_string()),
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

    fn resolve(&mut self, token: &RecoveryToken) -> Result<PublicationReceipt> {
        let receipt = self.sink.resolve(token)?;
        self.pool = self.runtime.block_on(self.sink.connect(&self.options))?;
        Ok(receipt)
    }
}

fn db_error(e: sqlx::Error) -> OperationError {
    let kind = match &e {
        sqlx::Error::Database(db) => match db.code().as_deref() {
            Some("55P03" | "40P01" | "40001") => ErrorKind::Unavailable,
            Some("57014") => ErrorKind::Timeout,
            Some("42501" | "28000" | "28P01") => ErrorKind::PermissionDenied,
            Some("42P01" | "3F000" | "3D000") => ErrorKind::NotFound,
            Some("42P07") => ErrorKind::AlreadyExists,
            Some(code) if code.starts_with("23") => ErrorKind::Conflict,
            Some(code) if code.starts_with("22") => ErrorKind::Invalid,
            _ => ErrorKind::Io,
        },
        sqlx::Error::PoolTimedOut => ErrorKind::Timeout,
        sqlx::Error::Io(_) => ErrorKind::Unavailable,
        _ => ErrorKind::Io,
    };
    error(kind, e.to_string())
}
