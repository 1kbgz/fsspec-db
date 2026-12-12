//! Position checks, retry receipts and publication lifecycle for database sinks.
use std::{sync::Arc, time::Duration};

use arrow::{
    array::*,
    datatypes::{DataType, SchemaRef},
};
use fsspec_data::sink::{DataWriter, RecoveryAction, WriteMode};
use fsspec_rs::{ErrorKind, OperationError};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use tokio::runtime::Runtime;
use uuid::Uuid;

pub(crate) type Result<T> = std::result::Result<T, OperationError>;

#[derive(Clone, Debug)]
pub struct SinkOptions {
    pub max_batch_bytes: usize,
    pub busy_timeout: Duration,
}
impl Default for SinkOptions {
    fn default() -> Self {
        Self {
            max_batch_bytes: 8 * 1024 * 1024,
            busy_timeout: Duration::from_secs(1),
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct RecoveryToken {
    pub database: String,
    pub table: String,
    pub table_id: String,
    pub publication_id: String,
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct BatchReceipt {
    pub key: String,
    pub start: u64,
    pub end: u64,
    pub sha256: String,
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct PublicationReceipt {
    pub recovery: RecoveryToken,
    pub revision: u64,
    pub progress: u64,
    pub complete: bool,
}

#[derive(Debug, PartialEq, Eq)]
pub(crate) struct State {
    pub table_id: String,
    pub revision: u64,
    pub position: u64,
    pub complete: bool,
    pub schema: String,
}

pub(crate) trait Storage: Send {
    fn begin(
        &mut self,
        previous: Option<&State>,
        mode: WriteMode,
        schema: &SchemaRef,
    ) -> Result<()>;
    fn batch(&mut self, table_id: &str, key: &str) -> Result<Option<String>>;
    fn insert(&mut self, table_id: &str, receipt: &BatchReceipt, batch: &RecordBatch)
        -> Result<()>;
    fn stage(&mut self, receipt: &PublicationReceipt, schema: &str) -> Result<()>;
    fn commit(&mut self) -> Result<()>;
    fn close(&mut self) -> Result<()>;
    fn resolve(&mut self, token: &RecoveryToken) -> Result<PublicationReceipt>;
}

pub struct TableWriter {
    storage: Box<dyn Storage>,
    schema: SchemaRef,
    schema_json: String,
    options: SinkOptions,
    previous: Option<State>,
    mode: WriteMode,
    position: u64,
    token: RecoveryToken,
    active: bool,
    closed: bool,
    uncertain: bool,
    #[cfg(test)]
    lose_commit_ack: bool,
}

impl TableWriter {
    pub(crate) fn open(
        storage: Box<dyn Storage>,
        database: String,
        table: String,
        schema: SchemaRef,
        mode: WriteMode,
        options: SinkOptions,
        previous: Option<State>,
    ) -> Result<Self> {
        let schema_json = schema_json(&schema)?;
        if !matches!(mode, WriteMode::Create) && previous.is_none() {
            return Err(error(
                ErrorKind::NotFound,
                "table is not managed by this sink",
            ));
        }
        if let Some(state) = &previous {
            if matches!(mode, WriteMode::Append) && (state.schema != schema_json || state.complete)
            {
                return Err(error(
                    ErrorKind::Conflict,
                    "table is complete or schema differs",
                ));
            }
        }
        let (table_id, position) = if matches!(mode, WriteMode::Append) {
            let previous = previous.as_ref().unwrap();
            (previous.table_id.clone(), previous.position)
        } else {
            (Uuid::new_v4().to_string(), 0)
        };
        let token = RecoveryToken {
            database,
            table,
            table_id,
            publication_id: Uuid::new_v4().to_string(),
        };
        Ok(TableWriter {
            storage,
            schema,
            schema_json,
            options,
            previous,
            mode,
            position,
            token,
            active: false,
            closed: false,
            uncertain: false,
            #[cfg(test)]
            lose_commit_ack: false,
        })
    }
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
        if !self.active {
            self.storage
                .begin(self.previous.as_ref(), self.mode, &self.schema)?;
            self.active = true;
        }
        Ok(())
    }

    fn publish(&mut self, complete: bool) -> Result<PublicationReceipt> {
        self.begin()?;
        let revision = self.previous.as_ref().map_or(Ok(0), |s| {
            s.revision
                .checked_add(1)
                .ok_or_else(|| error(ErrorKind::Invalid, "revision overflow"))
        })?;
        let receipt = PublicationReceipt {
            recovery: self.token.clone(),
            revision,
            progress: self.position,
            complete,
        };
        if let Err(err) = self.storage.stage(&receipt, &self.schema_json) {
            let _ = self.abort();
            return Err(err);
        }
        self.active = false;
        let outcome = self.storage.commit();
        #[cfg(test)]
        let outcome = if self.lose_commit_ack && outcome.is_ok() {
            Err(error(
                ErrorKind::UnknownOutcome,
                "lost commit acknowledgement",
            ))
        } else {
            outcome
        };
        if let Err(e) = outcome {
            self.uncertain = e.kind() == ErrorKind::UnknownOutcome;
            self.closed = !self.uncertain;
            let _ = self.storage.close();
            return Err(e);
        }
        self.accept(&receipt);
        Ok(receipt)
    }

    fn accept(&mut self, receipt: &PublicationReceipt) {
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
            let _ = self.storage.close();
        }
    }
}

impl DataWriter for TableWriter {
    type BatchReceipt = BatchReceipt;
    type PublicationReceipt = PublicationReceipt;
    type RecoveryToken = RecoveryToken;
    fn schema(&self) -> SchemaRef {
        Arc::clone(&self.schema)
    }
    fn progress_unit(&self) -> &str {
        "rows"
    }
    fn position(&self) -> u64 {
        self.position
    }
    fn recovery_token(&self) -> RecoveryToken {
        self.token.clone()
    }
    fn resolve(&mut self, _action: RecoveryAction) -> Result<PublicationReceipt> {
        if !self.uncertain {
            return Err(error(ErrorKind::Invalid, "no unresolved publication"));
        }
        let receipt = self.storage.resolve(&self.token)?;
        self.accept(&receipt);
        Ok(receipt)
    }
    fn write_batch(
        &mut self,
        expected_position: u64,
        key: &str,
        batch: &RecordBatch,
    ) -> Result<BatchReceipt> {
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
        let receipt = BatchReceipt {
            key: key.to_owned(),
            start: expected_position,
            end,
            sha256: fingerprint(batch, expected_position)?,
        };
        self.begin()?;
        let old = match self.storage.batch(&self.token.table_id, key) {
            Ok(old) => old,
            Err(err) => {
                let _ = self.abort();
                return Err(err);
            }
        };
        if let Some(old) = old {
            let old: BatchReceipt =
                serde_json::from_str(&old).map_err(|e| error(ErrorKind::Corrupt, e.to_string()))?;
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
        if let Err(err) = self.storage.insert(&self.token.table_id, &receipt, batch) {
            let _ = self.abort();
            return Err(err);
        }
        self.position = end;
        Ok(receipt)
    }
    fn flush(&mut self) -> Result<()> {
        self.ready()
    }
    fn commit(&mut self) -> Result<PublicationReceipt> {
        self.publish(false)
    }
    fn finish(&mut self) -> Result<PublicationReceipt> {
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
        self.storage.close()
    }
}

impl Drop for TableWriter {
    fn drop(&mut self) {
        let _ = self.storage.close();
    }
}

pub(crate) fn runtime() -> Result<Runtime> {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .map_err(|e| error(ErrorKind::Unavailable, e.to_string()))
}
pub(crate) fn to_i64(n: u64) -> Result<i64> {
    i64::try_from(n).map_err(|_| error(ErrorKind::Invalid, "position or revision overflow"))
}
fn schema_json(schema: &SchemaRef) -> Result<String> {
    serde_json::to_value(schema.as_ref())
        .and_then(|v| serde_json::to_string(&v))
        .map_err(|e| error(ErrorKind::Invalid, e.to_string()))
}
fn fingerprint(batch: &RecordBatch, position: u64) -> Result<String> {
    let mut hash = Sha256::new();
    // Keep the original domain so SQLite receipts survive upgrades.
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
                        return Err(error(
                            ErrorKind::Invalid,
                            "UInt64 exceeds signed 64-bit range",
                        ));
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
pub(crate) fn error(kind: ErrorKind, message: impl Into<String>) -> OperationError {
    OperationError::Detailed {
        kind,
        message: message.into(),
        retry_safe: matches!(kind, ErrorKind::Unavailable | ErrorKind::Timeout),
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    use crate::SqliteTableSink;
    use fsspec_data::sink::DataSink;
    #[test]
    fn lost_commit_acknowledgement_resolves_and_writer_can_continue() {
        let dir = tempfile::tempdir().unwrap();
        let sink = SqliteTableSink::new(dir.path().join("data.db"), "events").unwrap();
        check_recovery(&sink);
    }

    #[test]
    fn postgres_lost_commit_acknowledgement() {
        let Ok(url) = std::env::var("FSSPEC_DB_POSTGRES_URL") else {
            return;
        };
        let name = format!("recovery_{}", Uuid::new_v4().simple());
        let sink = crate::PostgresTableSink::new(&url, "public", &name).unwrap();
        check_recovery(&sink);
        use crate::Database;
        crate::PostgresDatabase::connect(&url)
            .unwrap()
            .execute(&format!("DROP TABLE public.{name}"), &[])
            .unwrap();
    }

    fn check_recovery(sink: &impl DataSink<Options = SinkOptions, Writer = TableWriter>) {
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
