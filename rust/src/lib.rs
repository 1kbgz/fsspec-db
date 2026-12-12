pub mod codec;
pub mod database;
pub mod dialect;
pub use dialect::{
    register_dialect, DialectDiscovery, DialectRegistry, RegisteredDialect, SqlDialect,
    DEFAULT_DIALECTS,
};
pub mod error;
pub mod file;
pub mod fs;
pub mod mysql;
pub mod path;
pub mod postgres;
mod records;
pub mod registry;
mod sink;
pub mod sql;
pub mod sqlite;
pub mod stream;
pub mod types;

pub use codec::{
    arrow_to_csv, arrow_to_ipc, arrow_to_jsonl, arrow_to_parquet, csv_to_arrow, format_reader,
    ipc_to_arrow, jsonl_to_arrow, parquet_to_arrow, rows_to_arrow,
};
pub use database::{
    ArrowExtraction, Database, DbPoolOptions, DbValue, InsertMode, RecordBatchStream,
};
pub use error::{DbError, Result};
pub use fs::{DatabaseFs, IntrospectionCacheOptions};
pub use fsspec_rs::{FileInfo, FileSystem, FileType, FsError, FsFile, OpenMode};
pub use mysql::MySqlDatabase;
pub use path::{DataFormat, DbFacet, DbPath, DbPathKind};
pub use postgres::sink::PostgresTableSink;
pub use postgres::PostgresDatabase;
pub use registry::{factories, register, DatabaseFsFactory};
pub use sink::{
    BatchReceipt as PostgresBatchReceipt, PublicationReceipt as PostgresPublicationReceipt,
    RecoveryToken as PostgresRecoveryToken, SinkOptions as PostgresSinkOptions,
    TableWriter as PostgresTableWriter,
};
pub use sql::{insert_sql, quote_identifier, select_sql, SelectOptions};
pub use sqlite::sink::{
    SqliteBatchReceipt, SqlitePublicationReceipt, SqliteRecoveryToken, SqliteSinkOptions,
    SqliteTableSink, SqliteTableWriter,
};
pub use sqlite::SqliteDatabase;
pub use types::{
    ColumnInfo, ConstraintInfo, ConstraintKind, Dialect, IndexInfo, RelationInfo, RelationKind,
    SchemaInfo,
};
