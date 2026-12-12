from importlib import import_module

# The extension links libfsspec from the fsspec_rs package, which puts its lib/ on the DLL path.
import fsspec_rs

from .dialects import DEFAULT_DIALECTS, DialectRegistry, SqlDialect, register_dialect
from .duckdb import DuckDBDatabase, DuckDBDatabaseFileSystem
from .mysql import MySQLDatabaseFileSystem
from .odbc import OdbcDatabase, OdbcDatabaseFileSystem
from .postgres import PostgresDatabaseFileSystem
from .python import PyDatabaseFileSystem
from .sink import (
    PostgresBatchReceipt,
    PostgresPublicationReceipt,
    PostgresRecoveryToken,
    PostgresSinkOptions,
    PostgresTableSink,
    PostgresTableWriter,
    SQLiteBatchReceipt,
    SQLitePublicationReceipt,
    SQLiteRecoveryToken,
    SQLiteSinkOptions,
    SQLiteTableSink,
    SQLiteTableWriter,
)
from .spec import (
    AbstractDatabase,
    AbstractDatabaseFileSystem,
    ColumnInfo,
    ConstraintInfo,
    DBFile,
    IndexInfo,
    RelationInfo,
    SchemaInfo,
)
from .sqlalchemy import SQLAlchemyDatabase, SQLAlchemyDatabaseFileSystem
from .sqlite import SQLiteDatabaseFileSystem

linked_to_libfsspec = import_module(".fsspec_db", __package__).linked_to_libfsspec

__version__ = "0.8.0"

__all__ = [
    "DEFAULT_DIALECTS",
    "AbstractDatabase",
    "AbstractDatabaseFileSystem",
    "ColumnInfo",
    "ConstraintInfo",
    "DBFile",
    "DialectRegistry",
    "DuckDBDatabase",
    "DuckDBDatabaseFileSystem",
    "IndexInfo",
    "MySQLDatabaseFileSystem",
    "OdbcDatabase",
    "OdbcDatabaseFileSystem",
    "PostgresBatchReceipt",
    "PostgresDatabaseFileSystem",
    "PostgresPublicationReceipt",
    "PostgresRecoveryToken",
    "PostgresSinkOptions",
    "PostgresTableSink",
    "PostgresTableWriter",
    "PyDatabaseFileSystem",
    "RelationInfo",
    "SQLAlchemyDatabase",
    "SQLAlchemyDatabaseFileSystem",
    "SQLiteBatchReceipt",
    "SQLiteDatabaseFileSystem",
    "SQLitePublicationReceipt",
    "SQLiteRecoveryToken",
    "SQLiteSinkOptions",
    "SQLiteTableSink",
    "SQLiteTableWriter",
    "SchemaInfo",
    "SqlDialect",
    "__version__",
    "linked_to_libfsspec",
    "register_dialect",
]
