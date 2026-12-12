"""Positioned Arrow writes to sink-managed SQLite and PostgreSQL tables."""

from __future__ import annotations

import json
import os
from collections.abc import Mapping
from dataclasses import asdict, dataclass
from importlib import import_module
from typing import Any, Literal, Self

import pyarrow as pa

_native = import_module(".fsspec_db", __package__)


@dataclass(frozen=True)
class DatabaseSinkOptions:
    max_batch_bytes: int = 8 * 1024 * 1024
    busy_timeout: float = 1.0


@dataclass(frozen=True)
class DatabaseRecoveryToken:
    database: str
    table: str
    table_id: str
    publication_id: str


@dataclass(frozen=True)
class DatabaseBatchReceipt:
    key: str
    start: int
    end: int
    sha256: str


@dataclass(frozen=True)
class DatabasePublicationReceipt:
    recovery: DatabaseRecoveryToken
    revision: int
    progress: int
    complete: bool


def _publication(value: str) -> DatabasePublicationReceipt:
    data = json.loads(value)
    data["recovery"] = DatabaseRecoveryToken(**data["recovery"])
    return DatabasePublicationReceipt(**data)


def _ipc(schema: pa.Schema, batch: pa.RecordBatch | None = None) -> bytes:
    output = pa.BufferOutputStream()
    with pa.ipc.new_stream(output, schema) as writer:
        if batch is not None:
            writer.write_batch(batch)
    return output.getvalue().to_pybytes()


class _TableSink:
    _native: Any

    def open_writer(
        self,
        schema: pa.Schema,
        *,
        mode: Literal["create", "append", "replace"] = "create",
        options: DatabaseSinkOptions | Mapping[str, Any] | None = None,
    ) -> DatabaseTableWriter:
        if isinstance(options, Mapping):
            options = DatabaseSinkOptions(**options)
        options = options or DatabaseSinkOptions()
        native = self._native.open_writer(_ipc(schema), mode, options.max_batch_bytes, options.busy_timeout)
        return DatabaseTableWriter(native, schema, options)

    def resolve(self, token: DatabaseRecoveryToken) -> DatabasePublicationReceipt:
        """Read a durable commit marker; absence raises unknown_outcome."""
        return _publication(self._native.resolve(json.dumps(asdict(token))))


class SQLiteTableSink(_TableSink):
    """A DataSink for one managed table in a SQLite file's main schema."""

    def __init__(self, database: str | os.PathLike[str], table: str):
        self._native = _native.RustSqliteSink(os.fspath(database), table)


class PostgresTableSink(_TableSink):
    """A DataSink for a managed table in an existing PostgreSQL schema."""

    def __init__(self, dsn: str, schema: str, table: str):
        self._native = _native.RustPostgresSink(dsn, schema, table)


class DatabaseTableWriter:
    """A DataWriter; pending rows remain in one transaction until publication."""

    def __init__(self, native, schema: pa.Schema, options: DatabaseSinkOptions):
        self._native = native
        self._schema = schema
        self._options = options
        self._closed = False

    @property
    def schema(self) -> pa.Schema:
        return self._schema

    @property
    def progress_unit(self) -> str:
        return "rows"

    @property
    def position(self) -> int:
        return self._native.position

    @property
    def recovery_token(self) -> DatabaseRecoveryToken:
        return DatabaseRecoveryToken(**json.loads(self._native.recovery_token))

    def write_batch(self, batch: pa.RecordBatch, *, expected_position: int, key: str) -> DatabaseBatchReceipt:
        if batch.get_total_buffer_size() > self._options.max_batch_bytes:
            raise ValueError("batch exceeds max_batch_bytes")
        return DatabaseBatchReceipt(**json.loads(self._native.write_batch(_ipc(batch.schema, batch), expected_position, key)))

    def flush(self) -> None:
        self._native.flush()

    def commit(self) -> DatabasePublicationReceipt:
        return _publication(self._native.commit())

    def finish(self) -> DatabasePublicationReceipt:
        receipt = _publication(self._native.finish())
        self._closed = True
        return receipt

    def abort(self) -> None:
        self._native.abort()
        self._closed = True

    def close(self) -> None:
        self.abort()

    def resolve(self, *, retry: bool = False) -> DatabasePublicationReceipt:
        receipt = _publication(self._native.resolve(retry))
        self._closed = receipt.complete
        return receipt

    def __enter__(self) -> Self:
        return self

    def __exit__(self, exc_type, exc_value, traceback) -> None:
        if exc_type is not None:
            self.abort()
        elif not self._closed:
            self.commit()
            self.close()


SQLiteSinkOptions = PostgresSinkOptions = DatabaseSinkOptions
SQLiteBatchReceipt = PostgresBatchReceipt = DatabaseBatchReceipt
SQLiteRecoveryToken = PostgresRecoveryToken = DatabaseRecoveryToken
SQLitePublicationReceipt = PostgresPublicationReceipt = DatabasePublicationReceipt
SQLiteTableWriter = PostgresTableWriter = DatabaseTableWriter
