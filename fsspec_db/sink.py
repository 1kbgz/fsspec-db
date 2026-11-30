"""Positioned Arrow writes to file-backed, sink-managed SQLite tables."""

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
class SQLiteSinkOptions:
    max_batch_bytes: int = 8 * 1024 * 1024
    busy_timeout: float = 1.0


@dataclass(frozen=True)
class SQLiteRecoveryToken:
    database: str
    table: str
    table_id: str
    publication_id: str


@dataclass(frozen=True)
class SQLiteBatchReceipt:
    key: str
    start: int
    end: int
    sha256: str


@dataclass(frozen=True)
class SQLitePublicationReceipt:
    recovery: SQLiteRecoveryToken
    revision: int
    progress: int
    complete: bool


def _publication(value: str) -> SQLitePublicationReceipt:
    data = json.loads(value)
    data["recovery"] = SQLiteRecoveryToken(**data["recovery"])
    return SQLitePublicationReceipt(**data)


def _ipc(schema: pa.Schema, batch: pa.RecordBatch | None = None) -> bytes:
    output = pa.BufferOutputStream()
    with pa.ipc.new_stream(output, schema) as writer:
        if batch is not None:
            writer.write_batch(batch)
    return output.getvalue().to_pybytes()


class SQLiteTableSink:
    """A DataSink for one managed table in a SQLite file's main schema."""

    def __init__(self, database: str | os.PathLike[str], table: str):
        self._native = _native.RustSqliteSink(os.fspath(database), table)

    def open_writer(
        self,
        schema: pa.Schema,
        *,
        mode: Literal["create", "append", "replace"] = "create",
        options: SQLiteSinkOptions | Mapping[str, Any] | None = None,
    ) -> SQLiteTableWriter:
        if isinstance(options, Mapping):
            options = SQLiteSinkOptions(**options)
        options = options or SQLiteSinkOptions()
        native = self._native.open_writer(_ipc(schema), mode, options.max_batch_bytes, options.busy_timeout)
        return SQLiteTableWriter(native, schema, options)

    def resolve(self, token: SQLiteRecoveryToken) -> SQLitePublicationReceipt:
        """Read a durable commit marker; absence raises unknown_outcome."""
        return _publication(self._native.resolve(json.dumps(asdict(token))))


class SQLiteTableWriter:
    """A DataWriter; pending rows remain in one transaction until publication."""

    def __init__(self, native, schema: pa.Schema, options: SQLiteSinkOptions):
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
    def recovery_token(self) -> SQLiteRecoveryToken:
        return SQLiteRecoveryToken(**json.loads(self._native.recovery_token))

    def write_batch(self, batch: pa.RecordBatch, *, expected_position: int, key: str) -> SQLiteBatchReceipt:
        if batch.get_total_buffer_size() > self._options.max_batch_bytes:
            raise ValueError("batch exceeds max_batch_bytes")
        return SQLiteBatchReceipt(**json.loads(self._native.write_batch(_ipc(batch.schema, batch), expected_position, key)))

    def flush(self) -> None:
        self._native.flush()

    def commit(self) -> SQLitePublicationReceipt:
        return _publication(self._native.commit())

    def finish(self) -> SQLitePublicationReceipt:
        receipt = _publication(self._native.finish())
        self._closed = True
        return receipt

    def abort(self) -> None:
        self._native.abort()
        self._closed = True

    def close(self) -> None:
        self.abort()

    def resolve(self, *, retry: bool = False) -> SQLitePublicationReceipt:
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
