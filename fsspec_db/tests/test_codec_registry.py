import sqlite3
from uuid import uuid4

import pyarrow as pa
import pytest
from fsspec_data import DEFAULT_REGISTRY, CodecCapabilities
from pyarrow import orc

from fsspec_db import AbstractDatabaseFileSystem, PyDatabaseFileSystem, SQLiteDatabaseFileSystem
from fsspec_db.tests.test_all import MockDatabase


class OrcCodec:
    def iter_batches(self, reader, *, schema=None, batch_size=1024, row_limit=None, byte_limit=None):
        table = orc.ORCFile(reader).read()
        return pa.RecordBatchReader.from_batches(table.schema, table.to_batches(max_chunksize=batch_size))

    def encode_batches_to(self, batches, output, *, schema):
        buffer = pa.BufferOutputStream()
        orc.write_table(pa.Table.from_batches(list(batches), schema=schema), buffer)
        output.write(buffer.getvalue().to_pybytes())


@pytest.fixture
def codec_name():
    name = "db-orc-" + uuid4().hex
    DEFAULT_REGISTRY.register(name, OrcCodec(), suffixes=[name, f"{name}.orc"], capabilities=CodecCapabilities(True, True, False))
    return name


@pytest.mark.parametrize("adapter", [AbstractDatabaseFileSystem, PyDatabaseFileSystem])
def test_custom_codec_reads_and_writes_through_database_adapters(adapter, codec_name):
    backend = MockDatabase()
    fs = adapter(backend)
    path = f"main/users.{codec_name}.orc"
    table = orc.ORCFile(pa.BufferReader(fs.cat_file(path))).read()
    assert table.to_pydict() == {"id": [1, 2], "name": ["ada", "grace"]}
    fs.pipe_file(path, DEFAULT_REGISTRY.get(codec_name).encode_batches(table.to_batches()))
    assert backend.queries[-1] == "insert:main.users:truncate:2"


def test_custom_codec_roundtrips_through_native_sqlite(tmp_path, codec_name):
    database = tmp_path / "custom.db"
    with sqlite3.connect(database) as connection:
        connection.execute("CREATE TABLE orders (value INTEGER)")
        connection.execute("INSERT INTO orders VALUES (7)")
    fs = SQLiteDatabaseFileSystem(database=str(database))
    path = f"main/orders.{codec_name}.orc"
    assert orc.ORCFile(pa.BufferReader(fs.cat_file(path))).read().to_pydict() == {"value": [7]}
    payload = DEFAULT_REGISTRY.get(codec_name).encode_batches([pa.record_batch({"value": [9, 11]})])
    fs.pipe_file(path, payload)
    with sqlite3.connect(database) as connection:
        assert connection.execute("SELECT value FROM orders").fetchall() == [(9,), (11,)]
