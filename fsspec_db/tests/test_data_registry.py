import sqlite3

import pyarrow as pa
import pytest

from fsspec_db.data_registry import open_sqlite_sink, open_sqlite_source


def test_url_sink_create_and_source_read(tmp_path):
    database = tmp_path / "app.db"
    url = f"db+sqlite://{database}/main/orders"
    sink = open_sqlite_sink(url, {})
    batch = pa.record_batch({"value": [1, 2]})
    with sink.open_writer(batch.schema, options={"max_batch_bytes": 1024}) as writer:
        first = writer.write_batch(batch, expected_position=0, key="first")
        assert writer.write_batch(batch, expected_position=0, key="first") == first
    source, path = open_sqlite_source(url, {"skip_instance_cache": True})
    assert source.scan(path).read_all().to_pydict() == {"value": [1, 2]}
    with sqlite3.connect(database) as connection:
        assert connection.execute("SELECT COUNT(*) FROM orders").fetchone() == (2,)


def test_sink_rejects_ambiguous_paths_and_options_before_create(tmp_path):
    database = tmp_path / "app.db"
    for path in ["main", "other/orders", "main/orders.parquet", "main/orders?limit=1"]:
        with pytest.raises(ValueError):
            open_sqlite_sink(f"db+sqlite://{database}/{path}", {})
    with pytest.raises(ValueError, match="conflicts"):
        open_sqlite_sink(f"db+sqlite://{database}/main/orders", {"database": "other.db"})
    with pytest.raises(ValueError, match="unknown"):
        open_sqlite_sink(f"db+sqlite://{database}/main/orders", {"misspelled": True})
    assert not database.exists()


def test_postgres_sink_rejects_ambiguous_destinations():
    from fsspec_db import PostgresTableSink
    from fsspec_db.data_registry import open_postgres_sink

    for path in ["public", "public/a/b", "public/a.parquet", "public/a?limit=1", "public/a#other", "public/__fsspec_sink_tables"]:
        with pytest.raises(ValueError):
            open_postgres_sink(f"db+postgres://localhost/app/{path}", {})
    with pytest.raises(ValueError, match="database/schema/table"):
        open_postgres_sink("db+postgres://localhost//public/a", {})
    with pytest.raises(ValueError, match="unknown"):
        open_postgres_sink("db+postgres://localhost/app/public/a", {"ignored": 1})
    with pytest.raises(ValueError, match="63 bytes"):
        PostgresTableSink("postgresql://localhost/app", "public", "é" * 32)
