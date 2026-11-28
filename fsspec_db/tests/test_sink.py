import gc
import json
import os
import sqlite3
import subprocess
import sys
from dataclasses import asdict

import pyarrow as pa
import pytest
from fsspec_data import DataSink, DataWriter

from fsspec_db import SQLiteRecoveryToken, SQLiteSinkOptions, SQLiteTableSink


def rows(path):
    with sqlite3.connect(path) as conn:
        return conn.execute("SELECT * FROM events").fetchall()


def test_sink_contract_commit_finish_and_restart(tmp_path):
    path = tmp_path / "sink.db"
    sink = SQLiteTableSink(path, "events")
    batch = pa.record_batch({"value": [1, 2]})
    assert isinstance(sink, DataSink)
    with sink.open_writer(batch.schema) as writer:
        assert isinstance(writer, DataWriter)
        assert writer.schema == batch.schema
        assert writer.progress_unit == "rows"
        token = writer.recovery_token
        first = writer.write_batch(batch, expected_position=0, key="first")
        assert writer.write_batch(batch, expected_position=0, key="first") == first
        receipt = writer.commit()
        assert receipt.progress == 2 and not receipt.complete
        assert sink.resolve(SQLiteRecoveryToken(**json.loads(json.dumps(asdict(token))))) == receipt
        assert writer.recovery_token != token
        writer.write_batch(batch, expected_position=2, key="pending")
        writer.close()
    assert rows(path) == [(1,), (2,)]
    with SQLiteTableSink(path, "EVENTS").open_writer(batch.schema, mode="append") as resumed:
        assert resumed.write_batch(batch, expected_position=0, key="first") == first
        resumed.write_batch(batch, expected_position=2, key="last")
        assert resumed.finish().complete
    assert rows(path) == [(1,), (2,), (1,), (2,)]
    with pytest.raises(OSError) as exc:
        sink.open_writer(batch.schema, mode="append")
    assert exc.value.kind == "conflict"
    assert not exc.value.retry_safe


def test_errors_and_limits_do_not_publish_partial_work(tmp_path):
    path = tmp_path / "sink.db"
    sink = SQLiteTableSink(path, "events")
    batch = pa.record_batch({"value": [1, 2]})
    with sink.open_writer(batch.schema) as writer:
        for position, key, kind in [(1, "gap", "gap")]:
            with pytest.raises(OSError) as exc:
                writer.write_batch(batch, expected_position=position, key=key)
            assert exc.value.kind == kind
        writer.write_batch(batch, expected_position=0, key="first")
        with pytest.raises(OSError) as exc:
            writer.write_batch(pa.record_batch({"value": [3, 4]}), expected_position=0, key="first")
        assert exc.value.kind == "conflict"
        with pytest.raises(ValueError, match="no unresolved"):
            writer.resolve()
    with sink.open_writer(batch.schema, mode="append", options=SQLiteSinkOptions(max_batch_bytes=1)) as writer:
        with pytest.raises(ValueError, match="max_batch_bytes"):
            writer.write_batch(batch, expected_position=2, key="limit")
        writer.close()
    assert rows(path) == [(1,), (2,)]


def test_exception_drop_and_replace_roll_back(tmp_path):
    path = tmp_path / "sink.db"
    sink = SQLiteTableSink(path, "events")
    batch = pa.record_batch({"value": [1, 2]})
    with pytest.raises(RuntimeError), sink.open_writer(batch.schema) as writer:
        writer.write_batch(batch, expected_position=0, key="first")
        raise RuntimeError("abort")
    with sink.open_writer(batch.schema) as writer:
        writer.write_batch(batch, expected_position=0, key="first")
    writer = sink.open_writer(batch.schema, mode="replace")
    writer.write_batch(batch.slice(0, 1), expected_position=0, key="replacement")
    del writer
    gc.collect()
    assert rows(path) == [(1,), (2,)]
    with sink.open_writer(batch.schema, mode="replace") as writer:
        writer.write_batch(batch.slice(0, 1), expected_position=0, key="first")
        writer.finish()
    assert rows(path) == [(1,)]


def test_competing_writer_is_busy_then_stale(tmp_path):
    path = tmp_path / "sink.db"
    sink = SQLiteTableSink(path, "events")
    batch = pa.record_batch({"value": [1, 2]})
    with sink.open_writer(batch.schema):
        pass
    options = SQLiteSinkOptions(busy_timeout=0)
    a = sink.open_writer(batch.schema, mode="append", options=options)
    b = sink.open_writer(batch.schema, mode="append", options=options)
    try:
        a.write_batch(batch, expected_position=0, key="a")
        with pytest.raises(OSError) as exc:
            b.write_batch(batch, expected_position=0, key="b")
        assert exc.value.kind == "unavailable" and exc.value.retry_safe
        a.commit()
        with pytest.raises(OSError) as exc:
            b.write_batch(batch, expected_position=0, key="b")
        assert exc.value.kind == "conflict"
    finally:
        a.close()
        b.close()
    assert rows(path) == [(1,), (2,)]


@pytest.mark.parametrize("commit", [False, True])
def test_process_exit_and_publication_recovery(tmp_path, commit):
    path = tmp_path / "sink.db"
    token_path = tmp_path / "token.json"
    code = """
import json, os, sys
from dataclasses import asdict
from pathlib import Path
import pyarrow as pa
from fsspec_db import SQLiteTableSink
batch = pa.record_batch({'value': [1, 2]})
writer = SQLiteTableSink(sys.argv[1], 'events').open_writer(batch.schema)
Path(sys.argv[2]).write_text(json.dumps(asdict(writer.recovery_token)))
writer.write_batch(batch, expected_position=0, key='first')
if sys.argv[3] == 'True':
    writer.commit()
os._exit(0)
"""
    subprocess.run([sys.executable, "-c", code, str(path), str(token_path), str(commit)], check=True, timeout=30, env=os.environ.copy())
    sink = SQLiteTableSink(path, "events")
    token = SQLiteRecoveryToken(**json.loads(token_path.read_text()))
    if commit:
        assert sink.resolve(token).progress == 2
    else:
        with pytest.raises(OSError) as exc:
            sink.resolve(token)
        assert exc.value.kind == "unknown_outcome" and not exc.value.retry_safe
    batch = pa.record_batch({"value": [1, 2]})
    with sink.open_writer(batch.schema, mode="append" if commit else "create") as writer:
        writer.write_batch(batch, expected_position=0, key="first")
    assert rows(path) == [(1,), (2,)]


@pytest.mark.parametrize("action", ["ABORT", "ROLLBACK"])
def test_failed_batch_closes_writer_and_preserves_committed_rows(tmp_path, action):
    path = tmp_path / "sink.db"
    sink = SQLiteTableSink(path, "events")
    batch = pa.record_batch({"value": [1, 2]})
    with sink.open_writer(batch.schema) as writer:
        writer.write_batch(batch.slice(0, 1), expected_position=0, key="committed")
    with sqlite3.connect(path) as conn:
        conn.execute(f"CREATE TRIGGER reject_two BEFORE INSERT ON events WHEN NEW.value = 2 BEGIN SELECT RAISE({action}, 'reject'); END")
    writer = sink.open_writer(batch.schema, mode="append")
    with pytest.raises(OSError):
        writer.write_batch(batch, expected_position=1, key="failed")
    with pytest.raises(ValueError, match="closed"):
        writer.commit()
    with pytest.raises(ValueError, match="closed"):
        writer.write_batch(batch.slice(0, 1), expected_position=1, key="next")
    writer.close()
    assert rows(path) == [(1,)]
    with sink.open_writer(batch.schema, mode="append") as writer:
        writer.write_batch(batch.slice(0, 1), expected_position=1, key="failed")
    assert rows(path) == [(1,), (1,)]


@pytest.mark.parametrize("dtype", [pa.list_(pa.int64()), pa.timestamp("ns"), pa.decimal128(10, 2)])
def test_unsupported_schema_is_rejected_before_table_creation(tmp_path, dtype):
    with pytest.raises(NotImplementedError):
        SQLiteTableSink(tmp_path / "sink.db", "events").open_writer(pa.schema([("x", dtype)]))
