"""Live Postgres/MySQL integration tests.

Gated on ``FSSPEC_DB_POSTGRES_URL`` / ``FSSPEC_DB_MYSQL_URL`` (set by
``make test-integration`` after ``make dbs-up``). Each test seeds a fixture
table with SQLAlchemy, then exercises the registered fsspec backend through the
Rust bridge. Skipped when the env var or the optional drivers are unavailable.

    pip install -e .[integration]
    make dbs-up dbs-wait
    make test-integration-py
"""

import os

import fsspec
import pyarrow as pa
import pytest
from pyarrow import ipc

sqlalchemy = pytest.importorskip("sqlalchemy")


def _arrow_stream_bytes(table: pa.Table) -> bytes:
    sink = pa.BufferOutputStream()
    with ipc.new_stream(sink, table.schema) as writer:
        writer.write_table(table)
    return sink.getvalue().to_pybytes()


def _seed(engine, schema: str) -> None:
    qualified = f"{schema}.fsspec_db_pyusers" if schema != "fsspec" else "fsspec_db_pyusers"
    autoinc = "BIGSERIAL" if engine.dialect.name == "postgresql" else "BIGINT AUTO_INCREMENT"
    view_qualified = f"{schema}.fsspec_db_pyview" if schema != "fsspec" else "fsspec_db_pyview"
    with engine.begin() as conn:
        conn.execute(sqlalchemy.text(f"DROP VIEW IF EXISTS {view_qualified}"))
        conn.execute(sqlalchemy.text(f"DROP TABLE IF EXISTS {qualified}"))
        conn.execute(
            sqlalchemy.text(
                f"CREATE TABLE {qualified} (  id {autoinc} PRIMARY KEY,  name VARCHAR(255) NOT NULL,  score DOUBLE PRECISION)"
                if engine.dialect.name == "postgresql"
                else f"CREATE TABLE {qualified} (  id {autoinc} PRIMARY KEY,  name VARCHAR(255) NOT NULL,  score DOUBLE)"
            )
        )
        conn.execute(sqlalchemy.text(f"INSERT INTO {qualified} (name, score) VALUES ('ada', 1.5), ('grace', 2.5)"))


CASES = {
    "postgres": {
        "env": "FSSPEC_DB_POSTGRES_URL",
        "protocol": "db+postgresql",
        "schema": "public",
        "sa_scheme": "postgresql+psycopg",
        "driver_module": "psycopg",
    },
    "mysql": {
        "env": "FSSPEC_DB_MYSQL_URL",
        "protocol": "db+mysql",
        "schema": "fsspec",
        "sa_scheme": "mysql+pymysql",
        "driver_module": "pymysql",
    },
}


@pytest.mark.parametrize("case", list(CASES.values()), ids=list(CASES))
def test_backend_round_trips(case):
    url = os.environ.get(case["env"])
    if not url:
        pytest.skip(f"{case['env']} not set")
    pytest.importorskip(case["driver_module"])

    schema = case["schema"]
    table = "fsspec_db_pyusers"
    sa_url = case["sa_scheme"] + url[url.index("://") :]
    engine = sqlalchemy.create_engine(sa_url)
    try:
        _seed(engine, schema)

        fs = fsspec.filesystem(case["protocol"], dsn=url)

        # introspection
        relations = fs.ls(f"/{schema}", detail=False)
        assert f"/{schema}/{table}" in relations
        assert fs.info(f"/{schema}/{table}")["kind"] == "table"
        id_col = fs.info(f"/{schema}/{table}/columns/id")
        assert id_col["primary_key"] is True

        # column statistics through each dialect's quoting
        stats = fsspec.filesystem(case["protocol"], dsn=url, column_statistics="exact", skip_instance_cache=True)
        name_col = stats.metadata(f"/{schema}/{table}/columns/name")
        assert (name_col["distinct_count"], name_col["null_count"], name_col["min"], name_col["max"]) == (2, 0, "ada", "grace")

        # read via query
        queried = fs.query(f"SELECT name FROM {schema}.{table} ORDER BY id")
        assert queried.column("name").to_pylist() == ["ada", "grace"]

        # read via materialized arrow file
        with ipc.open_stream(fs.cat_file(f"/{schema}/{table}.arrow?columns=name&limit=1")) as reader:
            assert reader.read_all().num_rows == 1

        # selected scans: offset alone, and offset with a limit, in each dialect's SQL
        assert fs.scan_selected(f"/{schema}/{table}", columns=["name"], row_offset=1).read_all().num_rows == 1
        page = fs.scan_selected(f"/{schema}/{table}", columns=["score", "name"], row_offset=1, row_limit=1).read_all()
        assert page.schema.names == ["score", "name"] and page.num_rows == 1

        # where= predicate pushdown (validated/canonicalized via sqlparser)
        with ipc.open_stream(fs.cat_file(f"/{schema}/{table}.arrow?where=score > 2")) as reader:
            assert reader.read_all().column("name").to_pylist() == ["grace"]

        # view depends_on facet (extracted from the view definition)
        view = "fsspec_db_pyview"
        view_qualified = f"{schema}.{view}" if schema != "fsspec" else view
        qualified_table = f"{schema}.{table}" if schema != "fsspec" else table
        with engine.begin() as conn:
            conn.execute(sqlalchemy.text(f"CREATE VIEW {view_qualified} AS SELECT id, name FROM {qualified_table}"))
        assert fs.info(f"/{schema}/{view}")["kind"] == "view"
        deps = fs.ls(f"/{schema}/{view}/depends_on", detail=False)
        assert any(dep.endswith(f"/{table}") for dep in deps)

        # write (append) round-trip
        fs.pipe_file(
            f"/{schema}/{table}.arrow",
            _arrow_stream_bytes(pa.table({"name": ["katherine", "dorothy"], "score": [3.5, 4.5]})),
            mode="append",
        )
        after = fs.query(f"SELECT name FROM {schema}.{table} ORDER BY id")
        assert after.column("name").to_pylist() == ["ada", "grace", "katherine", "dorothy"]
    finally:
        engine.dispose()


@pytest.fixture
def postgres_sink():
    from uuid import uuid4

    psycopg = pytest.importorskip("psycopg")
    from psycopg import sql

    from fsspec_db import PostgresTableSink

    dsn = os.environ.get("FSSPEC_DB_POSTGRES_URL")
    if not dsn:
        pytest.skip("FSSPEC_DB_POSTGRES_URL not set")
    schema = f"sink_{uuid4().hex}"
    with psycopg.connect(dsn, autocommit=True) as conn:
        conn.execute(sql.SQL("CREATE SCHEMA {}").format(sql.Identifier(schema)))
        try:
            yield PostgresTableSink(dsn, schema, "events"), conn, schema, dsn
        finally:
            conn.execute(sql.SQL("DROP SCHEMA {} CASCADE").format(sql.Identifier(schema)))


@pytest.mark.parametrize("scheme", ["db+postgres", "db+postgresql"])
def test_postgres_positioned_publication_and_restart(postgres_sink, scheme):
    from dataclasses import asdict

    from fsspec_data import DataSink, DataWriter, open_sink, open_source

    from fsspec_db import PostgresRecoveryToken

    sink, conn, schema, dsn = postgres_sink
    url = f"{scheme}://{dsn.split('://', 1)[1]}/{schema}/events"
    batch = pa.record_batch({"id": [1, 2]})
    assert isinstance(sink, DataSink)
    with open_sink(url).open_writer(batch.schema) as writer:
        assert isinstance(writer, DataWriter)
        first = writer.write_batch(batch, expected_position=0, key="batch")
        assert writer.write_batch(batch, expected_position=0, key="batch") == first
        writer.flush()
        assert conn.execute("SELECT to_regclass(%s)", (f"{schema}.events",)).fetchone() == (None,)
        token = PostgresRecoveryToken(**asdict(writer.recovery_token))
        assert dsn not in repr(token) and "@" not in token.database
        receipt = writer.commit()
        assert sink.resolve(token) == receipt
        assert receipt.progress == 2 and not receipt.complete
        writer.write_batch(batch, expected_position=2, key="pending")
        writer.close()
    with sink.open_writer(batch.schema, mode="append") as writer:
        assert writer.position == 2
        assert writer.write_batch(batch, expected_position=0, key="batch") == first
        for start, key, kind in [(3, "gap", "gap"), (0, "stale", "conflict"), (2, "batch", "conflict")]:
            with pytest.raises(OSError) as exc:
                writer.write_batch(batch, expected_position=start, key=key)
            assert getattr(exc.value, "kind", None) == kind
        writer.write_batch(batch, expected_position=2, key="pending")
        assert writer.finish().complete
    with pytest.raises(OSError, match="complete"):
        sink.open_writer(batch.schema, mode="append")
    source, path = open_source(url, options={"skip_instance_cache": True})
    assert sorted(pa.Table.from_batches(list(source.scan(path)))["id"].to_pylist()) == [1, 1, 2, 2]
    with sink.open_writer(batch.schema, mode="replace") as writer:
        writer.write_batch(batch, expected_position=0, key="batch")
    assert conn.execute(f"SELECT count(*) FROM {schema}.events").fetchone() == (2,)
    assert sink.resolve(token) == receipt


def test_postgres_lock_contention_and_stale_writer(postgres_sink):
    from fsspec_db import PostgresTableSink

    sink, conn, schema, dsn = postgres_sink
    batch = pa.record_batch({"id": [1]})
    with sink.open_writer(batch.schema):
        pass
    first = sink.open_writer(batch.schema, mode="append")
    second = sink.open_writer(batch.schema, mode="append", options={"busy_timeout": 0.03})
    first.write_batch(batch, expected_position=0, key="first")
    with pytest.raises(OSError) as exc:
        second.write_batch(batch, expected_position=0, key="second")
    assert getattr(exc.value, "kind", None) == "unavailable" and getattr(exc.value, "retry_safe", False)
    with PostgresTableSink(dsn, schema, "other").open_writer(batch.schema) as independent:
        independent.write_batch(batch, expected_position=0, key="independent")
    first.commit()
    with pytest.raises(OSError) as exc:
        second.write_batch(batch, expected_position=0, key="second")
    assert getattr(exc.value, "kind", None) == "conflict"
    # An idle writer whose revision check failed must release its locks.
    assert first.commit().revision == 2
    second.close()
    first.close()
    conn.execute(f"DROP TABLE {schema}.events")
    conn.execute(f"CREATE TABLE {schema}.events (id bigint)")
    with pytest.raises(OSError) as exc:
        sink.open_writer(batch.schema, mode="replace")
    assert getattr(exc.value, "kind", None) == "corrupt"


def test_postgres_copy_failure_rolls_back_pending_rows_and_receipts(postgres_sink):
    sink, conn, schema, _ = postgres_sink
    batch = pa.record_batch({"id": [1]})
    with sink.open_writer(batch.schema):
        pass
    conn.execute(f"ALTER TABLE {schema}.events ADD CHECK (id > 0)")
    writer = sink.open_writer(batch.schema, mode="append")
    token = writer.recovery_token
    writer.write_batch(batch, expected_position=0, key="valid")
    with pytest.raises(OSError) as exc:
        writer.write_batch(pa.record_batch({"id": [2, -1]}), expected_position=1, key="bad")
    assert getattr(exc.value, "kind", None) == "conflict"
    with pytest.raises(ValueError, match="closed"):
        writer.commit()
    with pytest.raises(OSError) as exc:
        sink.resolve(token)
    assert getattr(exc.value, "kind", None) == "unknown_outcome"
    assert conn.execute(f"SELECT count(*) FROM {schema}.events").fetchone() == (0,)
    with sink.open_writer(batch.schema, mode="append") as reopened:
        assert reopened.position == 0
        reopened.write_batch(pa.record_batch({"id": [3]}), expected_position=0, key="valid")
    assert conn.execute(f"SELECT id FROM {schema}.events").fetchall() == [(3,)]


def test_postgres_quoted_names_nulls_and_rollback(postgres_sink):
    from fsspec_db import PostgresTableSink

    _, conn, schema, dsn = postgres_sink
    sink = PostgresTableSink(dsn, schema, 'Event"s')
    batch = pa.record_batch({'Va"l': [None, "", r"\N", 'a,"b\n'], "bytes": [b"\0", b"", None, b"\xff"], "ok": [True, False, None, False]})
    with sink.open_writer(batch.schema) as writer:
        writer.write_batch(batch, expected_position=0, key="first")
    with pytest.raises(RuntimeError), sink.open_writer(batch.schema, mode="replace") as writer:
        writer.write_batch(batch.slice(0, 1), expected_position=0, key="new")
        raise RuntimeError("roll back replacement")
    assert conn.execute(f'SELECT * FROM {schema}."Event""s"').fetchall() == list(zip(*batch.to_pydict().values(), strict=True))


def test_postgres_deferred_constraint_rolls_back_publication(postgres_sink):
    sink, conn, schema, _ = postgres_sink
    batch = pa.record_batch({"id": [1, 1]})
    with sink.open_writer(batch.schema):
        pass
    conn.execute(f"ALTER TABLE {schema}.events ADD UNIQUE (id) DEFERRABLE INITIALLY DEFERRED")
    writer = sink.open_writer(batch.schema, mode="append")
    writer.write_batch(batch, expected_position=0, key="duplicate")
    with pytest.raises(OSError) as exc:
        writer.commit()
    assert getattr(exc.value, "kind", None) == "conflict"
    assert conn.execute(f"SELECT count(*) FROM {schema}.events").fetchone() == (0,)
    with sink.open_writer(batch.schema, mode="append") as resumed:
        assert resumed.position == 0
        resumed.write_batch(batch.slice(0, 1), expected_position=0, key="duplicate")
