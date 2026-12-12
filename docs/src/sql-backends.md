# How to connect PostgreSQL or MySQL

PostgreSQL and MySQL are native Rust backends implemented with sqlx. They use the same
filesystem path model as SQLite and are exposed as `db+postgresql`, `db+postgres`, and
`db+mysql`.

## Construction

```python
import fsspec

pg = fsspec.filesystem(
    "db+postgresql",
    dsn="postgresql://user:password@localhost:5432/app",
)

mysql = fsspec.filesystem(
    "db+mysql",
    dsn="mysql://user:password@localhost:3306/app",
)
```

URL-style construction is also supported:

```python
pg, _ = fsspec.core.url_to_fs("db+postgresql://user:password@localhost:5432/app")
mysql, _ = fsspec.core.url_to_fs("db+mysql://user:password@localhost:3306/app")
```

Segments after the database name are a path inside it, such as
`db+postgresql://user:password@localhost:5432/app/public/users`. See
[URLs](paths.md#urls).

Both backends also accept individual connection options:

```python
pg = fsspec.filesystem(
    "db+postgresql",
    host="localhost",
    port=5432,
    database="app",
    user="user",
    password="password",
    sslmode="require",
)

mysql = fsspec.filesystem(
    "db+mysql",
    host="localhost",
    port=3306,
    database="app",
    user="user",
    password="password",
    ssl_mode="REQUIRED",
    charset="utf8mb4",
)
```

Pool sizing can be set for both networked backends with `min_connections` and
`max_connections`:

```python
pg = fsspec.filesystem(
    "db+postgresql",
    dsn="postgresql://user:password@localhost:5432/app",
    min_connections=1,
    max_connections=8,
)
```

These options also work through fsspec config files. For example, a config section named
`db+postgresql` or `db+mysql` can provide the same `host`, `user`, `password`,
`database`, `min_connections`, and `max_connections` keys; explicit constructor
arguments still win. If `dsn` or `url` is passed together with connection fields such
as `database` or `user`, the explicit source is used and those connection fields are
consumed instead of being passed through as generic fsspec storage options.

## Read and write an existing relation

Use PostgreSQL's schema name or MySQL's database name in relation paths:

```python
import pyarrow as pa
import pyarrow.parquet as pq

orders = pg.query("SELECT id, name FROM users WHERE id > $1", [0])
data = pg.cat_file("/public/users.parquet?limit=100")
pq.write_table(pa.table({"name": ["Ada"]}), "rows.parquet")
mysql.put_file("rows.parquet", "/app/users.parquet", mode="append")
```

The target table must exist and accept the incoming columns. Use overwrite only
to replace its rows. Cast unsupported specialized types in SQL before reading.
Consult [Backend configuration and types](backends.md) for placeholders,
metadata exclusions, and native Arrow mappings.

## Publish Arrow batches to PostgreSQL

Choose an existing schema where the writer can create tables. Give the sink a
logical table name. Both `db+postgresql` and `db+postgres` work with the
fsspec-data registry.

```python
import pyarrow as pa
from fsspec_data import open_sink, open_source

url = "db+postgresql://localhost/app/public/orders"
sink = open_sink(url)
batch = pa.record_batch({"id": [10, 11], "amount": [125, 200]})
with sink.open_writer(batch.schema) as writer:
    writer.write_batch(batch, expected_position=0, key="orders-1")
    receipt = writer.commit()

with sink.open_writer(batch.schema, mode="append") as writer:
    writer.write_batch(batch, expected_position=0, key="orders-1")
    assert writer.position == receipt.progress == 2
    writer.finish()

source, path = open_source(url)
assert source.scan(path).read_all().num_rows == 2
```

For a connection URL with driver options, use
`PostgresTableSink(dsn, "public", "orders")` from `fsspec_db`. Rust exposes
`PostgresTableSink::new(dsn, schema, table)`. The writer accepts Boolean,
integer, finite floating-point, string and binary Arrow columns. Unsigned
64-bit values must fit PostgreSQL `bigint`. Identifiers are case sensitive
and limited to 63 bytes.

Use `create` for a new table, `append` for an incomplete table with the same
Arrow schema, or `replace` to recreate a managed table with a new retry
history. Replacement drops the old table in the transaction, including its
indexes, grants and constraints. Keep writes under sink control. Direct SQL
writes and triggers that change rows can invalidate the recorded position.
Back up the three `__fsspec_sink_*` metadata tables with the data.

A writer stages rows with PostgreSQL `COPY`. Each commit publishes the rows,
position, retry receipts and publication marker together. `finish()` also marks
the table complete. A clean context exit commits pending work. An exception
or `close()` rolls it back. Use the same key, starting position and data to
retry a batch. A stale writer must reopen the table before continuing.

Save `writer.recovery_token` before publishing. If the connection drops during
commit, use `sink.resolve(token)` to check for a durable receipt. An absent
marker leaves the outcome unknown. A failed batch write to PostgreSQL rolls
back the pending transaction. Reopen the writer and replay from the last
published position.

Pass `options={"busy_timeout": 1.0, "max_batch_bytes": 8388608}` to
`open_writer` to set the lock wait in seconds and Arrow input limit in bytes.
These defaults apply per writer. The minimum lock timeout is one millisecond.
IPC and CSV conversion can allocate additional memory.
