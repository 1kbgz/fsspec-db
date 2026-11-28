# SQLite table sink reference

`SQLiteTableSink` and `SQLiteTableWriter` implement the structural Python
`fsspec_data.DataSink` and `DataWriter` protocols. Rust exports `SqliteTableSink`,
`SqliteTableWriter`, and concrete options, receipt, and recovery-token types;
the sink and writer implement the corresponding fsspec-data traits.

## Destination and schema

`SQLiteTableSink(database, table)` binds a filesystem path and one table in the
SQLite `main` schema. Paths are made absolute and existing symlinks are resolved.
In-memory databases, SQLite URLs, attached schemas, and names beginning with
`sqlite_` or `__fsspec_` are unsupported. Table names are normalized to ASCII lowercase.

`open_writer(schema, *, mode="create", options=None)` returns a writer:

| Mode      | Behavior                                                                                              |
| --------- | ----------------------------------------------------------------------------------------------------- |
| `create`  | Requires an absent table. Publication creates it.                                                     |
| `append`  | Requires an incomplete, sink-managed table with an identical Arrow schema.                            |
| `replace` | Requires a sink-managed table. Publication replaces it and starts a new table ID and retry-key scope. |

Supported Arrow types are Boolean, signed and unsigned integers, finite Float32
and Float64, Utf8/LargeUtf8, and Binary/LargeBinary. UInt64 values must fit SQLite's
signed 64-bit INTEGER. Schemas must contain at least one column, with unique
case-insensitive names. Unsupported types, nonfinite floats, and invalid integer
values are rejected. Nullability is enforced by SQLite constraints.

Existing unmanaged tables cannot be adopted through append or replace. Sink-managed
tables must be written through this interface: ordinary filesystem writes, direct
SQL changes, triggers that modify data, and external schema changes bypass the
position, retry, and completion contract. Existing filesystem write behavior is unchanged.
The internal `__fsspec_sink_tables`, `__fsspec_sink_batches`, and
`__fsspec_sink_commits` tables are part of the database and must be preserved in backups.
They are visible to SQL and ordinary filesystem discovery.

## Options and limits

`SQLiteSinkOptions(max_batch_bytes=8388608, busy_timeout=1.0)` controls the accepted
Arrow batch allocation size and SQLite lock wait in seconds. `max_batch_bytes`
must be positive; `busy_timeout` must be finite and nonnegative.

Rust checks Arrow array memory size before writing. Python also checks buffer size
before IPC conversion. Accepted batches are inserted into the pending transaction;
the writer does not retain Arrow batches. These limits do not cap SQLite's internal
allocations, schema metadata, or temporary Python/Rust IPC transfer buffers.

## Writer operations

| Operation                                       | Result                                                                                                                |
| ----------------------------------------------- | --------------------------------------------------------------------------------------------------------------------- |
| `write_batch(batch, *, expected_position, key)` | Stages one nonempty batch and returns `SQLiteBatchReceipt`.                                                           |
| `flush()`                                       | Checks that the writer is usable; batches are already staged. Does not publish.                                       |
| `commit()`                                      | Atomically publishes rows, retry receipts, position, and a publication marker. Keeps the writer open.                 |
| `finish()`                                      | Publishes and marks the table complete; closes the writer.                                                            |
| `abort()` / `close()`                           | Rolls back pending work and closes the writer. Prior commits remain visible.                                          |
| `resolve(*, retry=False)`                       | Resolves the writer's uncertain publication through its stored marker. Does not resubmit rows, regardless of `retry`. |

`schema` is the Arrow input schema. `progress_unit` is `"rows"`. `position` includes
accepted but uncommitted rows and is not a durable checkpoint. `recovery_token`
identifies the current publication attempt; it changes after a successful commit.
Clean Python context exit commits and closes unless already closed; exceptional exit
aborts. Dropping a writer rolls back pending work. A process exit before commit is
rolled back by SQLite; a process exit after commit leaves the rows and marker durable.

A retry with the same key, position, schema, and logical values returns the stored
batch receipt, including after reopening. Retry fingerprints ignore array offsets
and metadata map ordering. Keys are 1–1024 UTF-8 bytes. Key reuse with different
content or position raises `conflict`. An unknown key at a position ahead of accepted
progress raises `gap`; a position behind it raises `conflict`.

## Transactions and concurrency

The first batch or publication acquires `BEGIN IMMEDIATE`; the writer retains that
transaction until commit, finish, or abort. A database error while staging a batch rolls back pending work and closes the writer;
reopen and replay uncommitted batches with their original keys and positions. This
also handles storage errors for which SQLite automatically rolls back its transaction. SQLite permits one active writer per database,
including writers for different tables. Lock exhaustion raises `unavailable` with
`retry_safe=True`. A writer opened before a competing publication raises `conflict`
when it next starts a transaction. Open a new writer to read the current position.
These are blocking APIs; callers in an async runtime must run them on a blocking thread.

The connection uses SQLite `synchronous=FULL`. Durability still depends on SQLite's
filesystem and operating-system guarantees; this is not NFS deployment certification.

## Receipts and recovery

`SQLiteBatchReceipt` contains `key`, `start`, `end`, and `sha256`.
`SQLitePublicationReceipt` contains `recovery`, `revision`, `progress`, and `complete`.
`SQLiteRecoveryToken` contains `database`, `table`, `table_id`, and `publication_id`;
it is serializable with `dataclasses.asdict`. Tokens contain no credentials.

`sink.resolve(token)` opens the same destination and returns the durable publication
receipt. Markers and batch receipts persist across writer restarts and table replacement.
A mismatched destination or altered token raises `invalid`. An absent marker raises
`unknown_outcome`, with `retry_safe=False`; absence can also mean a writer is still
active. The caller must stop the original writer before replaying uncommitted input
through a newly opened writer with the original batch keys and positions.

A failed SQLite COMMIT raises `unknown_outcome`. The writer retains its token, drains
its connection, and rejects further writes until resolution succeeds. Resolution
restores the committed position and permits subsequent writes unless the table completed.
An unknown outcome is never automatically retried as a new batch.

Operation errors expose `kind` and `retry_safe` in Python and through
`fsspec_rs::OperationError` in Rust. Python argument/type errors retain the usual
`ValueError`, `TypeError`, or `OverflowError` behavior.
