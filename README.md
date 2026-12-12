# fsspec-db

Browse SQL metadata and transfer table data through fsspec.

[![Build Status](https://github.com/1kbgz/fsspec-db/actions/workflows/build.yaml/badge.svg?branch=main&event=push)](https://github.com/1kbgz/fsspec-db/actions/workflows/build.yaml)
[![codecov](https://codecov.io/gh/1kbgz/fsspec-db/branch/main/graph/badge.svg)](https://codecov.io/gh/1kbgz/fsspec-db)
[![License](https://img.shields.io/github/license/1kbgz/fsspec-db)](https://github.com/1kbgz/fsspec-db)
[![PyPI](https://img.shields.io/pypi/v/fsspec-db.svg)](https://pypi.python.org/pypi/fsspec-db)

`fsspec-db` maps schemas, tables, views, and their metadata to filesystem paths.
Relation extensions select Arrow IPC, Parquet, CSV, or JSONL; SQL queries return
PyArrow tables. Native backends support SQLite, PostgreSQL, and MySQL. Python
adapters support DuckDB, SQLAlchemy, and ODBC.

## Start here

[Browse a SQLite database](docs/src/tutorial.md) creates a database and reads it
through metadata paths, SQL, and Parquet.

## How-to guides

[Read and write SQLite data](docs/src/sqlite.md),
[connect PostgreSQL or MySQL](docs/src/sql-backends.md), or
[connect Python database adapters](docs/src/adapter-backends.md).
[Manage tables and metadata caches](docs/src/how-to-manage.md) covers opt-in DDL,
refreshing introspection, and deferred writes.
[Store keyed records](docs/src/records.md) uses tables with a primary key as
`fsspec.get_mapper` stores.
[Register a SQL dialect](docs/src/how-to-register-dialects.md) adds quoting,
placeholders, and pagination for a database adapter.

## Reference and explanation

Consult [Paths and metadata](docs/src/paths.md),
[backend configuration and types](docs/src/backends.md),
[Python backend contracts](docs/src/python-backends.md),
[SQL dialect registration](docs/src/dialects.md), and the
[Python API](docs/src/api.md) for exact behavior.
Read [Why database objects have filesystem paths](docs/src/concepts.md) for the
mapping and its limits.

Database overwrite writes replace table contents. Use `"ab"` or `mode="append"`
to preserve existing rows.

## Data-source and sink URLs

The fsspec-data registry discovers SQLite and PostgreSQL through
`fsspec_data.sources` and `fsspec_data.sinks` entry points.

```python
from fsspec_data import open_source, open_sink

source, path = open_source("db+sqlite://app.db/main/orders")
sink = open_sink("db+sqlite://app.db/main/orders")
pg_sink = open_sink("db+postgresql://localhost/app/public/orders")
```

Sink URLs use logical table names without an encoding suffix. The sink can target
a new table and publish it on commit. See the [SQLite sink reference](docs/src/sqlite-sink.md)
and [PostgreSQL batch example](docs/src/sql-backends.md#publish-arrow-batches-to-postgresql).
