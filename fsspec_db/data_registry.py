"""Data-source and table-sink entry points for SQLite and PostgreSQL URLs."""

from __future__ import annotations

from urllib.parse import urlsplit

from fsspec.core import url_to_fs
from fsspec_data import DEFAULT_REGISTRY

from ._storage_options import PostgresSinkStorageOptions, SQLiteSinkStorageOptions
from .postgres import _URL_PREFIXES, PostgresDatabaseFileSystem
from .sink import PostgresTableSink, SQLiteTableSink
from .spec import _split_server_url
from .sqlite import SQLiteDatabaseFileSystem, _split_url


def open_sqlite_source(url, options):
    return url_to_fs(_sqlite_url(url), **dict(options))


def open_sqlite_sink(url, options):
    options = dict(options)
    database, path = _split_url(_sqlite_url(url))
    configured = options.pop("database", None)
    if options:
        raise ValueError(f"unknown SQLite sink connection options: {', '.join(sorted(options))}")
    SQLiteSinkStorageOptions(database=configured)
    if configured is not None:
        if database is not None and database != configured:
            raise ValueError("database option conflicts with the URL")
        database = configured
    parts = path.strip("/").split("/")
    if database is None or len(parts) != 2 or parts[0] != "main" or not parts[1] or "?" in path or "#" in path:
        raise ValueError("SQLite sink URL must identify database/main/table")
    if DEFAULT_REGISTRY.from_path(parts[1]) is not None or parts[1].endswith(".sql"):
        raise ValueError("SQLite sink URL requires a logical table name without an encoding suffix")
    return SQLiteTableSink(database, parts[1])


def _sqlite_url(url):
    protocol, separator, path = url.partition("://")
    if not separator or protocol.lower() != "db+sqlite":
        raise ValueError("expected a db+sqlite URL")
    return f"db+sqlite://{path}"


def _postgres_url(url):
    protocol, separator, path = url.partition("://")
    prefix = protocol.lower() + separator
    if prefix not in _URL_PREFIXES:
        raise ValueError("expected a db+postgresql or db+postgres URL")
    return prefix + path


def open_postgres_source(url, options):
    return url_to_fs(_postgres_url(url), **dict(options))


def open_postgres_sink(url, options):
    if options:
        raise ValueError(f"unknown PostgreSQL sink connection options: {', '.join(sorted(options))}")
    dsn, path = _split_server_url(_postgres_url(url), _URL_PREFIXES)
    parts = path.strip("/").split("/")
    if not urlsplit(dsn).path.strip("/") or len(parts) != 2 or not all(parts) or "?" in path or "#" in url:
        raise ValueError("PostgreSQL sink URL must identify database/schema/table")
    schema, table = parts
    if DEFAULT_REGISTRY.from_path(table) is not None or table.endswith(".sql"):
        raise ValueError("PostgreSQL sink URL requires a logical table name without an encoding suffix")
    return PostgresTableSink(dsn, schema, table)


open_sqlite_source.storage_options_type = SQLiteDatabaseFileSystem.storage_options_type  # ty: ignore[missing-attribute]
open_postgres_source.storage_options_type = PostgresDatabaseFileSystem.storage_options_type  # ty: ignore[missing-attribute]
open_sqlite_sink.storage_options_type = SQLiteSinkStorageOptions  # ty: ignore[missing-attribute]
open_postgres_sink.storage_options_type = PostgresSinkStorageOptions  # ty: ignore[missing-attribute]
