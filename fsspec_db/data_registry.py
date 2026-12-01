"""Data-source and table-sink entry points for SQLite URLs."""

from __future__ import annotations

from fsspec.core import url_to_fs
from fsspec_data import DEFAULT_REGISTRY

from .sink import SQLiteTableSink
from .sqlite import _split_url


def open_sqlite_source(url, options):
    return url_to_fs(_sqlite_url(url), **dict(options))


def open_sqlite_sink(url, options):
    options = dict(options)
    database, path = _split_url(_sqlite_url(url))
    configured = options.pop("database", None)
    if options:
        raise ValueError(f"unknown SQLite sink connection options: {', '.join(sorted(options))}")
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
