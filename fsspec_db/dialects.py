"""SQL dialects shared by the Rust bridge and direct Python adapter."""

import importlib.metadata
import re
import threading
from importlib import import_module

NativeDialectRegistry = import_module(".fsspec_db", __package__).NativeDialectRegistry

DIALECT_ENTRY_POINT_GROUP = "fsspec_db.dialects"


def _name(value):
    if not isinstance(value, str) or not re.fullmatch(r"[a-z0-9_-]+", value.strip().lower()):
        raise ValueError("invalid dialect name")
    value = value.strip().lower()
    return "postgres" if value == "postgresql" else value


class SqlDialect:
    """Default ANSI quoting and LIMIT/OFFSET syntax for a trusted dialect plugin."""

    protocols: tuple[str, ...] = ("db",)
    parser = "generic"

    def quote_identifier(self, identifier):
        return '"' + identifier.replace('"', '""') + '"'

    def placeholder(self, index):
        return "?"

    def paginate(self, sql, limit, offset):
        if limit is not None:
            sql += f" LIMIT {limit}"
        if offset:
            sql += f" OFFSET {offset}"
        return sql


class DialectRegistry:
    def __init__(self, *, discover_entry_points=True, _shared=False):
        self._native = NativeDialectRegistry(_shared)
        self._discover_entry_points = discover_entry_points
        self._entries = None
        self._lock = threading.RLock()
        self._loading = threading.local()

    def register(self, name, implementation, *, replace=False):
        self._native.register(_name(name), implementation, replace)

    def _discover(self, name):
        if not self._discover_entry_points or self._native.registered(name):
            return
        with self._lock:
            if self._entries is None:
                entries = {}
                for entry in importlib.metadata.entry_points(group=DIALECT_ENTRY_POINT_GROUP):
                    try:
                        key = _name(entry.name)
                    except ValueError:
                        continue
                    entries.setdefault(key, []).append(entry)
                self._entries = entries
            entries = self._entries.get(name, [])
            if len(entries) > 1:
                raise ValueError(f"duplicate dialect entry points for {name}")
            if not entries:
                return
        loading = getattr(self._loading, "names", set())
        if name in loading:
            raise RuntimeError(f"recursive dialect lookup for {name}")
        self._loading.names = loading | {name}
        try:
            implementation = entries[0].load()
        finally:
            self._loading.names = loading
        with self._lock:
            if not self._native.registered(name):
                try:
                    self.register(name, implementation)
                except ValueError:
                    if not self._native.registered(name):
                        raise

    def get(self, name):
        """Return a retained SQL dialect. Replacement affects subsequent lookups."""
        name = _name(name)
        self._discover(name)
        return self._native.get(name)

    def names(self):
        """Installed names, without importing entry points."""
        return tuple(self._native.names())


DEFAULT_DIALECTS = DialectRegistry(_shared=True)


def register_dialect(name, implementation, *, replace=False):
    DEFAULT_DIALECTS.register(name, implementation, replace=replace)
