import sqlite3
from types import SimpleNamespace

import pyarrow as pa
import pytest

from fsspec_db import DEFAULT_DIALECTS, AbstractDatabaseFileSystem, DialectRegistry, PyDatabaseFileSystem, SqlDialect, register_dialect
from fsspec_db.tests.test_all import MockDatabase


class TaggedSqlite(SqlDialect):
    parser = "sqlite"

    def __init__(self, protocol="db+custom", tag="custom"):
        self.protocols: tuple[str, ...] = (protocol,)
        self.tag = tag

    def quote_identifier(self, identifier):
        return "`" + identifier.replace("`", "``") + "`"

    def placeholder(self, index):
        return f"?{index}"

    def paginate(self, sql, limit, offset):
        return DEFAULT_DIALECTS.get("sqlite").paginate(sql, limit, offset) + f" /* {self.tag} */"


class CustomDatabase(MockDatabase):
    def __init__(self, name):
        super().__init__()
        self.name = name
        self.connection = sqlite3.connect(":memory:")
        self.connection.executescript("CREATE TABLE users (id INTEGER PRIMARY KEY, name TEXT); INSERT INTO users VALUES (1, 'ada'), (2, 'grace');")

    def dialect(self):
        return self.name

    def query(self, sql, params=None):
        self.queries.append(sql)
        cursor = self.connection.execute(sql, params or [])
        if cursor.description is None:
            return pa.table({})
        rows = cursor.fetchall()
        return pa.table({column[0]: [row[index] for row in rows] for index, column in enumerate(cursor.description)})


@pytest.mark.parametrize("adapter", [AbstractDatabaseFileSystem, PyDatabaseFileSystem])
def test_registered_dialect_executes_real_sql_and_retains_implementation(adapter):
    name = f"test-{adapter.__name__.lower()}"
    implementation = TaggedSqlite(f"db+{name}", "old")
    register_dialect(name, implementation)
    db = CustomDatabase(name)
    fs = adapter(db, allow_ddl=True, skip_instance_cache=True)
    data = fs.cat_file("/main/users.arrow?columns=name&where=id>=1&offset=1&limit=1")
    assert pa.ipc.open_stream(data).read_all().to_pydict() == {"name": ["grace"]}
    assert db.queries[-1] == "SELECT `name` FROM `main`.`users` WHERE id >= 1 LIMIT 1 OFFSET 1 /* old */"
    register_dialect(name, TaggedSqlite(f"db+{name}", "new"), replace=True)
    fs.cat_file("/main/users.arrow?offset=1")
    assert db.queries[-1].endswith("LIMIT -1 OFFSET 1 /* old */")
    new = adapter(db, skip_instance_cache=True)
    new.cat_file("/main/users.arrow?limit=1")
    assert db.queries[-1].endswith("/* new */")
    fs.mkdir('/main/new"table', schema=pa.schema([("odd`column", pa.int64())]))
    assert "`odd``column`" in db.queries[-1]
    if adapter is AbstractDatabaseFileSystem:
        assert fs._rust.protocol() == [f"db+{name}"]
    db.connection.close()


@pytest.mark.parametrize("adapter", [AbstractDatabaseFileSystem, PyDatabaseFileSystem])
@pytest.mark.parametrize("query", ["where=1);DROP TABLE users;--", "where=id=1;DELETE FROM users", "where=", "limit=-1", "offset=no", "unknown=x"])
def test_invalid_pushdown_is_rejected_before_query(adapter, query):
    db = MockDatabase()
    fs = adapter(db, skip_instance_cache=True)
    with pytest.raises((ValueError, OSError)):
        fs.cat_file(f"/main/users.arrow?{query}")
    assert db.queries == []


def test_placeholder_and_identifier_validation():
    registry = DialectRegistry(discover_entry_points=False)
    registry.register("custom", TaggedSqlite())
    dialect = registry.get("custom")
    assert dialect.placeholder(2) == "?2"
    assert dialect.quote_identifier("x`y") == "`x``y`"
    assert dialect.insert_sql("main", "users", ["id", "name"], 2) == "INSERT INTO `main`.`users` (`id`, `name`) VALUES (?1, ?2), (?3, ?4)"
    for name in ["", "bad\0name"]:
        with pytest.raises(ValueError):
            dialect.quote_identifier(name)
    with pytest.raises(ValueError):
        dialect.placeholder(0)
    with pytest.raises(ValueError):
        dialect.select_sql("main", "users", where_clause="id=1; DROP TABLE users")
    assert DEFAULT_DIALECTS.get("postgresql").name == "postgres"


def test_registration_conflicts_fail_without_replacing_existing_handle():
    registry = DialectRegistry(discover_entry_points=False)
    registry.register("custom", TaggedSqlite())
    retained = registry.get("custom")
    with pytest.raises(ValueError, match="already registered"):
        registry.register("custom", TaggedSqlite())
    with pytest.raises(ValueError, match="protocol already"):
        registry.register("other", TaggedSqlite())
    registry.register("custom", TaggedSqlite("db+new"), replace=True)
    assert retained.protocols == ["db+custom"]
    assert registry.get("custom").protocols == ["db+new"]


def test_lazy_entrypoints_and_explicit_precedence(monkeypatch):
    loads = []
    implementation = TaggedSqlite("db+lazy")
    entry = SimpleNamespace(name="lazy", load=lambda: loads.append("lazy") or implementation)
    monkeypatch.setattr("fsspec_db.dialects.importlib.metadata.entry_points", lambda **kw: [entry])
    registry = DialectRegistry()
    assert "lazy" not in registry.names()
    assert loads == []
    registry.get("lazy")
    registry.get("lazy")
    assert loads == ["lazy"]
    explicit = DialectRegistry()
    explicit.register("lazy", implementation)
    explicit.get("lazy")
    assert loads == ["lazy"]


def test_native_bridge_discovers_entrypoint(monkeypatch):
    loads = []
    entry = SimpleNamespace(name="test-native-lazy", load=lambda: loads.append(1) or TaggedSqlite("db+native-lazy"))
    monkeypatch.setattr(DEFAULT_DIALECTS, "_entries", {entry.name: [entry]})
    db = CustomDatabase(entry.name)
    fs = AbstractDatabaseFileSystem(db, skip_instance_cache=True)
    fs.cat_file("/main/users.arrow?limit=1")
    assert loads == [1]
    assert fs._rust.protocol() == ["db+native-lazy"]
    db.connection.close()


def test_duplicate_recursive_and_failed_providers_do_not_fall_back(monkeypatch):
    registry = DialectRegistry()
    entry = SimpleNamespace(name="generic", load=lambda: TaggedSqlite("db"))
    monkeypatch.setattr("fsspec_db.dialects.importlib.metadata.entry_points", lambda **kw: [entry, entry])
    with pytest.raises(ValueError, match="duplicate"):
        registry.get("generic")
    registry = DialectRegistry()
    monkeypatch.setattr("fsspec_db.dialects.importlib.metadata.entry_points", lambda **kw: [entry])
    entry.load = lambda: registry.get("generic")
    with pytest.raises(RuntimeError, match="recursive"):
        registry.get("generic")
    entry.load = lambda: (_ for _ in ()).throw(ImportError("provider missing"))
    with pytest.raises(ImportError, match="provider missing"):
        registry.get("generic")
    entry.load = lambda: TaggedSqlite("db")
    assert registry.get("generic").name == "generic"


def test_invalid_parser_and_protocols_fail_at_registration():
    registry = DialectRegistry(discover_entry_points=False)
    invalid = TaggedSqlite()
    invalid.parser = "not-a-parser"
    with pytest.raises(ValueError, match="parser"):
        registry.register("invalid", invalid)
    for protocols in [(), ("bad/name",), ("db+x", "DB+X"), ("db+sqlite",)]:
        invalid = TaggedSqlite()
        invalid.protocols = protocols
        with pytest.raises(ValueError):
            registry.register("invalid", invalid)
    with pytest.raises(ValueError):
        registry.get("missing")


def test_callback_errors_are_reported_without_fallback():
    class Broken(TaggedSqlite):
        def paginate(self, sql, limit, offset):
            raise RuntimeError("cannot paginate")

    registry = DialectRegistry(discover_entry_points=False)
    registry.register("broken", Broken())
    with pytest.raises(OSError, match="cannot paginate"):
        registry.get("broken").select_sql("main", "users", limit=1)
