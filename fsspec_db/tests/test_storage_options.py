from dataclasses import is_dataclass

import fsspec
import pytest


@pytest.mark.parametrize("protocol", ["db+sqlite", "db+postgres", "db+postgresql", "db+mysql", "db+sqlalchemy", "db+duckdb", "db+odbc"])
def test_database_protocols_advertise_options_without_opening_a_connection(protocol):
    assert is_dataclass(fsspec.get_filesystem_class(protocol).storage_options_type)


def test_db_sources_and_sinks_advertise_their_own_connection_options(tmp_path):
    from fsspec_db.data_registry import open_postgres_sink, open_postgres_source, open_sqlite_sink, open_sqlite_source

    assert open_postgres_source.storage_options_type is fsspec.get_filesystem_class("db+postgresql").storage_options_type  # ty: ignore[missing-attribute]
    assert open_sqlite_source.storage_options_type is fsspec.get_filesystem_class("db+sqlite").storage_options_type  # ty: ignore[missing-attribute]
    assert is_dataclass(open_postgres_sink.storage_options_type)  # ty: ignore[missing-attribute]
    assert is_dataclass(open_sqlite_sink.storage_options_type)  # ty: ignore[missing-attribute]
    database = str(tmp_path / "db.sqlite")
    fs, _ = open_sqlite_source("db+sqlite://localhost/main", {"path": database})
    assert fs.database == database
    assert fs.storage_options["path"] == database


def test_db_option_diagnostics_hide_credentials():
    cls = fsspec.get_filesystem_class("db+postgres")
    assert "secret" not in repr(cls.storage_options_type(password="secret", dsn="secret", url="secret"))
    with pytest.raises((TypeError, ValueError)) as exc:
        cls.storage_options_type(password=["secret"])
    assert "secret" not in str(exc.value)
    error_json = getattr(exc.value, "json", None)
    if callable(error_json):
        assert "secret" not in error_json()


def test_database_models_describe_ddl_and_introspection_settings(tmp_path):
    cls = fsspec.get_filesystem_class("db+sqlite")
    database = str(tmp_path / "db.sqlite")
    options = cls.storage_options_type(database=database, allow_ddl=True, column_statistics="exact")
    assert options.allow_ddl is True
    assert options.column_statistics == "exact"
    with pytest.raises((TypeError, ValueError), match="allow_ddl"):
        cls(database, allow_ddl="false")


def test_odbc_forwards_explicitly_unset_credentials(monkeypatch):
    import sys
    from types import SimpleNamespace

    received = {}

    def connect(**options):
        received.update(options)
        return object()

    monkeypatch.setitem(sys.modules, "arrow_odbc", SimpleNamespace(connect=connect))
    cls = fsspec.get_filesystem_class("db+odbc")
    cls(connection_string="Driver=Fake", user=None, password=None, skip_instance_cache=True)

    assert received == {"connection_string": "Driver=Fake", "user": None, "password": None}
