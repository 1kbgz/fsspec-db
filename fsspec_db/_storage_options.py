"""Connection settings owned by the database filesystems and data factories."""

from dataclasses import dataclass, field, fields
from os import PathLike
from typing import Any, dataclass_transform

try:
    import pydantic
except ModuleNotFoundError as exc:
    if exc.name != "pydantic":
        raise
    pydantic = None

_PYDANTIC_V2 = pydantic is not None and pydantic.VERSION.startswith("2.")


@dataclass_transform(frozen_default=True, kw_only_default=True, field_specifiers=(field,))
def _options(cls):
    if _PYDANTIC_V2:
        from pydantic import ConfigDict, ValidationError, model_validator
        from pydantic.dataclasses import dataclass as validated
        from pydantic_core import InitErrorDetails

        @model_validator(mode="wrap")
        @classmethod
        def redact_errors(cls, data, handler):
            try:
                return handler(data)
            except ValidationError as exc:
                # Pydantic's hide_input_in_errors only applies to str(exc).
                errors = [
                    InitErrorDetails(type=error["type"], loc=error["loc"], ctx=error.get("ctx", {}), input="<redacted>")
                    for error in exc.errors(include_input=False)
                ]
                raise ValidationError.from_exception_data(exc.title, errors, hide_input=True) from None

        cls._redact_errors = redact_errors
        config = ConfigDict(strict=True, extra="forbid", hide_input_in_errors=True)
        return validated(cls, config=config, frozen=True, kw_only=True)
    return dataclass(cls, frozen=True, kw_only=True)


def _secret(default=None):
    return field(default=default, repr=False, metadata={"json_schema_extra": {"writeOnly": True}})


def _check_optional_strings(options, *names):
    for name in names:
        value = getattr(options, name)
        if value is not None and not isinstance(value, str):
            raise TypeError(f"{name} must be a string")


def validate_options(model, options, **explicit):
    """Validate named backend settings without changing what the driver receives."""
    model(**{f.name: options[f.name] for f in fields(model) if f.name in options}, **explicit)


@_options
class _DatabaseOperationOptions:
    allow_ddl: bool = False
    column_statistics: str | None = None

    def __post_init__(self):
        if not isinstance(self.allow_ddl, bool):
            raise TypeError("allow_ddl must be a bool")
        _check_optional_strings(self, "column_statistics")


@_options
class DatabaseFileSystemOptions(_DatabaseOperationOptions):
    """Wrap a live database adapter without recreating it."""

    db: Any = field(repr=False)


@_options
class SQLiteFileSystemOptions(_DatabaseOperationOptions):
    """SQLite database path or URL, including constructor aliases."""

    database: str | None = None
    path: str | None = None
    url: str | None = _secret()

    def __post_init__(self):
        super().__post_init__()
        _check_optional_strings(self, "database", "path", "url")


@_options
class _ServerOptions(_DatabaseOperationOptions):
    dsn: str | None = _secret()
    url: str | None = _secret()
    host: str | None = None
    port: int | str | None = None
    database: str | None = None
    dbname: str | None = None
    user: str | None = None
    username: str | None = None
    password: str | None = _secret()
    min_connections: int | str | None = None
    min_pool_size: int | str | None = None
    max_connections: int | str | None = None
    max_pool_size: int | str | None = None
    sslmode: str | None = None

    def __post_init__(self):
        super().__post_init__()
        _check_optional_strings(self, "dsn", "url", "host", "database", "dbname", "user", "username", "password", "sslmode")
        for name in ("port", "min_connections", "min_pool_size", "max_connections", "max_pool_size"):
            value = getattr(self, name)
            if value is not None and not (isinstance(value, str) or (isinstance(value, int) and not isinstance(value, bool))):
                raise TypeError(f"{name} must be an integer or string")


@_options
class PostgresFileSystemOptions(_ServerOptions):
    """PostgreSQL connection and pool settings."""


@_options
class MySQLFileSystemOptions(_ServerOptions):
    """MySQL connection and pool settings."""

    ssl_mode: str | None = None
    charset: str | None = None

    def __post_init__(self):
        super().__post_init__()
        _check_optional_strings(self, "ssl_mode", "charset")


@_options
class DuckDBFileSystemOptions(_DatabaseOperationOptions):
    """DuckDB database path or a live connection."""

    database: str | PathLike[str] = ":memory:"
    connection: Any = field(default=None, repr=False)

    def __post_init__(self):
        super().__post_init__()
        if not isinstance(self.database, (str, PathLike)):
            raise TypeError("database must be a path or string")


@_options
class SQLAlchemyFileSystemOptions:
    """A SQLAlchemy URL or live engine. Engine keywords go to SQLAlchemy."""

    url: Any = _secret()
    engine: Any = field(default=None, repr=False)

    def __post_init__(self):
        if self.url is not None and not isinstance(self.url, str):
            from sqlalchemy.engine import URL

            if not isinstance(self.url, URL):
                raise TypeError("url must be a string or SQLAlchemy URL")


@_options
class OdbcFileSystemOptions(_DatabaseOperationOptions):
    """ODBC connection settings and row batch size."""

    connection_string: str = field(repr=False, metadata={"json_schema_extra": {"writeOnly": True}})
    user: str | None = ""
    password: str | None = _secret("")
    batch_size: int = 65535

    def __post_init__(self):
        super().__post_init__()
        if not isinstance(self.connection_string, str):
            raise TypeError("connection_string must be a string")
        _check_optional_strings(self, "user", "password")
        if not isinstance(self.batch_size, int) or isinstance(self.batch_size, bool):
            raise TypeError("batch_size must be an integer")


@_options
class SQLiteSinkStorageOptions:
    """A database path for a sink URL that omits the database."""

    database: str | PathLike[str] | None = None

    def __post_init__(self):
        if self.database is not None and not isinstance(self.database, (str, PathLike)):
            raise TypeError("database must be a path or string")


@_options
class PostgresSinkStorageOptions:
    """The sink takes all connection settings directly from the URL."""
