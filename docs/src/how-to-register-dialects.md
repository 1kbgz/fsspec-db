# How to register a SQL dialect

Implement the syntax needed by your database, then return its registered name from `AbstractDatabase.dialect()`. Keep connection and query execution in the database adapter.

This example uses backtick identifiers and numbered SQLite placeholders:

```python
from fsspec_db import DEFAULT_DIALECTS, SqlDialect, register_dialect

class ExampleDialect(SqlDialect):
    protocols = ("db+example",)
    parser = "sqlite"

    def quote_identifier(self, identifier):
        return "`" + identifier.replace("`", "``") + "`"

    def placeholder(self, index):
        return f"?{index}"

    def paginate(self, sql, limit, offset):
        return DEFAULT_DIALECTS.get("sqlite").paginate(sql, limit, offset)

DIALECT = ExampleDialect()
register_dialect("example", DIALECT)
```

Return `"example"` from your backend's `dialect()` method, then wrap the backend with `AbstractDatabaseFileSystem` or `PyDatabaseFileSystem`. Implement the other methods described in the [Python backend contract](python-backends.md).

Inspect generated SQL through a retained handle:

```python
dialect = DEFAULT_DIALECTS.get("example")
sql = dialect.select_sql(
    "main", "orders",
    columns=["id", "price"],
    where_clause="price > 10",
    limit=20,
    offset=5,
)
assert sql == "SELECT `id`, `price` FROM `main`.`orders` WHERE price > 10 LIMIT 20 OFFSET 5"
```

For lazy discovery, export `DIALECT` from an installed package and declare an entry point:

```toml
[project.entry-points."fsspec_db.dialects"]
example = "my_package.sql:DIALECT"
```

Export the configured instance. Register the filesystem class separately under `fsspec.specs` if users need `fsspec.filesystem("db+example", ...)`.

In Rust, implement `fsspec_db::SqlDialect`, register an `Arc` with the same name and protocols, and resolve the name when constructing the database:

```rust
use std::sync::Arc;
use fsspec_db::{register_dialect, Dialect, SqlDialect};

struct ExampleDialect;
impl SqlDialect for ExampleDialect {}

register_dialect(
    "example",
    vec!["db+example".into()],
    Arc::new(ExampleDialect),
    false,
)?;
let dialect = Dialect::from_name("example")?;
```

This Rust example uses the trait's generic SQL defaults. Override its methods for your database. Store the resolved `dialect` in your `Database` implementation and return a clone from `Database::dialect()`.

See the [registry reference](dialects.md) for replacement behavior, parser selection, and supported operations.
