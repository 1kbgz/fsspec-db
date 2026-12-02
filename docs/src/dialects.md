# SQL dialect registry

A dialect defines SQL syntax used for path reads and SQL helper functions. Database implementations provide connections, metadata, query execution, parameter binding, and inserts.

## Registrations

Python exports `SqlDialect`, `DialectRegistry`, `DEFAULT_DIALECTS`, and `register_dialect(name, implementation, replace=False)`. Built-in names are `generic`, `sqlite`, `postgres`, and `mysql`; `postgresql` is an alias of `postgres`. Names are trimmed, lowercased, and limited to ASCII letters, digits, hyphens, and underscores.

`DialectRegistry(discover_entry_points=True)` creates an independent registry. Python backend adapters resolve names through `DEFAULT_DIALECTS` at construction. The Rust bridge and direct Python adapter retain the resulting implementation. Replacement affects later lookups; a new filesystem may require `skip_instance_cache=True` because fsspec caches instances.

Lookup order is explicit registrations, lazy entry points in `fsspec_db.dialects`, then built-ins. Entry points export implementation objects. `names()` lists installed names without loading entry points. Duplicate explicit names require `replace=True`; duplicate entry points for a requested name, failed imports, recursive lookups, and callback failures raise errors. A failed provider does not fall back to a built-in.

A registration includes at least one unique protocol. Protocols follow URL scheme syntax and are normalized to lowercase. A protocol belonging to another registered dialect or built-in cannot be reassigned. The first protocol is the native filesystem's canonical protocol for `unstrip_protocol`.

Registering a dialect does not register a database connection factory or an fsspec filesystem class. Python adapters still require `fsspec.register_implementation` or `fsspec.specs` entry points; Rust connection factories use the fsspec-rs filesystem registry. A dialect's protocol list describes a native `DatabaseFs` instance. Python filesystem subclasses retain their own `protocol` declarations.

## Python implementation contract

`SqlDialect` provides generic double-quote escaping, `?` placeholders, and LIMIT/OFFSET pagination. Its default protocol is `db` and parser is `generic`. Custom implementations provide their own protocols and override syntax as needed.

| Member                         | Contract                                                                                                        |
| ------------------------------ | --------------------------------------------------------------------------------------------------------------- |
| `protocols`                    | Nonempty sequence of unique URL schemes                                                                         |
| `parser`                       | Parser name accepted by the linked Rust sqlparser, such as `generic`, `sqlite`, `postgres`, `mysql`, or `mssql` |
| `quote_identifier(identifier)` | Return an escaped SQL identifier                                                                                |
| `placeholder(index)`           | Return a bind placeholder; indices start at one                                                                 |
| `paginate(sql, limit, offset)` | Return a SELECT with pagination; either bound can be `None`                                                     |

The parser and protocols are copied when registering. The implementation object is retained for callbacks and should be treated as immutable. Callbacks may run concurrently and must handle their own mutable state.

Path reads quote projection and relation identifiers, parse predicates as single expressions, reject trailing tokens, and serialize predicates from the AST before pagination. Empty identifiers and identifiers containing NUL fail before quoting callbacks. `paginate` receives the assembled SELECT, including its WHERE clause. Offset zero is normalized to `None`; limit zero remains zero.

Plugins are trusted code: their quoting and pagination output is executed by the backend. The parser validates user predicates, not arbitrary SQL returned by plugin callbacks. Parser selection does not add a driver or guarantee support for that database's full SQL grammar.

## Configured handles

`registry.get(name)` returns a retained handle with `name` and `protocols` attributes and these methods:

- `quote_identifier(identifier)`
- `placeholder(index)`
- `validate_predicate(predicate)`
- `select_sql(schema, relation, *, columns=[], limit=None, offset=None, where_clause=None)`
- `insert_sql(schema, relation, columns, rows)`
- `paginate(sql, limit, offset)`

`select_sql` validates and canonicalizes `where_clause`. `insert_sql` constructs a standard multi-row VALUES statement with dialect placeholders; values are bound by the driver separately. `paginate` accepts trusted SQL assembled by its caller.

`AbstractDatabase.dialect()` returns a registered name. Both `AbstractDatabaseFileSystem` and `PyDatabaseFileSystem` use the native SQL builder for path projection, predicates, and pagination. The direct adapter calls backend methods in Python. Empty predicates, unknown query parameters, and invalid numeric limits fail before query execution.

## Rust

`SqlDialect: Send + Sync` supplies `parser`, `quote_identifier`, `placeholder`, and `paginate`. `parser` returns a boxed sqlparser dialect. Other methods return `fsspec_db::Result`, so backend errors propagate without fallback.

`DialectRegistry::register(name, protocols, Arc<dyn SqlDialect>, replace)` installs an implementation. `Dialect::from_name` uses `DEFAULT_DIALECTS`; local registries return retained `Dialect` handles through `get`. A `Database` implementation resolves its dialect during initialization and returns a clone from `dialect()`. `DatabaseFs` retains the handle when constructed.

Legacy `Dialect::{Generic, Sqlite, Postgres, MySql}` variants retain fixed behavior. The bundled native drivers continue using those variants. Replacing a registry entry affects name-based resolution, including Python-defined backends, but does not change bundled native drivers. `Dialect::Registered` is the extension variant, and `Dialect::as_str()` now returns a string borrowed from the handle.

`SelectOptions::from_query` parses path query fields; `select_sql` validates the predicate before emission. `sql::placeholder` returns a fallible result, including failures from plugins. Native record-prefix ordering and record upserts remain supported only for built-in dialect variants; a custom dialect returns `NotSupported` for those operations. Backend-specific DDL type mappings, rename syntax, and insertion execution are outside this registry.

Python and Rust callbacks in the fsspec-db extension share its default registry. Independently linked Rust copies have separate registries; no cross-library dialect-registry C ABI is provided.

See [how to register a SQL dialect](how-to-register-dialects.md).
