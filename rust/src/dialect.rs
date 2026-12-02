//! SQL syntax implementations, independent of database connection factories.
use crate::{DbError, Dialect, Result};
use sqlparser::dialect::{Dialect as ParserDialect, GenericDialect};
use std::{
    collections::{BTreeMap, BTreeSet},
    sync::{Arc, LazyLock, RwLock},
};

/// SQL syntax supplied by a trusted backend extension.
pub trait SqlDialect: Send + Sync {
    fn parser(&self) -> Box<dyn ParserDialect> {
        Box::new(GenericDialect {})
    }
    fn quote_identifier(&self, identifier: &str) -> Result<String> {
        Ok(format!("\"{}\"", identifier.replace('"', "\"\"")))
    }
    /// `index` is one-based. Values are bound by the database driver separately.
    fn placeholder(&self, _index: usize) -> Result<String> {
        Ok("?".into())
    }
    /// Add pagination to a SELECT whose identifiers and predicate are already validated.
    fn paginate(&self, mut sql: String, limit: Option<u64>, offset: Option<u64>) -> Result<String> {
        if let Some(limit) = limit {
            sql.push_str(&format!(" LIMIT {limit}"));
        }
        if let Some(offset) = offset.filter(|offset| *offset > 0) {
            sql.push_str(&format!(" OFFSET {offset}"));
        }
        Ok(sql)
    }
}

type ProtocolRefs<'a> = Vec<&'a str>;
// FileSystem::protocol borrows a slice of string references. Keep both owned names
// and their references together without leaking dynamically registered names.
self_cell::self_cell!(
    struct ProtocolNames {
        owner: Vec<String>,
        #[covariant]
        dependent: ProtocolRefs,
    }
);

pub struct RegisteredDialect {
    name: String,
    protocols: ProtocolNames,
    pub(crate) implementation: Arc<dyn SqlDialect>,
}
impl std::fmt::Debug for RegisteredDialect {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RegisteredDialect")
            .field("name", &self.name)
            .field("protocols", self.protocols.borrow_owner())
            .finish()
    }
}
impl PartialEq for RegisteredDialect {
    fn eq(&self, other: &Self) -> bool {
        std::ptr::eq(self, other)
    }
}
impl Eq for RegisteredDialect {}
impl RegisteredDialect {
    pub fn name(&self) -> &str {
        &self.name
    }
    pub fn protocols(&self) -> &[&str] {
        self.protocols.borrow_dependent()
    }
}

pub type DialectDiscovery = dyn Fn(&str) -> Result<()> + Send + Sync;
#[derive(Default)]
pub struct DialectRegistry {
    entries: RwLock<BTreeMap<String, Dialect>>,
    discovery: RwLock<Option<Arc<DialectDiscovery>>>,
}
impl DialectRegistry {
    pub fn new() -> Self {
        Self::default()
    }
    pub fn register(
        &self,
        name: &str,
        protocols: Vec<String>,
        implementation: Arc<dyn SqlDialect>,
        replace: bool,
    ) -> Result<()> {
        let name = normalize(name)?;
        if protocols.is_empty() {
            return Err(invalid("a dialect needs at least one protocol"));
        }
        let protocols = protocols
            .iter()
            .map(|p| normalize_protocol(p))
            .collect::<Result<Vec<_>>>()?;
        if protocols.iter().collect::<BTreeSet<_>>().len() != protocols.len() {
            return Err(invalid("duplicate dialect protocols"));
        }
        let entry = Dialect::Registered(Arc::new(RegisteredDialect {
            name: name.clone(),
            protocols: ProtocolNames::new(protocols, |names| {
                names.iter().map(String::as_str).collect()
            }),
            implementation,
        }));
        let old = {
            let mut entries = self.entries.write().unwrap_or_else(|e| e.into_inner());
            if entries.contains_key(&name) && !replace {
                return Err(invalid("dialect is already registered"));
            }
            for (other_name, other) in entries.iter() {
                if other_name != &name
                    && other
                        .protocols()
                        .iter()
                        .any(|p| entry.protocols().contains(p))
                {
                    return Err(invalid(format!(
                        "protocol already belongs to dialect {other_name}"
                    )));
                }
            }
            for builtin in builtins() {
                if builtin.as_str() != name
                    && builtin
                        .protocols()
                        .iter()
                        .any(|p| entry.protocols().contains(p))
                {
                    return Err(invalid(format!(
                        "protocol already belongs to dialect {}",
                        builtin.as_str()
                    )));
                }
            }
            entries.insert(name, entry)
        };
        drop(old);
        Ok(())
    }
    pub fn registered(&self, name: &str) -> Result<bool> {
        Ok(self
            .entries
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .contains_key(&normalize(name)?))
    }
    pub fn get(&self, name: &str) -> Result<Dialect> {
        let name = normalize(name)?;
        let find = || {
            self.entries
                .read()
                .unwrap_or_else(|e| e.into_inner())
                .get(&name)
                .cloned()
        };
        let mut found = find();
        if found.is_none() {
            let discovery = self
                .discovery
                .read()
                .unwrap_or_else(|e| e.into_inner())
                .clone();
            if let Some(discovery) = discovery {
                discovery(&name)?;
            }
            found = find();
        }
        found
            .or_else(|| builtins().into_iter().find(|d| d.as_str() == name))
            .ok_or_else(|| invalid(format!("unknown database dialect: {name}")))
    }
    /// Installed names; does not invoke lazy providers.
    pub fn names(&self) -> Vec<String> {
        let mut names: BTreeSet<String> = builtins().iter().map(|d| d.as_str().into()).collect();
        names.extend(
            self.entries
                .read()
                .unwrap_or_else(|e| e.into_inner())
                .keys()
                .cloned(),
        );
        names.into_iter().collect()
    }
    pub fn set_discovery(&self, discovery: Arc<DialectDiscovery>) {
        let old = self
            .discovery
            .write()
            .unwrap_or_else(|e| e.into_inner())
            .replace(discovery);
        drop(old);
    }
}
fn builtins() -> [Dialect; 4] {
    [
        Dialect::Generic,
        Dialect::Sqlite,
        Dialect::Postgres,
        Dialect::MySql,
    ]
}
pub static DEFAULT_DIALECTS: LazyLock<DialectRegistry> = LazyLock::new(DialectRegistry::new);
pub fn register_dialect(
    name: &str,
    protocols: Vec<String>,
    implementation: Arc<dyn SqlDialect>,
    replace: bool,
) -> Result<()> {
    DEFAULT_DIALECTS.register(name, protocols, implementation, replace)
}
fn invalid(message: impl Into<String>) -> DbError {
    DbError::InvalidArgument(message.into())
}
fn normalize(name: &str) -> Result<String> {
    let name = name.trim().to_ascii_lowercase();
    if name.is_empty()
        || !name
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-')
    {
        return Err(invalid("invalid dialect name"));
    }
    Ok(if name == "postgresql" {
        "postgres".into()
    } else {
        name
    })
}
fn normalize_protocol(protocol: &str) -> Result<String> {
    let name = protocol.trim().to_ascii_lowercase();
    if name.is_empty()
        || !name.bytes().next().unwrap().is_ascii_alphabetic()
        || !name
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'+' | b'-' | b'.'))
    {
        return Err(invalid("invalid dialect protocol"));
    }
    Ok(name)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{insert_sql, select_sql, SelectOptions};
    struct Brackets;
    impl SqlDialect for Brackets {
        fn parser(&self) -> Box<dyn ParserDialect> {
            sqlparser::dialect::dialect_from_str("mssql").unwrap()
        }
        fn quote_identifier(&self, name: &str) -> Result<String> {
            Ok(format!("[{}]", name.replace(']', "]]")))
        }
        fn placeholder(&self, index: usize) -> Result<String> {
            Ok(format!("@p{index}"))
        }
        fn paginate(&self, sql: String, limit: Option<u64>, offset: Option<u64>) -> Result<String> {
            Ok(format!(
                "{sql} ORDER BY (SELECT NULL) OFFSET {} ROWS FETCH NEXT {} ROWS ONLY",
                offset.unwrap_or(0),
                limit.unwrap_or(20)
            ))
        }
    }
    #[test]
    fn custom_syntax_uses_validated_identifiers_predicates_and_parameters() {
        let registry = DialectRegistry::new();
        registry
            .register(
                "example",
                vec!["db+example".into()],
                Arc::new(Brackets),
                false,
            )
            .unwrap();
        let dialect = registry.get(" EXAMPLE ").unwrap();
        let options = SelectOptions {
            columns: vec!["odd]name".into()],
            limit: Some(2),
            offset: Some(3),
            where_clause: Some("[id]>1".into()),
        };
        assert_eq!(select_sql(&dialect, "dbo", "orders", &options).unwrap(), "SELECT [odd]]name] FROM [dbo].[orders] WHERE [id] > 1 ORDER BY (SELECT NULL) OFFSET 3 ROWS FETCH NEXT 2 ROWS ONLY");
        assert_eq!(
            insert_sql(&dialect, "dbo", "orders", &["id".into(), "name".into()], 2).unwrap(),
            "INSERT INTO [dbo].[orders] ([id], [name]) VALUES (@p1, @p2), (@p3, @p4)"
        );
        for input in ["id=1; DELETE FROM orders", "1); DROP TABLE orders;--", ""] {
            assert!(select_sql(
                &dialect,
                "dbo",
                "orders",
                &SelectOptions {
                    where_clause: Some(input.into()),
                    ..Default::default()
                }
            )
            .is_err());
        }
        assert!(crate::quote_identifier(&dialect, "bad\0name").is_err());
        assert!(crate::sql::placeholder(&dialect, 0).is_err());
    }
    #[test]
    fn duplicate_names_protocols_and_replacement_are_atomic() {
        let registry = DialectRegistry::new();
        for protocols in [
            vec![],
            vec!["bad/name".into()],
            vec!["db+x".into(), "DB+X".into()],
            vec!["db+sqlite".into()],
        ] {
            assert!(registry
                .register("example", protocols, Arc::new(Brackets), false)
                .is_err());
        }
        registry
            .register(
                "example",
                vec!["db+example".into()],
                Arc::new(Brackets),
                false,
            )
            .unwrap();
        let retained = registry.get("example").unwrap();
        assert!(registry
            .register(
                "example",
                vec!["db+other".into()],
                Arc::new(Brackets),
                false
            )
            .is_err());
        assert!(registry
            .register(
                "other",
                vec!["db+example".into()],
                Arc::new(Brackets),
                false
            )
            .is_err());
        registry
            .register("example", vec!["db+other".into()], Arc::new(Brackets), true)
            .unwrap();
        assert_eq!(retained.protocols(), &["db+example"]);
        assert_eq!(registry.get("example").unwrap().protocols(), &["db+other"]);
        assert_eq!(registry.get("postgresql").unwrap(), Dialect::Postgres);
        assert!(registry.get("missing").is_err());
        assert!(registry.get("bad/name").is_err());
    }
    #[test]
    fn discovery_can_register_without_holding_registry_locks() {
        let registry = Arc::new(DialectRegistry::new());
        let weak = Arc::downgrade(&registry);
        registry.set_discovery(Arc::new(move |name| {
            weak.upgrade().unwrap().register(
                name,
                vec!["db+lazy".into()],
                Arc::new(Brackets),
                false,
            )
        }));
        assert!(!registry.names().contains(&"lazy".into()));
        assert_eq!(registry.get("lazy").unwrap().protocols(), &["db+lazy"]);
        registry.get("lazy").unwrap();
    }
}
