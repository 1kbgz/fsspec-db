use std::fmt;

use crate::{DbError, Result};

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum DataFormat {
    Parquet,
    Arrow,
    Csv,
    Jsonl,
    Sql,
    Named(String),
}

impl DataFormat {
    pub fn extension(&self) -> &str {
        match self {
            DataFormat::Parquet => "parquet",
            DataFormat::Arrow => "arrow",
            DataFormat::Csv => "csv",
            DataFormat::Jsonl => "jsonl",
            DataFormat::Sql => "sql",
            DataFormat::Named(name) => name,
        }
    }

    pub fn parse(value: &str) -> Option<Self> {
        match value {
            "parquet" => Some(DataFormat::Parquet),
            "arrow" => Some(DataFormat::Arrow),
            "csv" => Some(DataFormat::Csv),
            "jsonl" => Some(DataFormat::Jsonl),
            "sql" => Some(DataFormat::Sql),
            name => fsspec_data::DEFAULT_REGISTRY
                .get(name)
                .ok()
                .map(|_| Self::Named(name.into())),
        }
    }

    pub fn interchange(&self) -> Result<fsspec_data::DataFormat> {
        if *self == Self::Sql {
            return Err(DbError::NotSupported(
                "SQL DDL encoding is handled by DatabaseFs".into(),
            ));
        }
        Ok(fsspec_data::DataFormat::new(self.extension())?)
    }
}

impl fmt::Display for DataFormat {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.extension())
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum DbFacet {
    Columns,
    Indexes,
    Constraints,
    DependsOn,
}

impl DbFacet {
    pub fn as_str(&self) -> &'static str {
        match self {
            DbFacet::Columns => "columns",
            DbFacet::Indexes => "indexes",
            DbFacet::Constraints => "constraints",
            DbFacet::DependsOn => "depends_on",
        }
    }

    pub fn parse(value: &str) -> Option<Self> {
        match value {
            "columns" => Some(DbFacet::Columns),
            "indexes" => Some(DbFacet::Indexes),
            "constraints" => Some(DbFacet::Constraints),
            "depends_on" => Some(DbFacet::DependsOn),
            _ => None,
        }
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum DbPathKind {
    Root,
    Schema,
    Relation,
    Facet {
        facet: DbFacet,
        item: Option<String>,
    },
    RelationData {
        format: DataFormat,
    },
    ViewDefinition,
    /// A key prefix or record under `schema/table/records/`.
    Records {
        key: Vec<String>,
    },
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct DbPath {
    pub schema: Option<String>,
    pub relation: Option<String>,
    pub kind: DbPathKind,
    pub query: Vec<(String, String)>,
}

impl DbPath {
    pub fn root() -> Self {
        Self {
            schema: None,
            relation: None,
            kind: DbPathKind::Root,
            query: Vec::new(),
        }
    }

    pub fn parse(path: &str) -> Result<Self> {
        let stripped = strip_protocol(path);
        let (path_part, query) = split_query(&stripped);
        let clean = normalize_path(path_part);
        if clean == "/" {
            return Ok(Self {
                query,
                ..Self::root()
            });
        }

        let parts: Vec<&str> = clean.trim_start_matches('/').split('/').collect();
        match parts.as_slice() {
            [schema] => Ok(Self {
                schema: Some((*schema).to_string()),
                relation: None,
                kind: DbPathKind::Schema,
                query,
            }),
            [schema, relation_part] => {
                if let Some((relation, format)) = split_relation_format(relation_part)? {
                    return Ok(Self {
                        schema: Some((*schema).to_string()),
                        relation: Some(relation),
                        kind: DbPathKind::RelationData { format },
                        query,
                    });
                }
                Ok(Self {
                    schema: Some((*schema).to_string()),
                    relation: Some((*relation_part).to_string()),
                    kind: DbPathKind::Relation,
                    query,
                })
            }
            [schema, relation, "records", key @ ..] => Ok(Self {
                schema: Some((*schema).to_string()),
                relation: Some((*relation).to_string()),
                kind: DbPathKind::Records {
                    key: key.iter().map(|segment| segment.to_string()).collect(),
                },
                query,
            }),
            [schema, relation, "definition.sql"] => Ok(Self {
                schema: Some((*schema).to_string()),
                relation: Some((*relation).to_string()),
                kind: DbPathKind::ViewDefinition,
                query,
            }),
            [schema, relation, facet] => {
                let facet = DbFacet::parse(facet).ok_or_else(|| {
                    DbError::InvalidArgument(format!("unknown database path facet: {facet}"))
                })?;
                Ok(Self {
                    schema: Some((*schema).to_string()),
                    relation: Some((*relation).to_string()),
                    kind: DbPathKind::Facet { facet, item: None },
                    query,
                })
            }
            [schema, relation, facet, item] => {
                let facet = DbFacet::parse(facet).ok_or_else(|| {
                    DbError::InvalidArgument(format!("unknown database path facet: {facet}"))
                })?;
                Ok(Self {
                    schema: Some((*schema).to_string()),
                    relation: Some((*relation).to_string()),
                    kind: DbPathKind::Facet {
                        facet,
                        item: Some((*item).to_string()),
                    },
                    query,
                })
            }
            _ => Err(DbError::InvalidArgument(format!(
                "unsupported database path: {path}"
            ))),
        }
    }

    pub fn to_path(&self) -> String {
        let mut path = match (&self.schema, &self.relation, &self.kind) {
            (_, _, DbPathKind::Root) => "/".to_string(),
            (Some(schema), _, DbPathKind::Schema) => format!("/{schema}"),
            (Some(schema), Some(relation), DbPathKind::Relation) => {
                format!("/{schema}/{relation}")
            }
            (Some(schema), Some(relation), DbPathKind::Facet { facet, item }) => {
                let base = format!("/{schema}/{relation}/{}", facet.as_str());
                match item {
                    Some(item) => format!("{base}/{item}"),
                    None => base,
                }
            }
            (Some(schema), Some(relation), DbPathKind::RelationData { format }) => {
                format!("/{schema}/{relation}.{}", format.extension())
            }
            (Some(schema), Some(relation), DbPathKind::ViewDefinition) => {
                format!("/{schema}/{relation}/definition.sql")
            }
            (Some(schema), Some(relation), DbPathKind::Records { key }) => {
                Self::records_path(schema, relation, key)
            }
            _ => "/".to_string(),
        };

        if !self.query.is_empty() {
            let query = self
                .query
                .iter()
                .map(|(key, value)| format!("{key}={value}"))
                .collect::<Vec<_>>()
                .join("&");
            path.push('?');
            path.push_str(&query);
        }
        path
    }

    pub fn schema_path(schema: &str) -> String {
        format!("/{schema}")
    }

    pub fn relation_path(schema: &str, relation: &str) -> String {
        format!("/{schema}/{relation}")
    }

    pub fn facet_path(schema: &str, relation: &str, facet: DbFacet) -> String {
        format!("/{schema}/{relation}/{}", facet.as_str())
    }

    pub fn facet_item_path(schema: &str, relation: &str, facet: DbFacet, item: &str) -> String {
        format!("/{schema}/{relation}/{}/{item}", facet.as_str())
    }

    pub fn relation_data_path(schema: &str, relation: &str, format: DataFormat) -> String {
        format!("/{schema}/{relation}.{}", format.extension())
    }

    pub fn view_definition_path(schema: &str, relation: &str) -> String {
        format!("/{schema}/{relation}/definition.sql")
    }

    pub fn records_path(schema: &str, relation: &str, key: &[String]) -> String {
        let mut path = format!("/{schema}/{relation}/records");
        for segment in key {
            path.push('/');
            path.push_str(segment);
        }
        path
    }
}

fn strip_protocol(path: &str) -> String {
    match path.split_once("://") {
        Some((_, rest)) => rest.to_string(),
        None => path.to_string(),
    }
}

fn split_query(path: &str) -> (&str, Vec<(String, String)>) {
    let Some((path_part, query_part)) = path.split_once('?') else {
        return (path, Vec::new());
    };
    let query = query_part
        .split('&')
        .filter(|part| !part.is_empty())
        .map(|part| match part.split_once('=') {
            Some((key, value)) => (percent_decode(key), percent_decode(value)),
            None => (percent_decode(part), String::new()),
        })
        .collect();
    (path_part, query)
}

/// Decode an `application/x-www-form-urlencoded` query component, matching the
/// behaviour of Python's `urllib.parse.parse_qsl`: `+` becomes a space and
/// `%XX` escapes are decoded as bytes (UTF-8, lossy on invalid sequences). This
/// is required because the native backends receive the raw path (including the
/// query string) and parse it here rather than in Python.
fn percent_decode(input: &str) -> String {
    let bytes = input.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        match bytes[i] {
            b'+' => {
                out.push(b' ');
                i += 1;
            }
            b'%' if i + 2 < bytes.len() => {
                let hi = (bytes[i + 1] as char).to_digit(16);
                let lo = (bytes[i + 2] as char).to_digit(16);
                match (hi, lo) {
                    (Some(hi), Some(lo)) => {
                        out.push((hi * 16 + lo) as u8);
                        i += 3;
                    }
                    _ => {
                        out.push(b'%');
                        i += 1;
                    }
                }
            }
            byte => {
                out.push(byte);
                i += 1;
            }
        }
    }
    String::from_utf8_lossy(&out).into_owned()
}

fn normalize_path(path: &str) -> String {
    let trimmed = path.trim();
    if trimmed.is_empty() || trimmed == "/" {
        return "/".to_string();
    }
    let collapsed = trimmed
        .split('/')
        .filter(|part| !part.is_empty())
        .collect::<Vec<_>>()
        .join("/");
    if collapsed.is_empty() {
        "/".to_string()
    } else {
        format!("/{collapsed}")
    }
}

fn split_relation_format(value: &str) -> Result<Option<(String, DataFormat)>> {
    if let Some(relation) = value.strip_suffix(".sql") {
        return Ok(Some((relation.into(), DataFormat::Sql)));
    }
    let Some(format) = fsspec_data::DEFAULT_REGISTRY.from_path(value)? else {
        return Ok(None);
    };
    let descriptor = fsspec_data::DEFAULT_REGISTRY.get(&format)?.descriptor();
    let lower = value.to_ascii_lowercase();
    let suffix = descriptor
        .suffixes
        .iter()
        .filter(|s| lower.ends_with(&format!(".{s}")))
        .max_by_key(|s| s.len())
        .ok_or_else(|| DbError::InvalidArgument("codec suffix changed during lookup".into()))?;
    let format = match format {
        fsspec_data::DataFormat::Arrow => DataFormat::Arrow,
        fsspec_data::DataFormat::Parquet => DataFormat::Parquet,
        fsspec_data::DataFormat::Csv => DataFormat::Csv,
        fsspec_data::DataFormat::JsonLines => DataFormat::Jsonl,
        format => DataFormat::Named(format.as_str().into()),
    };
    Ok(Some((
        value[..value.len() - suffix.len() - 1].into(),
        format,
    )))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_root() {
        assert_eq!(DbPath::parse("/").unwrap(), DbPath::root());
        assert_eq!(DbPath::parse("db://").unwrap(), DbPath::root());
    }

    #[test]
    fn parses_relation_data_with_query() {
        let path = DbPath::parse("/main/users.parquet?limit=10&columns=id,name").unwrap();
        assert_eq!(path.schema.as_deref(), Some("main"));
        assert_eq!(path.relation.as_deref(), Some("users"));
        assert_eq!(
            path.kind,
            DbPathKind::RelationData {
                format: DataFormat::Parquet
            }
        );
        assert_eq!(
            path.to_path(),
            "/main/users.parquet?limit=10&columns=id,name"
        );
    }

    #[test]
    fn decodes_percent_encoded_query() {
        let path =
            DbPath::parse("/main/users.arrow?where=id%20%3E%200%20AND%20name%3D%27a%27").unwrap();
        assert_eq!(
            path.query,
            vec![("where".to_string(), "id > 0 AND name='a'".to_string())]
        );

        // `+` decodes to a space, matching `urllib.parse.parse_qsl`.
        let plus = DbPath::parse("/main/users.arrow?where=a+b").unwrap();
        assert_eq!(plus.query, vec![("where".to_string(), "a b".to_string())]);
    }

    #[test]
    fn parses_facet_item_roundtrip() {
        let path = DbPath::parse("db://main/users/columns/id").unwrap();
        assert_eq!(
            path,
            DbPath {
                schema: Some("main".to_string()),
                relation: Some("users".to_string()),
                kind: DbPathKind::Facet {
                    facet: DbFacet::Columns,
                    item: Some("id".to_string())
                },
                query: Vec::new()
            }
        );
        assert_eq!(path.to_path(), "/main/users/columns/id");
    }

    #[test]
    fn parses_records_key_roundtrip() {
        let path = DbPath::parse("db://main/kv/records/ns/a%2Fb").unwrap();
        assert_eq!(
            path.kind,
            DbPathKind::Records {
                key: vec!["ns".to_string(), "a%2Fb".to_string()]
            }
        );
        assert_eq!(path.to_path(), "/main/kv/records/ns/a%2Fb");

        let root = DbPath::parse("/main/kv/records").unwrap();
        assert_eq!(root.kind, DbPathKind::Records { key: Vec::new() });
    }

    #[test]
    fn collapses_repeated_slashes() {
        let path = DbPath::parse("//main///users//columns/id").unwrap();
        assert_eq!(path.to_path(), "/main/users/columns/id");
    }
}
