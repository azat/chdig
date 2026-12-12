use super::{ClickHouse, Columns};
use anyhow::{Result, anyhow};
use clickhouse_rs::types::{Complex, Row};
use engine_parser::Target;
use regex::Regex;
use std::collections::{BTreeMap, BTreeSet};

#[derive(Clone, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub struct RelatedTable {
    pub relation: String,
    pub database: String,
    pub table: String,
    pub engine: String,
    pub host: String,
    pub uuid: String,
}

pub struct RelatedTables {
    pub tables: Vec<RelatedTable>,
    /// The table's engine points somewhere that could not be parsed from engine_full.
    pub unresolved_target: bool,
}

#[derive(Clone, Eq, Ord, PartialEq, PartialOrd)]
struct TableId {
    host: String,
    database: String,
    name: String,
}

impl TableId {
    fn new(host: &str, database: &str, name: &str) -> Self {
        Self {
            host: host.into(),
            database: database.into(),
            name: name.into(),
        }
    }

    fn from_row(row: &Row<'_, Complex>) -> Result<Self> {
        Ok(Self::new(
            row.get("host")?,
            row.get("database")?,
            row.get("name")?,
        ))
    }
}

struct Table {
    engine: String,
    uuid: String,
    is_dictionary: bool,
    unresolved_target: bool,
    neighbors: BTreeSet<(String, TableId)>,
}

#[derive(Default)]
pub struct TableCatalog {
    tables: BTreeMap<TableId, Table>,
}

// Worker events are logged with Debug; don't dump the entire catalog.
impl std::fmt::Debug for TableCatalog {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("TableCatalog")
            .field("tables", &self.tables.len())
            .finish_non_exhaustive()
    }
}

impl TableCatalog {
    fn insert(&mut self, row: &Row<'_, Complex>, dictionary: bool) -> Result<()> {
        let table = self.tables.entry(TableId::from_row(row)?).or_insert(Table {
            engine: row.get("engine")?,
            uuid: row.get("uuid")?,
            is_dictionary: false,
            unresolved_target: false,
            neighbors: BTreeSet::new(),
        });
        table.is_dictionary |= dictionary;
        Ok(())
    }

    fn link(&mut self, from: &TableId, to: &TableId, forward: &str, reverse: &str) {
        if from == to {
            return;
        }
        let Some(target) = self.tables.get_mut(to) else {
            return;
        };
        target.neighbors.insert((reverse.into(), from.clone()));
        self.tables
            .get_mut(from)
            .unwrap()
            .neighbors
            .insert((forward.into(), to.clone()));
    }

    pub fn related_tables(
        &self,
        database: &str,
        name: &str,
        host: Option<&str>,
    ) -> Result<RelatedTables> {
        let host = host.filter(|h| !h.is_empty());
        let (_, selected) = self
            .tables
            .iter()
            .find(|(id, _)| {
                id.database == database && id.name == name && host.is_none_or(|h| h == id.host)
            })
            .ok_or_else(|| anyhow!("Table {database}.{name} is no longer in the catalog"))?;
        let mut tables: Vec<_> = selected
            .neighbors
            .iter()
            .map(|(relation, id)| {
                let table = &self.tables[id];
                RelatedTable {
                    relation: relation.clone(),
                    database: id.database.clone(),
                    table: id.name.clone(),
                    engine: table.engine.clone(),
                    host: id.host.clone(),
                    uuid: table.uuid.clone(),
                }
            })
            .collect();
        tables.sort();
        Ok(RelatedTables {
            tables,
            unresolved_target: selected.unresolved_target,
        })
    }

    fn link_views(&mut self, rows: &Columns) -> Result<()> {
        // Newer servers only; the catalog query selects them when present.
        let has_target = rows.get_column("target_table").is_ok();
        let has_owner = rows.get_column("owner_table").is_ok();
        for row in rows.rows() {
            let id = TableId::from_row(&row)?;
            let dbs: Vec<String> = row.get("dependencies_database")?;
            let views: Vec<String> = row.get("dependencies_table")?;
            for (db, view) in dbs.iter().zip(views) {
                let view = TableId::new(&id.host, db, &view);
                if let Some(table) = self.tables.get(&view) {
                    let label = format!("dependent {}", table.engine);
                    self.link(&id, &view, &label, "view source");
                }
            }
            if has_target {
                let dest = TableId::new(
                    &id.host,
                    row.get("target_database")?,
                    row.get("target_table")?,
                );
                self.link(&id, &dest, "mv target", "mv writing here");
            }
            if has_owner {
                let owner = TableId::new(&id.host, &id.database, row.get("owner_table")?);
                self.link(&id, &owner, "owner", "inner");
            }
        }
        Ok(())
    }

    fn link_definitions(&mut self, rows: &Columns, cluster: Option<&str>) -> Result<()> {
        let hosts: BTreeSet<String> = self.tables.keys().map(|id| id.host.clone()).collect();
        for row in rows.rows() {
            let id = TableId::from_row(&row)?;
            // Created after the main catalog query.
            if !self.tables.contains_key(&id) {
                continue;
            }
            let local = |db: &str, name: &str| TableId::new(&id.host, db, name);
            let engine: &str = row.get("engine")?;
            let full: &str = row.get("engine_full")?;
            if full.is_empty() {
                continue;
            }
            let forward = format!("{engine} target");
            let reverse = format!("<- {engine}");
            match Target::parse(full, &id.database) {
                Some(Target::Table {
                    cluster: target_cluster,
                    database,
                    table,
                }) => {
                    if target_cluster.is_some() && target_cluster.as_deref() == cluster {
                        for host in &hosts {
                            let target = TableId::new(host, &database, &table);
                            self.link(&id, &target, &forward, &reverse);
                        }
                    } else {
                        self.link(&id, &local(&database, &table), &forward, &reverse);
                    }
                }
                Some(Target::Dictionary(dict)) => {
                    let (db, name) = dict.split_once('.').unwrap_or((&id.database, &dict));
                    // ClickHouse looks up XML dictionaries before DDL dictionaries.
                    for target in [local("", &dict), local(db, name)] {
                        if self.tables.get(&target).is_some_and(|t| t.is_dictionary) {
                            self.link(&id, &target, &forward, &reverse);
                            break;
                        }
                    }
                }
                Some(Target::Merge { database, table }) => {
                    // Like Merge's re2, a dot doesn't match a newline by default.
                    let (Ok(database), Ok(table)) = (Regex::new(&database), Regex::new(&table))
                    else {
                        self.tables.get_mut(&id).unwrap().unresolved_target = true;
                        continue;
                    };
                    // XML dictionaries (empty database) aren't tables Merge can read.
                    let targets: Vec<_> = self
                        .tables
                        .keys()
                        .filter(|t| {
                            t.host == id.host
                                && !t.database.is_empty()
                                && database.is_match(&t.database)
                                && table.is_match(&t.name)
                        })
                        .cloned()
                        .collect();
                    for target in &targets {
                        self.link(&id, target, &forward, &reverse);
                    }
                }
                None => self.tables.get_mut(&id).unwrap().unresolved_target = true,
            }
        }
        Ok(())
    }
}

impl ClickHouse {
    pub async fn load_table_catalog(&self, selected_host: Option<&String>) -> Result<TableCatalog> {
        let tables = self.get_table_name_no_history("tables");
        let dictionaries = self.get_table_name_no_history("dictionaries");
        let filter = self.get_host_filter_clause(selected_host);
        // COLUMNS selects only the metadata present on this server.
        let rows = self.execute(format!(
            "SELECT DISTINCT hostName() AS host, database, name, engine, toString(uuid) AS uuid,
                    COLUMNS('^(dependencies_database|dependencies_table|target_database|target_table|owner_table)$')
             FROM {tables} WHERE 1 {filter}"
        )).await?;
        let mut catalog = TableCatalog::default();
        for row in rows.rows() {
            catalog.insert(&row, false)?;
        }
        let dicts = self.execute(format!(
            "SELECT DISTINCT hostName() AS host, database, name, 'Dictionary' AS engine, toString(uuid) AS uuid
             FROM {dictionaries} WHERE 1 {filter}"
        )).await?;
        for row in dicts.rows() {
            catalog.insert(&row, true)?;
        }
        catalog.link_views(&rows)?;

        // engine_full renders each table's CREATE query, which is slow with many
        // tables (metadata may live in Keeper). The engine filter is applied
        // before rendering, so only fetch it for the engines that are parsed.
        let definitions = self
            .execute(format!(
                "SELECT DISTINCT hostName() AS host, database, name, engine, engine_full
             FROM {tables}
             WHERE engine IN ('Distributed', 'Buffer', 'Alias', 'Merge', 'Dictionary') {filter}"
            ))
            .await?;
        catalog.link_definitions(&definitions, self.opts().cluster.as_deref())?;
        Ok(catalog)
    }
}

/// Extracts the target of a table engine from `engine_full`.
mod engine_parser {
    use crate::sql_lexer::{Lexer, TokenType};
    use TokenType::*;

    #[derive(Debug, PartialEq)]
    pub(super) enum Target {
        Table {
            cluster: Option<String>,
            database: String,
            table: String,
        },
        /// Regular expressions for the database and table names.
        Merge {
            database: String,
            table: String,
        },
        Dictionary(String),
    }

    type Tokens<'a> = &'a [(TokenType, &'a str)];

    impl Target {
        /// Ignores unrelated arguments such as the Distributed sharding key,
        /// which can be arbitrary SQL.
        pub(super) fn parse(input: &str, own_database: &str) -> Option<Self> {
            let tokens: Vec<_> = Lexer::new(input)
                .filter(|t| t.is_significant())
                .map(|t| (t.token_type, &input[t.begin..t.end]))
                .collect();
            let [(BareWord, engine), (OpeningRoundBracket, _), args @ ..] = tokens.as_slice()
            else {
                return None;
            };
            let mut args = args;
            match *engine {
                "Distributed" | "Buffer" => {
                    let cluster = if *engine == "Distributed" {
                        let cluster = name(&mut args)?;
                        take(&mut args, Comma)?;
                        Some(cluster)
                    } else {
                        None
                    };
                    let database = name(&mut args)?;
                    take(&mut args, Comma)?;
                    let table = name(&mut args)?;
                    argument_end(args)?;
                    // A Distributed replica's default database isn't in engine_full.
                    if database.is_empty() {
                        return None;
                    }
                    Some(Self::Table {
                        cluster,
                        database,
                        table,
                    })
                }
                "Alias" => {
                    let first = name(&mut args)?;
                    let (database, table) = if take(&mut args, Comma).is_some() {
                        (first, name(&mut args)?)
                    } else if let Some((database, table)) = first.split_once('.') {
                        (database.into(), table.into())
                    } else {
                        (own_database.into(), first)
                    };
                    take(&mut args, ClosingRoundBracket)?;
                    Some(Self::Table {
                        cluster: None,
                        database,
                        table,
                    })
                }
                "Merge" => {
                    let regexp_database = matches!(args, [(BareWord, func), (OpeningRoundBracket, _), ..] if func.eq_ignore_ascii_case("REGEXP"));
                    if regexp_database {
                        args = &args[2..];
                    }
                    let database = name(&mut args)?;
                    if regexp_database {
                        take(&mut args, ClosingRoundBracket)?;
                    }
                    take(&mut args, Comma)?;
                    let table = name(&mut args)?;
                    take(&mut args, ClosingRoundBracket)?;
                    let database = if regexp_database {
                        database
                    } else {
                        format!(r"\A{}\z", regex::escape(&database))
                    };
                    Some(Self::Merge { database, table })
                }
                "Dictionary" => {
                    let dictionary = name(&mut args)?;
                    take(&mut args, ClosingRoundBracket)?;
                    Some(Self::Dictionary(dictionary))
                }
                _ => None,
            }
        }
    }

    fn take<'a>(args: &mut Tokens<'a>, expected: TokenType) -> Option<&'a str> {
        let (&(kind, text), rest) = args.split_first()?;
        if kind != expected {
            return None;
        }
        *args = rest;
        Some(text)
    }

    fn argument_end(args: Tokens<'_>) -> Option<()> {
        matches!(args.first(), Some((Comma | ClosingRoundBracket, _))).then_some(())
    }

    fn name(args: &mut Tokens<'_>) -> Option<String> {
        let mut value = atom(args)?;
        while take(args, Dot).is_some() {
            value.push('.');
            value.push_str(&atom(args)?);
        }
        Some(value)
    }

    fn atom(args: &mut Tokens<'_>) -> Option<String> {
        if let Some(word) = take(args, BareWord) {
            return Some(word.to_owned());
        }
        let text = take(args, StringLiteral).or_else(|| take(args, QuotedIdentifier))?;
        let quote = text.chars().next()?;
        if !matches!(quote, '\'' | '`' | '"') {
            return None;
        }
        let mut chars = text.strip_prefix(quote)?.strip_suffix(quote)?.chars();
        let mut value = String::new();
        while let Some(c) = chars.next() {
            if c == quote {
                chars.next()?; // doubled delimiter
            } else if c == '\\' {
                value.push(match chars.next()? {
                    '0' => '\0',
                    'a' => '\x07',
                    'b' => '\x08',
                    'e' => '\x1b',
                    'f' => '\x0c',
                    'n' => '\n',
                    'r' => '\r',
                    't' => '\t',
                    'v' => '\x0b',
                    escaped @ ('\\' | '"' | '\'' | '`') => escaped,
                    _ => return None,
                });
                continue;
            }
            value.push(c);
        }
        Some(value)
    }

    #[cfg(test)]
    mod tests {
        use super::*;

        #[test]
        fn table_arguments() {
            for (engine, db, table) in [
                ("Alias(local)", "own", "local"),
                ("Alias('another.local')", "another", "local"),
                (r#"Alias("other db", `a``b`)"#, "other db", "a`b"),
                (
                    r"Buffer('a\\b', 'it''s, a table', 1, 2)",
                    r"a\b",
                    "it's, a table",
                ),
            ] {
                assert_eq!(
                    Target::parse(engine, "own"),
                    Some(Target::Table {
                        cluster: None,
                        database: db.into(),
                        table: table.into()
                    })
                );
            }
            assert_eq!(
                Target::parse(
                    "Distributed('c', `db`, t, cityHash64(x, y), 'policy')",
                    "own"
                ),
                Some(Target::Table {
                    cluster: Some("c".into()),
                    database: "db".into(),
                    table: "t".into()
                })
            );
            assert_eq!(
                Target::parse("Dictionary(db.dict)", "own"),
                Some(Target::Dictionary("db.dict".into()))
            );
            assert_eq!(
                Target::parse(r"Merge(REGEXP('^db'), '^t\\.\\d')", "own"),
                Some(Target::Merge {
                    database: "^db".into(),
                    table: r"^t\.\d".into()
                })
            );
            assert_eq!(
                Target::parse("Merge('db.1', '.*')", "own"),
                Some(Target::Merge {
                    database: r"\Adb\.1\z".into(),
                    table: ".*".into(),
                })
            );
            for engine in [
                "Buffer(currentDatabase(), 't', 1)",
                "Alias(concat('d', 'b'), t)",
                "Distributed(c, db)",
                "Distributed(c, '', remote_table, rand())",
                "Merge(db, concat('^', 't'))",
            ] {
                assert_eq!(Target::parse(engine, "own"), None);
            }
        }
    }
}
