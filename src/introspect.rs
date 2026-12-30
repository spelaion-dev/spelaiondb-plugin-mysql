//! MySQL/MariaDB catalog (`information_schema`) for the explorer, autocompletion and the MCP
//! server. In MySQL a "schema" is a database.

use std::collections::HashMap;

use spelaion_driver_api::{
    ColumnInfo, ConstraintInfo, ConstraintKind, DriverError, ForeignKeyInfo, IndexInfo, LikeFilter,
    ObjectInfo, ObjectKind, ReferencingKey, Result, SchemaColumn, SchemaInfo, TableInfo,
};

use crate::{Flavor, MysqlConnection, Server};

/// A row of the catalog, as text.
pub(crate) type Row = Vec<Option<String>>;

const SYSTEM_SCHEMAS: &[&str] = &["information_schema", "mysql", "performance_schema", "sys"];

pub(crate) fn text(row: &[Option<String>], i: usize) -> String {
    row.get(i).cloned().flatten().unwrap_or_default()
}

pub(crate) fn opt(row: &[Option<String>], i: usize) -> Option<String> {
    row.get(i).cloned().flatten().filter(|s| !s.is_empty())
}

/// The error says a catalog table itself is missing (`information_schema.check_constraints`):
/// MySQL before 8.0.16 has none (it parsed CHECK constraints and ignored them), nor do servers
/// that speak MySQL's protocol without that catalog (SingleStore, StarRocks; SpelaionDB's
/// SDB-170), nor does GreptimeDB have every one. Each words it its own way and with its own code.
/// A permission error or any other failure is not this.
pub(crate) fn missing_catalog_table(error: &DriverError, table: &str) -> bool {
    let DriverError::Database { message, .. } = error else {
        return false;
    };
    let message = message.to_ascii_lowercase();
    message.contains(table)
        && ["unknown table", "doesn't exist", "table not found"]
            .iter()
            .any(|words| message.contains(words))
}

/// `like` as SQL over `column`, its patterns appended to `params` as `?` (ADR-025).
pub(crate) fn like_sql(like: &LikeFilter, column: &str, params: &mut Vec<String>) -> String {
    like.sql(column, |pattern| {
        params.push(pattern.to_string());
        "?".to_string()
    })
}

pub(crate) async fn list_schemas(
    conn: &MysqlConnection,
    like: &LikeFilter,
) -> Result<Vec<SchemaInfo>> {
    let mut params = Vec::new();
    let narrow = like_sql(like, "schema_name", &mut params);
    let rows = conn
        .rows(
            &format!(
                "select schema_name from information_schema.schemata where true{narrow} \
                 order by schema_name"
            ),
            params,
        )
        .await?;
    let mut schemas: Vec<SchemaInfo> = rows
        .iter()
        .map(|row| {
            let name = text(row, 0);
            SchemaInfo {
                system: SYSTEM_SCHEMAS.contains(&name.to_ascii_lowercase().as_str()),
                name,
            }
        })
        .collect();
    schemas.sort_by(|a, b| (a.system, &a.name).cmp(&(b.system, &b.name)));
    Ok(schemas)
}

/// MariaDB's sequences are tables to `information_schema`; they have a folder of their own.
const OBJECTS_SQL: &str = "select table_schema, table_name, table_type, table_rows, table_comment
     from information_schema.tables where table_schema = ? and table_type <> 'SEQUENCE'";

fn object(row: &[Option<String>]) -> ObjectInfo {
    let kind = match text(row, 2).as_str() {
        "VIEW" | "SYSTEM VIEW" => ObjectKind::View,
        // BASE TABLE, SYSTEM VERSIONED (MariaDB)…
        _ => ObjectKind::Table,
    };
    ObjectInfo {
        schema: text(row, 0),
        name: text(row, 1),
        kind,
        // `table_rows` is InnoDB's estimate (cheap; not a `count(*)`); null for views.
        estimated_rows: opt(row, 3).and_then(|n| n.parse().ok()),
        comment: opt(row, 4),
    }
}

pub(crate) async fn list_objects(
    conn: &MysqlConnection,
    schema: &str,
    like: &LikeFilter,
) -> Result<Vec<ObjectInfo>> {
    let mut params = vec![schema.to_string()];
    let narrow = like_sql(like, "table_name", &mut params);
    let rows = conn
        .rows(
            &format!("{OBJECTS_SQL}{narrow} order by table_name"),
            params,
        )
        .await?;
    Ok(rows.iter().map(|row| object(row)).collect())
}

/// Every column of the schema's tables and views.
pub(crate) async fn list_columns(
    conn: &MysqlConnection,
    schema: &str,
) -> Result<Vec<SchemaColumn>> {
    let rows = conn
        .rows(
            "select table_name, column_name, column_type
             from information_schema.columns
             where table_schema = ?
             order by table_name, ordinal_position",
            vec![schema.to_string()],
        )
        .await?;
    Ok(rows
        .iter()
        .map(|row| SchemaColumn {
            table: text(row, 0),
            name: text(row, 1),
            native_type: text(row, 2),
        })
        .collect())
}

/// The index GreptimeDB lists for a table's time column.
const TIME_INDEX: &str = "TIME INDEX";

/// The columns that identify one row of a GreptimeDB table. A table keeps one row per primary
/// key and time index (a later insert replaces it), so both together are its identity; an
/// append-only table (`append_mode = 'true'`) keeps every row, even equal ones, so nothing
/// identifies one and it has no key (pages and edits then refuse it, as on a table without a
/// primary key).
fn greptime_row_key(
    options: &[Row],
    mut primary_key: Vec<String>,
    indexes: &[(String, bool, Vec<String>)],
) -> Vec<String> {
    // `ttl=7days append_mode=true compaction.type=twcs`, as GreptimeDB 1.3 writes it.
    if options.iter().any(|row| is_append_only(&text(row, 0))) {
        return Vec::new();
    }
    if let Some((_, _, time)) = indexes.iter().find(|(index, _, _)| index == TIME_INDEX) {
        for column in time {
            if !primary_key.contains(column) {
                primary_key.push(column.clone());
            }
        }
    }
    primary_key
}

/// A StarRocks table's primary key: the columns whose `column_key` (the seventh value of a row
/// of `describe_table`'s column query) is `PRI`, in their order. A duplicate key table says
/// `DUP` and keeps equal rows, a unique key table says `UNI`: neither has a primary key.
fn starrocks_primary_key(column_rows: &[Vec<Option<String>>]) -> Vec<String> {
    column_rows
        .iter()
        .filter(|row| opt(row, 6).as_deref() == Some("PRI"))
        .map(|row| text(row, 0))
        .collect()
}

/// Whether GreptimeDB's `create_options` say the table keeps duplicate rows.
fn is_append_only(options: &str) -> bool {
    options
        .split_whitespace()
        .any(|option| option.eq_ignore_ascii_case("append_mode=true"))
}

pub(crate) async fn describe_table(
    conn: &MysqlConnection,
    flavor: Flavor,
    server: Server,
    schema: &str,
    name: &str,
) -> Result<TableInfo> {
    describe(conn, flavor, server, schema, Some(name))
        .await?
        .pop()
        .ok_or_else(|| DriverError::Other(format!("{schema}.{name} does not exist")))
}

/// Every table of `schema`, views left out, ordered by name, in as many catalog queries as one
/// table takes (SpelaionDB's SDB-220): the same queries without the table's name, so each is
/// exactly what [`describe_table`] says of it.
pub(crate) async fn describe_tables(
    conn: &MysqlConnection,
    flavor: Flavor,
    server: Server,
    schema: &str,
) -> Result<Vec<TableInfo>> {
    describe(conn, flavor, server, schema, None).await
}

/// The rows of a catalog query over a schema or one of its tables, by table.
struct ByTable {
    /// The query was of one table: every row is of it, however the catalog writes its name
    /// (`lower_case_table_names`).
    one: bool,
    rows: HashMap<String, Vec<Row>>,
}

impl ByTable {
    /// `rows` start with their table's name, which is left out. Their order is kept.
    fn new(one: bool, rows: Vec<Row>) -> Self {
        let mut tables: HashMap<String, Vec<Row>> = HashMap::new();
        for mut row in rows {
            let table = text(&row, 0);
            let key = if one { String::new() } else { table };
            row.drain(..1);
            tables.entry(key).or_default().push(row);
        }
        ByTable { one, rows: tables }
    }

    fn take(&mut self, table: &str) -> Vec<Row> {
        let key = if self.one { "" } else { table };
        self.rows.remove(key).unwrap_or_default()
    }
}

/// What the catalog says of one table, each in the order of its query.
struct TableRows {
    columns: Vec<Row>,
    indexes: Vec<Row>,
    foreign_keys: Vec<Row>,
    constraints: Vec<Row>,
    /// GreptimeDB's `create_options`; empty on the others.
    options: Vec<Row>,
}

/// The table or view `name` of `schema`, or every table of it.
async fn describe(
    conn: &MysqlConnection,
    flavor: Flavor,
    server: Server,
    schema: &str,
    name: Option<&str>,
) -> Result<Vec<TableInfo>> {
    let params = || {
        let mut params = vec![schema.to_string()];
        params.extend(name.map(str::to_string));
        params
    };
    let one = name.is_some();
    let narrow = if one { " and table_name = ?" } else { "" };
    let mut objects: Vec<ObjectInfo> = conn
        .rows(
            &format!("{OBJECTS_SQL}{narrow} order by table_name"),
            params(),
        )
        .await?
        .iter()
        .map(|row| object(row))
        .collect();
    if !one {
        objects.retain(|object| object.kind == ObjectKind::Table);
    }
    if objects.is_empty() {
        return Ok(Vec::new());
    }

    let columns = conn
        .rows(
            &format!(
                "select table_name, column_name, column_type, is_nullable, column_default,
                        column_comment, extra, column_key
                 from information_schema.columns
                 where table_schema = ?{narrow}
                 order by table_name, ordinal_position"
            ),
            params(),
        )
        .await?;
    // One row per indexed column, in order.
    let indexes = conn
        .rows(
            &format!(
                "select table_name, index_name, non_unique, column_name
                 from information_schema.statistics
                 where table_schema = ?{narrow}
                 order by table_name, index_name = 'PRIMARY' desc, index_name, seq_in_index"
            ),
            params(),
        )
        .await?;
    let foreign_keys = conn
        .rows(
            &format!(
                "select table_name, constraint_name, column_name, referenced_table_schema,
                        referenced_table_name, referenced_column_name
                 from information_schema.key_column_usage
                 where table_schema = ?{narrow} and referenced_table_name is not null
                 order by table_name, constraint_name, ordinal_position"
            ),
            params(),
        )
        .await?;
    let constraints = constraint_rows(conn, flavor, params(), one).await?;
    let options = match server {
        Server::Greptime(_) => {
            conn.rows(
                &format!(
                    "select table_name, create_options from information_schema.tables \
                     where table_schema = ?{narrow}"
                ),
                params(),
            )
            .await?
        }
        Server::StarRocks | Server::Mysql | Server::Tidb => Vec::new(),
    };

    let mut columns = ByTable::new(one, columns);
    let mut indexes = ByTable::new(one, indexes);
    let mut foreign_keys = ByTable::new(one, foreign_keys);
    let mut constraints = ByTable::new(one, constraints);
    let mut options = ByTable::new(one, options);
    Ok(objects
        .into_iter()
        .map(|object| {
            let rows = TableRows {
                columns: columns.take(&object.name),
                indexes: indexes.take(&object.name),
                foreign_keys: foreign_keys.take(&object.name),
                constraints: constraints.take(&object.name),
                options: options.take(&object.name),
            };
            let name = name.unwrap_or(&object.name).to_string();
            table_info(flavor, server, object, &name, rows)
        })
        .collect())
}

/// The rows of the keys and CHECK constraints of a schema's tables (`params`: the schema, and
/// the table when it is `one`).
async fn constraint_rows(
    conn: &MysqlConnection,
    flavor: Flavor,
    params: Vec<String>,
    one: bool,
) -> Result<Vec<Row>> {
    let narrow = if one { " and tc.table_name = ?" } else { "" };
    // Check constraints: MySQL names them per schema, MariaDB per table.
    let same_table = match flavor {
        Flavor::Mariadb => " and cc.table_name = tc.table_name",
        Flavor::Mysql => "",
    };
    let rows = conn
        .rows(
            &format!(
                "select tc.table_name, tc.constraint_name, tc.constraint_type, k.column_name,
                        cc.check_clause
                 from information_schema.table_constraints tc
                 left join information_schema.key_column_usage k
                   on k.constraint_schema = tc.constraint_schema and k.table_name = tc.table_name
                  and k.constraint_name = tc.constraint_name
                 left join information_schema.check_constraints cc
                   on cc.constraint_schema = tc.constraint_schema
                  and cc.constraint_name = tc.constraint_name{same_table}
                 where tc.table_schema = ?{narrow}
                   and tc.constraint_type in ('PRIMARY KEY', 'UNIQUE', 'CHECK')
                 order by tc.table_name, tc.constraint_type <> 'PRIMARY KEY', tc.constraint_name,
                          k.ordinal_position"
            ),
            params.clone(),
        )
        .await;
    match rows {
        Ok(rows) => Ok(rows),
        // Only a server without the CHECK catalog is read without CHECK constraints: a
        // permission error, or any other, is not hidden. Such a server has no CHECK
        // constraints to show.
        Err(error) if missing_catalog_table(&error, "check_constraints") => {
            conn.rows(
                &format!(
                    "select tc.table_name, tc.constraint_name, tc.constraint_type, k.column_name,
                            null
                     from information_schema.table_constraints tc
                     left join information_schema.key_column_usage k
                       on k.constraint_schema = tc.constraint_schema
                      and k.table_name = tc.table_name
                      and k.constraint_name = tc.constraint_name
                     where tc.table_schema = ?{narrow}
                       and tc.constraint_type in ('PRIMARY KEY', 'UNIQUE')
                     order by tc.table_name, tc.constraint_type <> 'PRIMARY KEY',
                              tc.constraint_name, k.ordinal_position"
                ),
                params,
            )
            .await
        }
        Err(error) => Err(error),
    }
}

/// A table from its rows. `name` is how its indexes' statements write it.
fn table_info(
    flavor: Flavor,
    server: Server,
    object: ObjectInfo,
    name: &str,
    rows: TableRows,
) -> TableInfo {
    let column_rows = rows.columns;
    let columns = column_rows
        .iter()
        .map(|row| {
            // MariaDB quotes string defaults (`'x'`) and writes NULL as the text `NULL`.
            let default = match flavor {
                Flavor::Mariadb => opt(row, 3).filter(|d| d != "NULL"),
                Flavor::Mysql => opt(row, 3),
            };
            ColumnInfo {
                name: text(row, 0),
                native_type: text(row, 1),
                nullable: text(row, 2) == "YES",
                default,
                comment: opt(row, 4),
            }
        })
        .collect();

    let mut indexes: Vec<(String, bool, Vec<String>)> = Vec::new();
    for row in &rows.indexes {
        let index = text(row, 0);
        let column = text(row, 2);
        match indexes.last_mut() {
            Some((last, _, columns)) if *last == index => columns.push(column),
            _ => indexes.push((index, text(row, 1) == "0", vec![column])),
        }
    }
    let quote = |s: &str| format!("`{}`", s.replace('`', "``"));
    let mut primary_key = indexes
        .iter()
        .find(|(index, _, _)| index == "PRIMARY")
        .map(|(_, _, columns)| columns.clone())
        .unwrap_or_default();
    match server {
        // GreptimeDB identifies a row by its primary key *and* its time index (two rows may share
        // the key at different times): a page or an edit by the key alone would reach every one.
        // Only on GreptimeDB: on MySQL an index of that name is any index, unique or not.
        Server::Greptime(_) => {
            primary_key = greptime_row_key(&rows.options, primary_key, &indexes);
        }
        // StarRocks lists no index in `statistics`: only a primary key table's columns say `PRI`,
        // its key columns being its first ones, in key order. Only on StarRocks: MySQL also says
        // `PRI` for a unique index when a table has no primary key.
        Server::StarRocks => primary_key = starrocks_primary_key(&column_rows),
        Server::Mysql | Server::Tidb => {}
    }
    let indexes = indexes
        .into_iter()
        .map(|(index, unique, columns)| {
            let primary = index == "PRIMARY";
            let list = columns
                .iter()
                .map(|c| quote(c))
                .collect::<Vec<_>>()
                .join(", ");
            let definition = if primary {
                format!("ALTER TABLE {} ADD PRIMARY KEY ({list})", quote(name))
            } else {
                format!(
                    "CREATE {}INDEX {} ON {} ({list})",
                    if unique { "UNIQUE " } else { "" },
                    quote(&index),
                    quote(name)
                )
            };
            IndexInfo {
                name: index,
                unique,
                primary,
                definition,
            }
        })
        .collect();

    let mut foreign_keys: Vec<ForeignKeyInfo> = Vec::new();
    for row in &rows.foreign_keys {
        let constraint = text(row, 0);
        match foreign_keys.last_mut() {
            Some(fk) if fk.name == constraint => {
                fk.columns.push(text(row, 1));
                fk.referenced_columns.push(text(row, 4));
            }
            _ => foreign_keys.push(ForeignKeyInfo {
                name: constraint,
                columns: vec![text(row, 1)],
                referenced_schema: text(row, 2),
                referenced_table: text(row, 3),
                referenced_columns: vec![text(row, 4)],
            }),
        }
    }

    let mut constraints: Vec<ConstraintInfo> = Vec::new();
    for row in &rows.constraints {
        let constraint = text(row, 0);
        let kind = match text(row, 1).as_str() {
            "PRIMARY KEY" => ConstraintKind::PrimaryKey,
            "UNIQUE" => ConstraintKind::Unique,
            _ => ConstraintKind::Check,
        };
        match constraints.last_mut() {
            Some(c) if c.name.as_deref() == Some(constraint.as_str()) && c.kind == kind => {
                c.columns.extend(opt(row, 2));
            }
            _ => constraints.push(ConstraintInfo {
                name: Some(constraint),
                kind,
                columns: opt(row, 2).into_iter().collect(),
                definition: opt(row, 3)
                    .map(|clause| spelaion_driver_api::check_definition(&clause))
                    .unwrap_or_default(),
            }),
        }
    }
    for c in &mut constraints {
        let list = c
            .columns
            .iter()
            .map(|col| quote(col))
            .collect::<Vec<_>>()
            .join(", ");
        match c.kind {
            ConstraintKind::PrimaryKey => c.definition = format!("PRIMARY KEY ({list})"),
            ConstraintKind::Unique => c.definition = format!("UNIQUE ({list})"),
            ConstraintKind::Check => {}
        }
    }

    TableInfo {
        object,
        columns,
        primary_key,
        indexes,
        foreign_keys,
        constraints,
    }
}

/// The foreign keys pointing to `schema.name`, from any database of the server.
pub async fn list_referencing_keys(
    conn: &MysqlConnection,
    schema: &str,
    name: &str,
) -> Result<Vec<ReferencingKey>> {
    let rows = conn
        .rows(
            "select table_schema, table_name, constraint_name, column_name, referenced_column_name
             from information_schema.key_column_usage
             where referenced_table_schema = ? and referenced_table_name = ?
             order by table_schema, table_name, constraint_name, ordinal_position",
            vec![schema.to_string(), name.to_string()],
        )
        .await?;
    Ok(group_referencing_keys(&rows))
}

/// Rows of (schema, table, key, column, referenced column), ordered by key and position, as
/// one [`ReferencingKey`] per key.
fn group_referencing_keys(rows: &[Vec<Option<String>>]) -> Vec<ReferencingKey> {
    let mut keys: Vec<ReferencingKey> = Vec::new();
    for row in rows {
        let (schema, table, name) = (text(row, 0), text(row, 1), text(row, 2));
        match keys.last_mut() {
            Some(key) if key.schema == schema && key.table == table && key.name == name => {
                key.columns.push(text(row, 3));
                key.referenced_columns.push(text(row, 4));
            }
            _ => keys.push(ReferencingKey {
                schema,
                table,
                name,
                columns: vec![text(row, 3)],
                referenced_columns: vec![text(row, 4)],
            }),
        }
    }
    keys
}

#[cfg(test)]
mod tests {
    use spelaion_driver_api::DriverError;

    use super::{is_append_only, missing_catalog_table, starrocks_primary_key};

    /// StarRocks 3.4.5's `column_key`s: `PRI` on a primary key table, `DUP` and `UNI` on the
    /// others, which have no primary key.
    #[test]
    fn a_starrocks_primary_key_is_its_pri_columns_in_order() {
        let row = |name: &str, key: Option<&str>| {
            let mut row = vec![Some(name.to_string()); 6];
            row.push(key.map(str::to_string));
            row
        };
        let pk = [
            row("b", Some("PRI")),
            row("a", Some("PRI")),
            row("v", Some("")),
        ];
        assert_eq!(starrocks_primary_key(&pk), ["b", "a"]);
        for key in ["DUP", "UNI", ""] {
            let other = [row("id", Some(key)), row("v", None)];
            assert!(starrocks_primary_key(&other).is_empty(), "{key}");
        }
    }

    /// GreptimeDB's `create_options`, as 1.3.1 writes them for `WITH (...)`.
    #[test]
    fn append_only_tables_are_read_from_their_options() {
        for options in [
            "append_mode=true",
            "ttl=7days append_mode=true compaction.override=true compaction.type=twcs",
        ] {
            assert!(is_append_only(options), "{options}");
        }
        for options in ["", "append_mode=false", "ttl=7days", "x_append_mode=true"] {
            assert!(!is_append_only(options), "{options}");
        }
    }

    fn database(message: &str) -> DriverError {
        DriverError::Database {
            message: message.into(),
            code: None,
            detail: None,
            hint: None,
            position: None,
        }
    }

    /// Each server's words for a missing `information_schema.check_constraints`.
    #[test]
    fn a_missing_check_catalog_is_recognised_however_the_server_words_it() {
        for message in [
            // MySQL before 8.0.16.
            "Unknown table 'CHECK_CONSTRAINTS' in information_schema",
            // SingleStore.
            "Table 'information_schema.check_constraints' doesn't exist",
            // StarRocks.
            "Getting analyzing error. Detail message: Unknown table 'information_schema.check_constraints'.",
        ] {
            assert!(
                missing_catalog_table(&database(message), "check_constraints"),
                "{message}"
            );
        }
        // GreptimeDB, of the tables it lacks.
        assert!(missing_catalog_table(
            &database(
                "(TableNotFound): Failed to plan SQL: Table not found: \
                 greptime.information_schema.triggers"
            ),
            "triggers"
        ));
        for error in [
            database("SELECT command denied to user 'app'@'%' for table 'check_constraints'"),
            database("Table 't.other' doesn't exist"),
            DriverError::Connection("Table 'check_constraints' doesn't exist".into()),
        ] {
            assert!(
                !missing_catalog_table(&error, "check_constraints"),
                "{error:?}"
            );
        }
    }
}
