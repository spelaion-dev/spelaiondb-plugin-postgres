//! GreptimeDB's catalog on its PostgreSQL port (SpelaionDB's SDB-752). Its `pg_catalog` has no
//! keys, comments or time indexes, and refuses the queries PostgreSQL's catalog takes (a cast
//! ordered by its own column, for one), so everything is read from `information_schema`.
//!
//! No query is narrowed by a name filter: GreptimeDB takes no `LIKE` escape but the backslash,
//! and the driver matches the names exactly afterwards (ADR-025).

use std::collections::HashMap;

use spelaion_driver_api::{
    ColumnInfo, ConstraintInfo, ConstraintKind, DriverError, IndexInfo, ObjectInfo, ObjectKind,
    Result, SchemaColumn, SchemaInfo, TableInfo, terminated,
};
use tokio_postgres::types::{FromSql, ToSql};
use tokio_postgres::{Client, Row};

use crate::map_error;

/// The constraint and index GreptimeDB lists for a table's time column.
const TIME_INDEX: &str = "TIME INDEX";
/// The constraint GreptimeDB lists for a table's primary key.
const PRIMARY: &str = "PRIMARY";

async fn rows(client: &Client, sql: &str, params: &[&str]) -> Result<Vec<Row>> {
    let params: Vec<_> = params.iter().map(|p| p as &(dyn ToSql + Sync)).collect();
    client.query(sql, &params).await.map_err(map_error)
}

fn get<'a, T: FromSql<'a>>(row: &'a Row, i: usize) -> Result<T> {
    row.try_get(i)
        .map_err(|e| DriverError::Other(format!("reading GreptimeDB's catalog: {e}")))
}

/// An empty text is no text (GreptimeDB writes either for a missing comment).
fn text(row: &Row, i: usize) -> Result<Option<String>> {
    Ok(get::<Option<String>>(row, i)?.filter(|text| !text.is_empty()))
}

pub(crate) async fn list_schemas(client: &Client) -> Result<Vec<SchemaInfo>> {
    let sql = "select schema_name from information_schema.schemata order by schema_name";
    let mut schemas = rows(client, sql, &[])
        .await?
        .iter()
        .map(|row| {
            let name: String = get(row, 0)?;
            Ok(SchemaInfo {
                system: matches!(name.as_str(), "information_schema" | "pg_catalog"),
                name,
            })
        })
        .collect::<Result<Vec<_>>>()?;
    schemas.sort_by_key(|schema| schema.system);
    Ok(schemas)
}

/// The relations of `schema`, or only `name`, each with whether it keeps equal rows.
async fn relations(
    client: &Client,
    schema: &str,
    name: Option<&str>,
) -> Result<Vec<(ObjectInfo, bool)>> {
    let (narrow, params) = narrowed(schema, name);
    let sql = format!(
        "select table_schema, table_name, table_type, cast(table_rows as bigint) as row_count,
                table_comment, create_options
         from information_schema.tables where table_schema = $1{narrow} order by table_name"
    );
    rows(client, &sql, &params)
        .await?
        .iter()
        .map(|row| {
            let kind = match get::<String>(row, 2)?.as_str() {
                "VIEW" => ObjectKind::View,
                _ => ObjectKind::Table,
            };
            let object = ObjectInfo {
                schema: get(row, 0)?,
                name: get(row, 1)?,
                kind,
                estimated_rows: match kind {
                    ObjectKind::View => None,
                    _ => get(row, 3)?,
                },
                comment: text(row, 4)?,
            };
            let options = text(row, 5)?;
            Ok((object, options.is_some_and(|o| is_append_only(&o))))
        })
        .collect()
}

/// The condition and the parameters of a query over `schema`, or over its table `name` alone.
fn narrowed<'a>(schema: &'a str, name: Option<&'a str>) -> (&'static str, Vec<&'a str>) {
    match name {
        Some(name) => (" and table_name = $2", vec![schema, name]),
        None => ("", vec![schema]),
    }
}

/// Whether `create_options` (`ttl=7days append_mode=true …`) say the table keeps equal rows.
fn is_append_only(options: &str) -> bool {
    options
        .split_whitespace()
        .any(|option| option.eq_ignore_ascii_case("append_mode=true"))
}

pub(crate) async fn list_objects(client: &Client, schema: &str) -> Result<Vec<ObjectInfo>> {
    let relations = relations(client, schema, None).await?;
    Ok(relations.into_iter().map(|(object, _)| object).collect())
}

pub(crate) async fn list_columns(client: &Client, schema: &str) -> Result<Vec<SchemaColumn>> {
    let sql = "select table_name, column_name, column_type from information_schema.columns
               where table_schema = $1 order by table_name, ordinal_position";
    rows(client, sql, &[schema])
        .await?
        .iter()
        .map(|row| {
            Ok(SchemaColumn {
                table: get(row, 0)?,
                name: get(row, 1)?,
                native_type: get(row, 2)?,
            })
        })
        .collect()
}

pub(crate) async fn describe_table(client: &Client, schema: &str, name: &str) -> Result<TableInfo> {
    describe(client, schema, Some(name))
        .await?
        .pop()
        .ok_or_else(|| DriverError::Other(format!("{schema}.{name} does not exist")))
}

/// Every table of `schema`, views left out, in the same three queries as one table.
pub(crate) async fn describe_tables(client: &Client, schema: &str) -> Result<Vec<TableInfo>> {
    let mut tables = describe(client, schema, None).await?;
    tables.retain(|table| table.object.kind == ObjectKind::Table);
    Ok(tables)
}

async fn describe(client: &Client, schema: &str, name: Option<&str>) -> Result<Vec<TableInfo>> {
    let relations = relations(client, schema, name).await?;
    let (narrow, params) = narrowed(schema, name);
    let sql = format!(
        "select table_name, column_name, column_type, is_nullable, column_default, column_comment
         from information_schema.columns
         where table_schema = $1{narrow} order by table_name, ordinal_position"
    );
    let mut columns: HashMap<String, Vec<ColumnInfo>> = HashMap::new();
    for row in &rows(client, &sql, &params).await? {
        columns.entry(get(row, 0)?).or_default().push(ColumnInfo {
            name: get(row, 1)?,
            native_type: get(row, 2)?,
            nullable: get::<String>(row, 3)? == "YES",
            default: text(row, 4)?,
            comment: text(row, 5)?,
        });
    }
    let sql = format!(
        "select table_name, constraint_name, column_name
         from information_schema.key_column_usage
         where table_schema = $1{narrow}
         order by table_name, constraint_name, ordinal_position"
    );
    let mut keys: HashMap<String, Keys> = HashMap::new();
    for row in &rows(client, &sql, &params).await? {
        let keys = keys.entry(get(row, 0)?).or_default();
        match get::<String>(row, 1)?.as_str() {
            PRIMARY => keys.primary.push(get(row, 2)?),
            TIME_INDEX => keys.time.push(get(row, 2)?),
            // An inverted, skipping or full-text index: it identifies no row.
            _ => {}
        }
    }
    Ok(relations
        .into_iter()
        .map(|(object, append_only)| {
            let columns = columns.remove(&object.name).unwrap_or_default();
            let keys = keys.remove(&object.name).unwrap_or_default();
            keys.table(object, columns, append_only)
        })
        .collect())
}

/// What a table's keys are made of, each in its own order.
#[derive(Default)]
struct Keys {
    primary: Vec<String>,
    time: Vec<String>,
}

impl Keys {
    fn table(self, object: ObjectInfo, columns: Vec<ColumnInfo>, append_only: bool) -> TableInfo {
        let list = |columns: &[String]| {
            let quoted: Vec<_> = columns.iter().map(|c| quote(c)).collect();
            quoted.join(", ")
        };
        let mut indexes = Vec::new();
        if !self.time.is_empty() {
            indexes.push(IndexInfo {
                name: TIME_INDEX.into(),
                unique: false,
                primary: false,
                definition: format!("{TIME_INDEX} ({})", list(&self.time)),
            });
        }
        let mut constraints = Vec::new();
        if !self.primary.is_empty() {
            constraints.push(ConstraintInfo {
                name: Some(PRIMARY.into()),
                kind: ConstraintKind::PrimaryKey,
                columns: self.primary.clone(),
                definition: format!("PRIMARY KEY ({})", list(&self.primary)),
            });
        }
        TableInfo {
            object,
            columns,
            primary_key: self.row_key(append_only),
            indexes,
            foreign_keys: Vec::new(),
            constraints,
        }
    }

    /// The columns that identify one row. A table keeps one row per primary key *and* time
    /// index, so a page or an edit by the key alone would reach several; an append-only table
    /// keeps equal rows, so nothing identifies one.
    fn row_key(self, append_only: bool) -> Vec<String> {
        if append_only {
            return Vec::new();
        }
        let mut key = self.primary;
        for column in self.time {
            if !key.contains(&column) {
                key.push(column);
            }
        }
        key
    }
}

fn quote(name: &str) -> String {
    format!("\"{}\"", name.replace('"', "\"\""))
}

/// The statement GreptimeDB writes for a table or a view. `SHOW` takes no parameters: the
/// names in it are quoted.
pub(crate) async fn definition(client: &Client, schema: &str, name: &str) -> Result<String> {
    let relation = relations(client, schema, Some(name)).await?;
    let (object, _) = relation
        .first()
        .ok_or_else(|| DriverError::Other(format!("{schema}.{name} does not exist")))?;
    let what = match object.kind {
        ObjectKind::View => "VIEW",
        _ => "TABLE",
    };
    let sql = format!("SHOW CREATE {what} {}.{}", quote(schema), quote(name));
    let rows = rows(client, &sql, &[]).await?;
    let row = rows
        .first()
        .ok_or_else(|| DriverError::Other(format!("{schema}.{name} has no definition")))?;
    Ok(terminated(&get::<String>(row, 1)?))
}

#[cfg(test)]
mod tests {
    use super::{Keys, is_append_only};

    #[test]
    fn a_row_is_identified_by_its_key_and_its_time() {
        let keys = |primary: &[&str], time: &[&str]| Keys {
            primary: primary.iter().map(|c| c.to_string()).collect(),
            time: time.iter().map(|c| c.to_string()).collect(),
        };
        assert_eq!(keys(&["b", "a"], &["ts"]).row_key(false), ["b", "a", "ts"]);
        assert_eq!(keys(&[], &["ts"]).row_key(false), ["ts"]);
        assert!(keys(&["a"], &["ts"]).row_key(true).is_empty());
    }

    #[test]
    fn append_only_tables_are_read_from_their_options() {
        assert!(is_append_only("ttl=7days append_mode=true"));
        for options in ["", "append_mode=false", "x_append_mode=true"] {
            assert!(!is_append_only(options), "{options}");
        }
    }
}
