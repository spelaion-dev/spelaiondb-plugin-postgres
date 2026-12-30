//! PostgreSQL driver for SpelaionDB (ADR-005, ADR-006).
//!
//! Each statement is prepared (extended protocol) to learn the exact type of every column
//! and is then executed in streaming mode. Values arrive in binary format and [`decode`]
//! decodes them without losing information for any type.

mod ddl;
mod decode;
mod details;
mod execution;
mod greptime;
use spelaion_dialect::postgres as dialect;
mod introspect;
mod objects;
mod tls;

use execution::{Execution, Order};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use arrow::array::RecordBatch;
use async_trait::async_trait;
use futures_util::{SinkExt, StreamExt, TryStreamExt};
use spelaion_driver_api::{
    CancelHandle, Capabilities, Cell, ColumnMeta, ColumnOrigin, ConnectParams, Connection,
    Dependencies, Dialect, Driver, DriverError, EventStream, ExecEvent, ExecOptions, InsertTarget,
    KeepAlive, LikeFilter, NameFilter, Notice, ObjectInfo, ObjectProperty, Partitioning,
    ReferencingKey, Result, ResultSchema, SchemaColumn, SchemaInfo, SchemaObject, ServerObject,
    TableInfo, TextRows, TransactionState,
};
use tokio_postgres::error::SqlState;
use tokio_postgres::types::{FromSql, Type};
use tokio_postgres::{AsyncMessage, CancelToken, Client, NoTls};
use tokio_postgres_rustls::MakeRustlsConnect;

pub use dialect::PostgresDialect;

pub struct PostgresDriver;

const TCP_KEEPALIVE_IDLE: Duration = Duration::from_secs(60);
const TCP_KEEPALIVE_INTERVAL: Duration = Duration::from_secs(10);
const TCP_KEEPALIVE_RETRIES: u32 = 6;

#[async_trait]
impl Driver for PostgresDriver {
    fn engine(&self) -> &'static str {
        "postgres"
    }

    async fn connect(&self, params: &ConnectParams) -> Result<Box<dyn Connection>> {
        let mut config = tokio_postgres::Config::new();
        config
            .host(&params.host)
            // Through a tunnel, the port is that of its local end. `port()` appends to a list:
            // calling it twice would fail with "invalid number of ports".
            .port(params.connect_addr.map_or(params.port, |addr| addr.port()))
            .user(&params.user)
            .dbname(&params.database)
            .application_name(params.application_name.as_deref().unwrap_or("SpelaionDB"))
            .connect_timeout(params.connect_timeout())
            // TCP keepalive after a minute idle, so a NAT in front of the server does not drop
            // a direct connection (ADR-028); tokio-postgres waits two hours by default.
            .keepalives(true)
            .keepalives_idle(TCP_KEEPALIVE_IDLE)
            .keepalives_interval(TCP_KEEPALIVE_INTERVAL)
            .keepalives_retries(TCP_KEEPALIVE_RETRIES);
        if let Some(password) = &params.password {
            config.password(password.expose());
        }
        // Through a tunnel: connect to the local end, but TLS verifies the real name.
        if let Some(addr) = params.connect_addr {
            config.hostaddr(addr.ip());
        }

        let identity = match (&params.client_certificate, &params.client_key) {
            (Some(cert), Some(key)) => Some(tls::ClientIdentity { cert, key }),
            _ => None,
        };
        let (ssl_mode, tls) =
            tls::configure(params.tls, params.ca_certificate.as_deref(), identity)?;
        config.ssl_mode(ssl_mode);

        // The connection is driven in its own task; server notices (NOTICE, WARNING…) are
        // kept and delivered at the end of each statement.
        let notices = Arc::new(Mutex::new(Vec::new()));
        let (client, backend) = match &tls {
            Some(tls) => {
                let (client, connection) = config.connect(tls.clone()).await.map_err(map_error)?;
                let backend = tokio::spawn(drive(connection, notices.clone()));
                (client, backend.abort_handle())
            }
            None => {
                let (client, connection) = config.connect(NoTls).await.map_err(map_error)?;
                let backend = tokio::spawn(drive(connection, notices.clone()));
                (client, backend.abort_handle())
            }
        };

        // Behind a pooler in transaction mode (SpelaionDB's SDB-396), two transactions may run
        // on two server connections: no named prepared statement is relied on (each use sends
        // its Parse with its Bind). Nothing else of the session is set by this driver.
        if transaction_pooled(params) {
            client.set_unnamed_statements(true);
        }

        let cancel = Arc::new(PgCancel {
            token: client.cancel_token(),
            backend,
            order: Arc::new(Order::default()),
            host: params.host.clone(),
            port: params.port,
            connect_addr: params.connect_addr,
            timeout: params.connect_timeout(),
            tls,
        });
        Ok(Box::new(PgConnection {
            client: Arc::new(client),
            cancel,
            notices,
            capabilities: Capabilities {
                transactions: true,
                cancel: true,
                explain: true,
                editable_results: false, // comes in v0.2
                schemas: true,
                insert_rows: true,
                bound_params: true,
                // A `bytea` column takes bytes as COPY's hex form (SDB-464).
                insert_bytes: true,
            },
            catalog: tokio::sync::OnceCell::new(),
        }))
    }
}

/// The core's option for a pooler (`pooler`): `transaction` for PgBouncer's transaction mode.
/// Any other value, or none, is a direct connection or a pooler that keeps the session.
fn transaction_pooled(params: &ConnectParams) -> bool {
    params.options.get("pooler").map(String::as_str) == Some("transaction")
}

struct PgConnection {
    client: Arc<Client>,
    cancel: Arc<PgCancel>,
    notices: Arc<Mutex<Vec<Notice>>>,
    capabilities: Capabilities,
    /// Read from the server the first time the explorer needs it, never at connect.
    catalog: tokio::sync::OnceCell<introspect::Catalog>,
}

/// Accepts any type and hands over the raw binary bytes.
struct Raw<'a>(Option<&'a [u8]>);

impl<'a> FromSql<'a> for Raw<'a> {
    fn from_sql(_: &Type, raw: &'a [u8]) -> std::result::Result<Self, decode::DecodeError> {
        Ok(Raw(Some(raw)))
    }

    fn from_sql_null(_: &Type) -> std::result::Result<Self, decode::DecodeError> {
        Ok(Raw(None))
    }

    fn accepts(_: &Type) -> bool {
        true
    }
}

impl PgConnection {
    /// The table column each result column reads (ADR-052): the row description gives its
    /// table's OID and column number, resolved to names in the catalog as it is now (never
    /// cached, so a rename is seen at once). An expression has none. Read before the
    /// statement runs; if the catalog cannot be read, no column has an origin.
    async fn origins(&self, columns: &[tokio_postgres::Column]) -> Vec<Option<ColumnOrigin>> {
        let keys: Vec<(u32, i16)> = columns
            .iter()
            .filter_map(|c| Some((c.table_oid()?, c.column_id()?)))
            .filter(|(oid, attnum)| *oid != 0 && *attnum > 0)
            .collect();
        if keys.is_empty() {
            return vec![None; columns.len()];
        }
        let mut oids: Vec<u32> = keys.iter().map(|(oid, _)| *oid).collect();
        oids.sort_unstable();
        oids.dedup();
        // Only numbers are written into the statement.
        let list = oids
            .iter()
            .map(u32::to_string)
            .collect::<Vec<_>>()
            .join(", ");
        let sql = format!(
            "SELECT a.attrelid::int8, a.attnum::int4, c.relname::text, a.attname::text \
             FROM pg_catalog.pg_attribute a JOIN pg_catalog.pg_class c ON c.oid = a.attrelid \
             WHERE a.attrelid IN ({list}) AND a.attnum > 0"
        );
        let mut names: std::collections::HashMap<(u32, i16), ColumnOrigin> =
            std::collections::HashMap::new();
        if let Ok(rows) = self.client.query(sql.as_str(), &[]).await {
            for row in rows {
                let (Ok(oid), Ok(attnum), Ok(table), Ok(column)) = (
                    row.try_get::<_, i64>(0),
                    row.try_get::<_, i32>(1),
                    row.try_get::<_, String>(2),
                    row.try_get::<_, String>(3),
                ) else {
                    continue;
                };
                if let (Ok(oid), Ok(attnum)) = (u32::try_from(oid), i16::try_from(attnum)) {
                    names.insert((oid, attnum), ColumnOrigin { table, column });
                }
            }
        }
        columns
            .iter()
            .map(|c| names.get(&(c.table_oid()?, c.column_id()?)).cloned())
            .collect()
    }

    async fn lock_sql(&self) -> Result<tokio::sync::OwnedMutexGuard<()>> {
        self.cancel.order.lock(&self.client).await
    }

    /// Which catalog the explorer's queries read, from `version()`. Called with the SQL lock
    /// held, as every catalog query is.
    async fn catalog(&self) -> Result<introspect::Catalog> {
        self.catalog
            .get_or_try_init(|| async {
                let version: String = self
                    .client
                    .query_one("select version()", &[])
                    .await
                    .map_err(map_error)?
                    .try_get(0)
                    .map_err(|e| {
                        DriverError::Other(format!("reading the server's version: {e}"))
                    })?;
                Ok(introspect::Catalog::from_version(&version))
            })
            .await
            .copied()
    }

    /// Streams the rows of a prepared statement, with `params` bound to it.
    async fn stream(
        &self,
        sql: &str,
        statement: tokio_postgres::Statement,
        params: Vec<String>,
        opts: &ExecOptions,
        execution: Execution,
    ) -> Result<EventStream> {
        let types: Vec<Type> = statement
            .columns()
            .iter()
            .map(|c| c.type_().clone())
            .collect();
        let origins = if opts.origins {
            self.origins(statement.columns()).await
        } else {
            vec![None; statement.columns().len()]
        };
        let schema = Arc::new(ResultSchema::new(
            statement
                .columns()
                .iter()
                .zip(origins)
                .map(|(c, origin)| ColumnMeta {
                    name: c.name().to_string(),
                    logical: decode::logical_type(c.type_()),
                    native_type: c.type_().name().to_string(),
                    native_id: Some(c.type_().oid()),
                    origin,
                })
                .collect(),
        ));
        execution.check()?;
        let rows = self
            .client
            .query_raw(&statement, params.iter().map(String::as_str))
            .await
            .map_err(map_error)?;
        let batch_size = opts.batch_size.max(1);
        let notices = self.notices.clone();
        let counts_rows = reports_row_count(sql);

        let stream = async_stream::try_stream! {
            let has_columns = !types.is_empty();
            if has_columns {
                yield ExecEvent::Columns(schema.clone());
            }
            let mut rows = std::pin::pin!(rows);
            let mut builders: Vec<decode::ColumnBuilder> =
                types.iter().map(|t| decode::ColumnBuilder::new(t, batch_size)).collect();
            let mut pending = 0usize;
            while let Some(row) = rows.try_next().await.map_err(map_error)? {
                for (i, builder) in builders.iter_mut().enumerate() {
                    let raw: Raw<'_> = row.try_get(i).map_err(map_error)?;
                    builder.append(raw.0).map_err(|e| decode_error(&types[i], e))?;
                }
                pending += 1;
                if pending == batch_size {
                    yield ExecEvent::Batch(finish_batch(&schema, &mut builders)?);
                    pending = 0;
                }
            }
            let drained: Vec<Notice> = std::mem::take(&mut *notices.lock().expect("notices lock poisoned"));
            drop(execution);
            if pending > 0 {
                yield ExecEvent::Batch(finish_batch(&schema, &mut builders)?);
            }
            for notice in drained {
                yield ExecEvent::Notice(notice);
            }
            yield ExecEvent::Done { rows_affected: rows.rows_affected().filter(|_| counts_rows) };
        };
        Ok(Box::pin(stream))
    }
}

#[async_trait]
impl Connection for PgConnection {
    fn capabilities(&self) -> &Capabilities {
        &self.capabilities
    }

    async fn execute(&self, sql: &str, opts: &ExecOptions) -> Result<EventStream> {
        self.execute_bound(sql, Vec::new(), opts).await
    }

    /// Every parameter is declared `text`: the SQL casts it where it needs another type.
    async fn execute_bound(
        &self,
        sql: &str,
        params: Vec<String>,
        opts: &ExecOptions,
    ) -> Result<EventStream> {
        refuse_copy_stdio(sql)?;
        let execution = self.cancel.order.start(&self.client).await?;
        execution.check()?;
        let types = vec![Type::TEXT; params.len()];
        let statement = self
            .client
            .prepare_typed(sql, &types)
            .await
            .map_err(map_error)?;
        execution.check()?;
        self.stream(sql, statement, params, opts, execution).await
    }

    fn cancel_handle(&self) -> Arc<dyn CancelHandle> {
        self.cancel.clone()
    }

    async fn keep_alive(&self) -> Result<KeepAlive> {
        let _permit = self.lock_sql().await?;
        match self.transaction_state().await? {
            TransactionState::Idle => {}
            TransactionState::Open | TransactionState::Failed => {
                return Ok(KeepAlive::InTransaction);
            }
        }
        self.client
            .simple_query("select 1")
            .await
            .map_err(map_error)?;
        Ok(KeepAlive::Alive)
    }

    async fn transaction_state(&self) -> Result<TransactionState> {
        // ReadyForQuery exposes the server's actual transaction state without a query.
        // A dropped prepared statement may still be awaiting its close response: wait for
        // the protocol to settle rather than treating that transient state as a transaction.
        loop {
            if self.is_closed() {
                return Err(DriverError::Connection("the connection is closed".into()));
            }
            match self.client.transaction_status() {
                Some(b'I') => return Ok(TransactionState::Idle),
                Some(b'E') => return Ok(TransactionState::Failed),
                Some(_) => return Ok(TransactionState::Open),
                None => tokio::time::sleep(Duration::from_millis(5)).await,
            }
        }
    }

    fn is_closed(&self) -> bool {
        self.cancel.order.failed() || self.client.is_closed()
    }

    async fn server_version(&self) -> Result<String> {
        let _permit = self.lock_sql().await?;
        let row = self
            .client
            .query_one("select current_setting('server_version')", &[])
            .await
            .map_err(map_error)?;
        Ok(row.get(0))
    }

    /// The server's databases this user may open (SpelaionDB's ADR-074). A session never
    /// changes database: `select_database` stays unsupported, and another database is another
    /// session. Only PostgreSQL's own catalog (CockroachDB's answers the same query); the
    /// other servers of its protocol are not checked yet and say so.
    async fn list_databases(&self) -> Result<Vec<String>> {
        let _permit = self.lock_sql().await?;
        match self.catalog().await? {
            introspect::Catalog::PostgreSql => introspect::list_databases(&self.client).await,
            introspect::Catalog::RisingWave
            | introspect::Catalog::Materialize
            | introspect::Catalog::CrateDb
            | introspect::Catalog::GreptimeDb => Err(DriverError::Other(
                "listing databases is not supported on this server".into(),
            )),
        }
    }

    async fn list_schemas(&self) -> Result<Vec<SchemaInfo>> {
        let _permit = self.lock_sql().await?;
        introspect::list_schemas(&self.client, self.catalog().await?, &LikeFilter::default()).await
    }

    async fn list_objects(&self, schema: &str) -> Result<Vec<ObjectInfo>> {
        let _permit = self.lock_sql().await?;
        introspect::list_objects(
            &self.client,
            self.catalog().await?,
            schema,
            &LikeFilter::default(),
        )
        .await
    }

    // Narrowed in the catalog query, then matched exactly (ADR-025).
    async fn list_schemas_matching(&self, filter: &NameFilter) -> Result<Vec<SchemaInfo>> {
        let _permit = self.lock_sql().await?;
        let mut schemas =
            introspect::list_schemas(&self.client, self.catalog().await?, &filter.server_side())
                .await?;
        schemas.retain(|s| filter.matches(&s.name));
        Ok(schemas)
    }

    async fn list_objects_matching(
        &self,
        schema: &str,
        filter: &NameFilter,
    ) -> Result<Vec<ObjectInfo>> {
        let _permit = self.lock_sql().await?;
        let mut objects = introspect::list_objects(
            &self.client,
            self.catalog().await?,
            schema,
            &filter.server_side(),
        )
        .await?;
        objects.retain(|o| filter.matches(&o.name));
        Ok(objects)
    }

    async fn list_schema_objects_matching(
        &self,
        schema: &str,
        filter: &NameFilter,
    ) -> Result<Vec<SchemaObject>> {
        let _permit = self.lock_sql().await?;
        let mut objects = objects::list_schema_objects(
            &self.client,
            self.catalog().await?,
            schema,
            &filter.server_side(),
        )
        .await?;
        objects.retain(|o| filter.matches(&o.name));
        Ok(objects)
    }

    async fn describe_table(&self, schema: &str, name: &str) -> Result<TableInfo> {
        let _permit = self.lock_sql().await?;
        introspect::describe_table(&self.client, self.catalog().await?, schema, name).await
    }

    async fn list_columns(&self, schema: &str) -> Result<Vec<SchemaColumn>> {
        let _permit = self.lock_sql().await?;
        introspect::list_columns(&self.client, self.catalog().await?, schema).await
    }

    async fn describe_tables(&self, schema: &str) -> Result<Option<Vec<TableInfo>>> {
        let _permit = self.lock_sql().await?;
        introspect::describe_tables(&self.client, self.catalog().await?, schema).await
    }

    async fn list_referencing_keys(&self, schema: &str, name: &str) -> Result<Vec<ReferencingKey>> {
        let _permit = self.lock_sql().await?;
        introspect::list_referencing_keys(&self.client, self.catalog().await?, schema, name).await
    }

    async fn list_schema_objects(&self, schema: &str) -> Result<Vec<SchemaObject>> {
        let _permit = self.lock_sql().await?;
        objects::list_schema_objects(
            &self.client,
            self.catalog().await?,
            schema,
            &LikeFilter::default(),
        )
        .await
    }

    async fn list_server_objects(&self) -> Result<Vec<ServerObject>> {
        let _permit = self.lock_sql().await?;
        objects::list_server_objects(&self.client, self.catalog().await?).await
    }

    async fn object_definition(&self, object: &SchemaObject) -> Result<String> {
        let _permit = self.lock_sql().await?;
        objects::object_definition(&self.client, self.catalog().await?, object).await
    }

    async fn server_object_definition(&self, object: &ServerObject) -> Result<String> {
        let _permit = self.lock_sql().await?;
        objects::server_object_definition(&self.client, self.catalog().await?, object).await
    }

    async fn relation_definition(&self, schema: &str, name: &str) -> Result<String> {
        let _permit = self.lock_sql().await?;
        ddl::relation_definition(&self.client, self.catalog().await?, schema, name).await
    }

    async fn object_properties(&self, schema: &str, name: &str) -> Result<Vec<ObjectProperty>> {
        let _permit = self.lock_sql().await?;
        details::properties(&self.client, self.catalog().await?, schema, name).await
    }

    async fn table_partitions(&self, schema: &str, name: &str) -> Result<Option<Partitioning>> {
        let _permit = self.lock_sql().await?;
        details::partitions(&self.client, self.catalog().await?, schema, name).await
    }

    async fn object_dependencies(&self, schema: &str, name: &str) -> Result<Option<Dependencies>> {
        let _permit = self.lock_sql().await?;
        details::dependencies(&self.client, self.catalog().await?, schema, name).await
    }

    async fn procedure_call(&self, object: &SchemaObject) -> Result<String> {
        let _permit = self.lock_sql().await?;
        objects::procedure_call(&self.client, object).await
    }

    /// `COPY … FROM STDIN` in text format: the values are the copy's data, never SQL.
    async fn insert_rows(&self, target: &InsertTarget, rows: TextRows) -> Result<u64> {
        target.check_rows(&rows)?;
        if rows.is_empty() {
            return Ok(0);
        }
        let execution = self.cancel.order.start(&self.client).await?;
        execution.check()?;
        let sql = copy_sql(target, &PostgresDialect);
        let sink = self
            .client
            .copy_in::<_, bytes::Bytes>(&sql)
            .await
            .map_err(map_error)?;
        let mut sink = std::pin::pin!(sink);
        let mut chunk = String::with_capacity(COPY_CHUNK + 4096);
        for row in 0..rows.len() {
            copy_text_row(&mut chunk, rows.cells(row));
            if chunk.len() >= COPY_CHUNK {
                let data = bytes::Bytes::from(std::mem::take(&mut chunk));
                sink.send(data).await.map_err(map_error)?;
            }
        }
        if !chunk.is_empty() {
            sink.send(bytes::Bytes::from(chunk))
                .await
                .map_err(map_error)?;
        }
        sink.as_mut().finish().await.map_err(map_error)
    }
}

/// `COPY … FROM STDIN` and `COPY … TO STDOUT` move their data through the connection, apart
/// from the statement, which a statement run from the editor does not do: tokio-postgres's
/// query path cannot answer the server's `CopyInResponse`, and the connection would be lost.
/// They are refused before anything is sent, saying what to use instead; nothing is reconnected
/// or run again. (Importing rows uses `copy_in` on its own path, `insert_rows`.)
fn refuse_copy_stdio(sql: &str) -> Result<()> {
    match dialect::copy_stdio(sql) {
        None => Ok(()),
        Some(dialect::CopyStdio::FromStdin) => Err(DriverError::Other(
            "the editor cannot send the data of COPY … FROM STDIN: use Import data to load rows \
             into a table (or psql's \\copy)"
                .into(),
        )),
        Some(dialect::CopyStdio::ToStdout) => Err(DriverError::Other(
            "the editor cannot read the data of COPY … TO STDOUT: run the query and use Export, \
             or COPY … TO a file on the server"
                .into(),
        )),
    }
}

/// Bytes of COPY data sent at a time.
const COPY_CHUNK: usize = 256 * 1024;

/// `COPY "schema"."table" ("a", "b") FROM STDIN`: only quoted names; the data follows apart.
pub fn copy_sql(target: &InsertTarget, dialect: &dyn Dialect) -> String {
    format!(
        "COPY {} {} FROM STDIN",
        target.qualified(dialect),
        target.column_list(dialect)
    )
}

/// One row of COPY's text format: values separated by tabs, `\N` for NULL, and backslashes,
/// tabs, newlines and carriage returns escaped, so a value can never end its field or its row.
/// Bytes go as `bytea`'s hex form, `\x` and two digits a byte, its backslash escaped (SDB-464).
fn copy_text_row<'a>(out: &mut String, row: impl IntoIterator<Item = Option<Cell<'a>>>) {
    use std::fmt::Write as _;
    for (i, value) in row.into_iter().enumerate() {
        if i > 0 {
            out.push('\t');
        }
        match value {
            None => out.push_str(r"\N"),
            Some(Cell::Bytes(bytes)) => {
                out.push_str(r"\\x");
                for byte in bytes {
                    let _ = write!(out, "{byte:02x}");
                }
            }
            Some(Cell::Text(text)) => {
                for c in text.chars() {
                    match c {
                        '\\' => out.push_str(r"\\"),
                        '\t' => out.push_str(r"\t"),
                        '\n' => out.push_str(r"\n"),
                        '\r' => out.push_str(r"\r"),
                        other => out.push(other),
                    }
                }
            }
        }
    }
    out.push('\n');
}

#[cfg(test)]
mod copy_tests {
    use super::copy_text_row;
    use spelaion_driver_api::Cell;

    #[test]
    fn copy_rows_escape_everything_that_could_end_a_field() {
        let mut out = String::new();
        copy_text_row(
            &mut out,
            [
                Some(Cell::Text("a\tb\nc\\d\re")),
                None,
                Some(Cell::Text(r"\N")),
                Some(Cell::Text("")),
            ],
        );
        assert_eq!(out, "a\\tb\\nc\\\\d\\re\t\\N\t\\\\N\t\n");
    }

    /// Bytes as `bytea`'s hex form, which holds no tab, line end or lone backslash (SDB-464).
    #[test]
    fn copy_rows_carry_bytes_as_hex() {
        let mut out = String::new();
        copy_text_row(
            &mut out,
            [
                Some(Cell::Bytes(&[0x00, 0x09, 0x0a, 0x5c, 0xff])),
                Some(Cell::Bytes(&[])),
                None,
            ],
        );
        assert_eq!(out, "\\\\x00090a5cff\t\\\\x\t\\N\n");
    }
}

/// tokio-postgres also returns `Some(0)` for statements without a row count (`CREATE TABLE`),
/// indistinguishable from an `UPDATE` that touched no rows. Only these statements have one.
fn reports_row_count(sql: &str) -> bool {
    const COUNTED: &[&str] = &[
        "select", "insert", "update", "delete", "merge", "with", "values", "table", "copy",
        "fetch", "move",
    ];
    let mut rest = sql.trim_start();
    // Skip leading comments.
    loop {
        if let Some(r) = rest.strip_prefix("--") {
            rest = r
                .split_once('\n')
                .map_or("", |(_, after)| after)
                .trim_start();
        } else if let Some(r) = rest.strip_prefix("/*") {
            rest = r
                .split_once("*/")
                .map_or("", |(_, after)| after)
                .trim_start();
        } else {
            break;
        }
    }
    let first = rest
        .split(|c: char| !c.is_ascii_alphabetic())
        .next()
        .unwrap_or("");
    COUNTED.iter().any(|k| first.eq_ignore_ascii_case(k)) || rest.starts_with('(')
}

fn finish_batch(
    schema: &ResultSchema,
    builders: &mut [decode::ColumnBuilder],
) -> Result<RecordBatch> {
    let columns = builders
        .iter_mut()
        .map(decode::ColumnBuilder::finish)
        .collect();
    RecordBatch::try_new(schema.arrow.clone(), columns)
        .map_err(|e| DriverError::Other(e.to_string()))
}

/// Cancellation opens a new connection, which must use the same TLS as the original.
#[derive(Clone)]
struct PgCancel {
    token: CancelToken,
    backend: tokio::task::AbortHandle,
    order: Arc<Order>,
    /// The server's name (TLS checks it) and port, and where the session's connection went
    /// instead when it goes through a tunnel (its local end).
    host: String,
    port: u16,
    connect_addr: Option<std::net::SocketAddr>,
    timeout: Duration,
    tls: Option<MakeRustlsConnect>,
}

/// How long a cancel waits for the server to close its connection once the request is sent.
const CANCEL_CLOSE_WAIT: Duration = Duration::from_secs(5);

#[async_trait]
impl CancelHandle for PgCancel {
    /// Report the first request's outcome to the caller. The next ones, a few and further and
    /// further apart ([`execution::ASK_AGAIN_AFTER`]), outlive this future, and keep the
    /// execution permit until the last request is acknowledged.
    async fn cancel(&self) -> Result<()> {
        let Some(active) = self.order.cancel() else {
            return Ok(());
        };
        let cancel = self.clone();
        let (sender, reply) = tokio::sync::oneshot::channel();
        tokio::spawn(async move {
            let mut reply = Some(sender);
            let mut again = execution::ASK_AGAIN_AFTER.into_iter();
            while !active.finished() {
                let result = cancel.send_request().await;
                let failed = result.is_err();
                if failed {
                    // A request might still reach the server after a send error or timeout.
                    // Close this backend before letting work reach it again.
                    cancel.order.fail();
                    cancel.backend.abort();
                }
                if let Some(reply) = reply.take() {
                    let _ = reply.send(result);
                }
                if failed {
                    return;
                }
                let Some(wait) = again.next() else {
                    active.stop_asking();
                    return;
                };
                active.ended_within(wait).await;
            }
            if let Some(reply) = reply {
                let _ = reply.send(Ok(()));
            }
        });
        reply
            .await
            .map_err(|_| DriverError::Connection("the cancel task stopped".into()))?
    }
}

impl PgCancel {
    /// The server closes the cancel connection after signalling the backend (SDB-266).
    /// Wait for that close; tokio-postgres alone waits only until the request is written.
    async fn send_request(&self) -> Result<()> {
        let failed = |e: String| DriverError::Connection(format!("cancelling: {e}"));
        let connect = async {
            match self.connect_addr {
                Some(addr) => tokio::net::TcpStream::connect(addr).await,
                None => tokio::net::TcpStream::connect((self.host.as_str(), self.port)).await,
            }
        };
        let socket = tokio::time::timeout(self.timeout, connect)
            .await
            .map_err(|_| failed("the server did not answer in time".into()))?
            .map_err(|e| failed(e.to_string()))?;
        let socket = UntilClosed {
            inner: socket,
            write_closed: false,
        };
        let sent = async {
            match &self.tls {
                Some(tls) => {
                    let connector = tokio_postgres::tls::MakeTlsConnect::<
                        UntilClosed<tokio::net::TcpStream>,
                    >::make_tls_connect(
                        &mut tls.clone(), &self.host
                    )
                    .map_err(|e| failed(e.to_string()))?;
                    self.token
                        .cancel_query_raw(socket, connector)
                        .await
                        .map_err(map_error)
                }
                None => self
                    .token
                    .cancel_query_raw(socket, NoTls)
                    .await
                    .map_err(map_error),
            }
        };
        tokio::time::timeout(self.timeout + CANCEL_CLOSE_WAIT, sent)
            .await
            .map_err(|_| failed("the server did not close the cancel connection".into()))?
    }
}

/// The cancel request's socket. Shutting it down also waits until the server closes it: the
/// postmaster's child for a cancel request signals the backend, then exits.
struct UntilClosed<S> {
    inner: S,
    write_closed: bool,
}

impl<S: tokio::io::AsyncRead + Unpin> tokio::io::AsyncRead for UntilClosed<S> {
    fn poll_read(
        self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
        buf: &mut tokio::io::ReadBuf<'_>,
    ) -> std::task::Poll<std::io::Result<()>> {
        std::pin::Pin::new(&mut self.get_mut().inner).poll_read(cx, buf)
    }
}

impl<S: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin> tokio::io::AsyncWrite
    for UntilClosed<S>
{
    fn poll_write(
        self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
        buf: &[u8],
    ) -> std::task::Poll<std::io::Result<usize>> {
        std::pin::Pin::new(&mut self.get_mut().inner).poll_write(cx, buf)
    }

    fn poll_flush(
        self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<std::io::Result<()>> {
        std::pin::Pin::new(&mut self.get_mut().inner).poll_flush(cx)
    }

    fn poll_shutdown(
        self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<std::io::Result<()>> {
        use std::task::Poll;
        let this = self.get_mut();
        if !this.write_closed {
            match std::pin::Pin::new(&mut this.inner).poll_shutdown(cx) {
                Poll::Pending => return Poll::Pending,
                Poll::Ready(result) => result?,
            }
            this.write_closed = true;
        }
        let mut chunk = [0u8; 512];
        loop {
            let mut buf = tokio::io::ReadBuf::new(&mut chunk);
            match std::pin::Pin::new(&mut this.inner).poll_read(cx, &mut buf) {
                Poll::Pending => return Poll::Pending,
                // Closed (or reset): the server is done with the request.
                Poll::Ready(Ok(())) if buf.filled().is_empty() => return Poll::Ready(Ok(())),
                Poll::Ready(Err(_)) => return Poll::Ready(Ok(())),
                Poll::Ready(Ok(())) => {}
            }
        }
    }
}

/// Drives the connection until it closes, collecting server notices.
async fn drive<S, T>(
    mut connection: tokio_postgres::Connection<S, T>,
    notices: Arc<Mutex<Vec<Notice>>>,
) where
    S: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin,
    T: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin,
{
    let mut messages = futures_util::stream::poll_fn(move |cx| connection.poll_message(cx));
    while let Some(message) = messages.next().await {
        match message {
            Ok(AsyncMessage::Notice(n)) => {
                notices.lock().expect("notices lock poisoned").push(Notice {
                    severity: n.severity().to_string(),
                    message: n.message().to_string(),
                })
            }
            Ok(_) => {}
            Err(_) => break,
        }
    }
}

fn decode_error(ty: &Type, e: decode::DecodeError) -> DriverError {
    DriverError::Decode {
        type_name: ty.name().to_string(),
        message: e.to_string(),
    }
}

pub(crate) fn map_error(e: tokio_postgres::Error) -> DriverError {
    if let Some(db) = e.as_db_error() {
        if *db.code() == SqlState::QUERY_CANCELED {
            return DriverError::Cancelled;
        }
        return DriverError::Database {
            code: Some(db.code().code().to_string()),
            message: db.message().to_string(),
            detail: db.detail().map(str::to_string),
            hint: db.hint().map(str::to_string),
            position: match db.position() {
                Some(tokio_postgres::error::ErrorPosition::Original(p)) => Some(*p),
                _ => None,
            },
        };
    }
    // tokio-postgres connection errors hide the cause in `source()`.
    let mut message = e.to_string();
    let mut source = std::error::Error::source(&e);
    while let Some(cause) = source {
        message = format!("{message}: {cause}");
        source = cause.source();
    }
    DriverError::Connection(message)
}

#[cfg(test)]
mod tests {
    use super::reports_row_count;

    #[test]
    fn only_counted_statements_report_rows() {
        for sql in [
            "select 1",
            "INSERT into t values (1)",
            "-- x\n update t set a = 1",
            "/* y */ delete from t",
            "(select 1)",
            "with x as (select 1) select * from x",
        ] {
            assert!(reports_row_count(sql), "{sql}");
        }
        for sql in [
            "create table t (a int)",
            "drop table t",
            "set timezone = 'UTC'",
            "begin",
            "do $$ begin end $$",
        ] {
            assert!(!reports_row_count(sql), "{sql}");
        }
    }
}
