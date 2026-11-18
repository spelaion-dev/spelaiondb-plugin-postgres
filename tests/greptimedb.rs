//! GreptimeDB's PostgreSQL port is reached through this driver (SpelaionDB's SDB-752). Its
//! `pg_catalog` refuses the explorer's queries, so its `information_schema` is read instead.
//!
//! They need `SPELAION_TEST_GREPTIME=host:port` (`testing/compose.yaml`; database `public`, no
//! password); without the variable they are skipped with a notice.

use futures_util::TryStreamExt;
use spelaion_driver_api::{
    ConnectParams, Connection, ConstraintKind, Driver, DriverError, ExecEvent, ExecOptions,
    NameFilter, ObjectKind,
};
use spelaion_driver_postgres::PostgresDriver;

async fn connect() -> Option<Box<dyn Connection>> {
    let Ok(addr) = std::env::var("SPELAION_TEST_GREPTIME") else {
        eprintln!("SPELAION_TEST_GREPTIME not set: test skipped");
        return None;
    };
    let (host, port) = addr
        .rsplit_once(':')
        .expect("SPELAION_TEST_GREPTIME must be host:port");
    let params = ConnectParams {
        host: host.into(),
        port: port.parse().expect("port"),
        user: "greptime".into(),
        database: "public".into(),
        ..Default::default()
    };
    Some(
        PostgresDriver
            .connect(&params)
            .await
            .expect("connecting to the test GreptimeDB"),
    )
}

async fn run(conn: &dyn Connection, sql: &str) -> Result<Vec<ExecEvent>, DriverError> {
    conn.execute(sql, &ExecOptions::default())
        .await?
        .try_collect()
        .await
}

fn names<T>(items: &[T], name: impl Fn(&T) -> &String) -> Vec<&str> {
    items.iter().map(|item| name(item).as_str()).collect()
}

#[tokio::test]
async fn the_explorer_reads_greptimedbs_catalog() {
    let Some(conn) = connect().await else {
        return;
    };
    let conn = conn.as_ref();
    let db = format!("greptime_pg_{}", std::process::id());
    run(conn, &format!("create database {db}")).await.unwrap();
    let checks = async {
        for sql in [
            format!(
                "create table {db}.cpu (host string, \"Data \"\"Center\"\"\" string, \
                 ts timestamp(3) time index, val double default 1.5 comment 'in percent', \
                 primary key (\"Data \"\"Center\"\"\", host))"
            ),
            format!(
                "create table {db}.logs (ts timestamp(3) time index, msg string) \
                 with ('append_mode' = 'true')"
            ),
            format!("create table {db}.bare (ts timestamp(3) time index, n int)"),
            format!("create view {db}.busy as select * from {db}.cpu where val > 90"),
        ] {
            run(conn, &sql).await?;
        }
        let schemas = conn.list_schemas().await?;
        let system = |name: &str| schemas.iter().find(|s| s.name == name).map(|s| s.system);
        assert_eq!(system(&db), Some(false), "{schemas:?}");
        assert_eq!(system("information_schema"), Some(true), "{schemas:?}");
        let objects = conn.list_objects(&db).await?;
        assert_eq!(
            names(&objects, |o| &o.name),
            ["bare", "busy", "cpu", "logs"]
        );
        assert_eq!(objects[1].kind, ObjectKind::View);
        assert_eq!(objects[2].kind, ObjectKind::Table);

        // The name filters, which the server's LIKE does not take as other servers' do.
        let filter = NameFilter {
            include: vec!["C*".into(), "l*".into()],
            exclude: vec!["*s".into()],
        };
        let filtered = conn.list_objects_matching(&db, &filter).await?;
        assert_eq!(names(&filtered, |o| &o.name), ["cpu"]);
        let filter = NameFilter {
            include: vec![db.clone()],
            exclude: vec![],
        };
        let filtered = conn.list_schemas_matching(&filter).await?;
        assert_eq!(names(&filtered, |s| &s.name), [db.as_str()]);

        let cpu = conn.describe_table(&db, "cpu").await?;
        let columns = ["host", "Data \"Center\"", "ts", "val"];
        assert_eq!(names(&cpu.columns, |c| &c.name), columns);
        let val = &cpu.columns[3];
        assert_eq!(val.native_type, "double");
        assert_eq!(val.default.as_deref(), Some("1.5"));
        assert_eq!(val.comment.as_deref(), Some("in percent"));
        assert!(val.nullable && !cpu.columns[2].nullable);
        // A row is its key and its time together; an append-only table keeps equal rows.
        assert_eq!(cpu.primary_key, ["Data \"Center\"", "host", "ts"]);
        assert_eq!(cpu.constraints.len(), 1);
        assert_eq!(cpu.constraints[0].kind, ConstraintKind::PrimaryKey);
        assert_eq!(
            cpu.constraints[0].definition,
            "PRIMARY KEY (\"Data \"\"Center\"\"\", \"host\")"
        );
        assert_eq!(
            names(&cpu.indexes, |i| &i.definition),
            ["TIME INDEX (\"ts\")"]
        );
        assert_eq!(conn.describe_table(&db, "bare").await?.primary_key, ["ts"]);
        assert!(
            conn.describe_table(&db, "logs")
                .await?
                .primary_key
                .is_empty()
        );
        // GreptimeDB lists no columns of a view, in any of its catalogs.
        assert!(conn.describe_table(&db, "busy").await?.columns.is_empty());
        assert!(conn.describe_table(&db, "nothing").await.is_err());

        // Every table at once is each table on its own; a view is not one.
        let tables = conn.describe_tables(&db).await?.expect("a batched read");
        assert_eq!(names(&tables, |t| &t.object.name), ["bare", "cpu", "logs"]);
        for table in &tables {
            let one = conn.describe_table(&db, &table.object.name).await?;
            assert_eq!(*table, one);
        }

        assert_eq!(conn.list_columns(&db).await?.len(), 2 + 4 + 2);
        assert!(conn.list_referencing_keys(&db, "cpu").await?.is_empty());
        // Its catalog keeps none of a relation's details: not told, never shown as nothing.
        assert!(conn.object_properties(&db, "cpu").await?.is_empty());
        assert_eq!(conn.table_partitions(&db, "cpu").await?, None);
        assert_eq!(conn.object_dependencies(&db, "busy").await?, None);
        assert!(conn.list_schema_objects(&db).await?.is_empty());
        assert!(conn.list_server_objects().await?.is_empty());
        let ddl = conn.relation_definition(&db, "cpu").await?;
        assert!(ddl.starts_with("CREATE TABLE"), "{ddl}");
        assert!(
            ddl.contains("TIME INDEX (\"ts\")") && ddl.ends_with(';'),
            "{ddl}"
        );
        let ddl = conn.relation_definition(&db, "busy").await?;
        assert!(ddl.starts_with("CREATE VIEW"), "{ddl}");
        Ok::<_, DriverError>(())
    };
    let outcome = futures_util::FutureExt::catch_unwind(std::panic::AssertUnwindSafe(checks)).await;
    run(conn, &format!("drop database {db}")).await.unwrap();
    match outcome {
        Ok(result) => result.unwrap(),
        Err(panic) => std::panic::resume_unwind(panic),
    }
}
