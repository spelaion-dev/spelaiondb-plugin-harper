//! Tests against a real Harper (the official image, 5.4.3).
//!
//! They need `SPELAION_TEST_HARPER=host:port` (the operations API) and, for TLS,
//! `SPELAION_TEST_HARPER_TLS=host:port` (HTTPS with a certificate for `harper.spelaion.test`
//! signed by `testing/keys/ca.crt`). User `admin`, password `spelaion`. Locally:
//! `ci/services.sh` and
//! `SPELAION_TEST_HARPER=127.0.0.1:19925 SPELAION_TEST_HARPER_TLS=127.0.0.1:19443 cargo test`.
//! Without the variables they are skipped with a notice, which does not count as tested.
//!
//! The plugin sends only SQL, which cannot create a database or a table: each test makes its
//! own through the operations API ([`op`]), in a database of its own, dropped when it ends.

use std::io::{Read, Write};
use std::path::PathBuf;
use std::time::Duration;

use arrow::array::{Array, BooleanArray, Float64Array, Int64Array, StringArray};
use futures_util::TryStreamExt;
use serde_json::{Value, json};
use spelaion_driver_api::{
    ConnectParams, Connection, Driver, DriverError, ExecEvent, ExecOptions, LogicalType,
    ObjectKind, Secret, TlsMode,
};
use spelaion_driver_harper::HarperDriver;

fn addr(variable: &str) -> Option<(String, u16)> {
    let Ok(addr) = std::env::var(variable) else {
        eprintln!("{variable} not set: test skipped");
        return None;
    };
    let (host, port) = addr.rsplit_once(':').expect("host:port");
    Some((host.to_string(), port.parse().expect("port")))
}

fn params(host: String, port: u16) -> ConnectParams {
    ConnectParams {
        host,
        port,
        user: "admin".into(),
        password: Some(Secret::new("spelaion")),
        tls: TlsMode::Disable,
        ..Default::default()
    }
}

/// One operation sent straight to the test server (as `admin`), for what SQL cannot do: its
/// answer, or a panic.
fn op(body: Value) -> Value {
    let (host, port) = addr("SPELAION_TEST_HARPER").expect("the test server");
    let mut stream = std::net::TcpStream::connect((host.as_str(), port)).expect("connects");
    let body = body.to_string();
    write!(
        stream,
        "POST / HTTP/1.1\r\nHost: {host}:{port}\r\nAuthorization: Basic YWRtaW46c3BlbGFpb24=\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
        body.len()
    )
    .unwrap();
    let mut answer = String::new();
    stream.read_to_string(&mut answer).unwrap();
    let (head, rest) = answer.split_once("\r\n\r\n").expect("an HTTP answer");
    assert!(head.starts_with("HTTP/1.1 200"), "{body}: {answer}");
    // A chunked body: its chunks' sizes are lines of their own; the JSON is what is left.
    let text = if head
        .to_ascii_lowercase()
        .contains("transfer-encoding: chunked")
    {
        let mut out = String::new();
        let mut lines = rest.split("\r\n");
        while let Some(size) = lines.next() {
            let size = usize::from_str_radix(size.trim(), 16).unwrap_or(0);
            if size == 0 {
                break;
            }
            out.push_str(lines.next().unwrap_or(""));
        }
        out
    } else {
        rest.to_string()
    };
    serde_json::from_str(&text).unwrap_or_else(|e| panic!("{e}: {text}"))
}

/// A database of this test's own, made anew, and its tables with `id` as their primary key.
fn database(test: &str, tables: &[&str]) -> String {
    let db = format!("t{}_{test}", std::process::id());
    // Dropped first if an earlier run left it.
    let described = op(json!({ "operation": "describe_all" }));
    if described.get(&db).is_some() {
        op(json!({ "operation": "drop_database", "database": db }));
    }
    op(json!({ "operation": "create_database", "database": db }));
    for table in tables {
        op(
            json!({ "operation": "create_table", "database": db, "table": table, "primary_key": "id" }),
        );
    }
    db
}

fn drop_database(db: &str) {
    op(json!({ "operation": "drop_database", "database": db }));
}

async fn connect() -> Option<Box<dyn Connection>> {
    let (host, port) = addr("SPELAION_TEST_HARPER")?;
    Some(
        HarperDriver
            .connect(&params(host, port))
            .await
            .expect("connects"),
    )
}

async fn run(conn: &dyn Connection, statement: &str) -> Result<Vec<ExecEvent>, DriverError> {
    conn.execute(statement, &ExecOptions::default())
        .await?
        .try_collect()
        .await
}

/// The result's columns (name, logical type, native type) and its batches.
async fn result(
    conn: &dyn Connection,
    statement: &str,
) -> (
    Vec<(String, LogicalType, String)>,
    Vec<arrow::array::RecordBatch>,
) {
    let events = run(conn, statement)
        .await
        .unwrap_or_else(|e| panic!("{statement}: {e}"));
    let mut header = Vec::new();
    let mut batches = Vec::new();
    for event in events {
        match event {
            ExecEvent::Columns(schema) => {
                header = schema
                    .columns
                    .iter()
                    .map(|c| (c.name.clone(), c.logical, c.native_type.clone()))
                    .collect();
            }
            ExecEvent::Batch(batch) => batches.push(batch),
            _ => {}
        }
    }
    (header, batches)
}

fn text(batch: &arrow::array::RecordBatch, column: usize, row: usize) -> String {
    batch
        .column(column)
        .as_any()
        .downcast_ref::<StringArray>()
        .expect("a text column")
        .value(row)
        .to_string()
}

fn position(header: &[(String, LogicalType, String)], name: &str) -> usize {
    header
        .iter()
        .position(|(n, _, _)| n == name)
        .unwrap_or_else(|| panic!("no column {name} in {header:?}"))
}

fn done(events: &[ExecEvent]) -> Option<Option<u64>> {
    events.iter().find_map(|e| match e {
        ExecEvent::Done { rows_affected } => Some(*rows_affected),
        _ => None,
    })
}

#[tokio::test]
async fn value_zoo() {
    let Some(conn) = connect().await else { return };
    let conn = conn.as_ref();
    let db = database("zoo", &["animal"]);
    op(
        json!({ "operation": "insert", "database": db, "table": "animal", "records": [
        { "id": 1, "name": "ñandú 🐦", "n": 9007199254740991i64, "f": 1.5, "yes": true,
          "nothing": null, "tags": ["a", 1], "where": { "lat": 1.25 } },
        { "id": 2, "name": "Bob", "n": -2, "f": 2, "yes": false }
    ] }),
    );
    let (header, batches) = result(
        conn,
        &format!("SELECT id, name, n, f, yes, nothing, tags, `where` FROM {db}.animal ORDER BY id"),
    )
    .await;
    let types: Vec<(&str, LogicalType, &str)> = header
        .iter()
        .map(|(n, l, t)| (n.as_str(), *l, t.as_str()))
        .collect();
    for (name, logical, native) in [
        ("id", LogicalType::Int, "number"),
        ("name", LogicalType::Text, "string"),
        ("n", LogicalType::Int, "number"),
        ("f", LogicalType::Float, "number"),
        ("yes", LogicalType::Bool, "boolean"),
        ("tags", LogicalType::Json, "array"),
        ("where", LogicalType::Json, "object"),
    ] {
        assert!(
            types.contains(&(name, logical, native)),
            "{name}: {types:?}"
        );
    }
    let batch = &batches[0];
    assert_eq!(batch.num_rows(), 2);
    assert_eq!(text(batch, position(&header, "name"), 0), "ñandú 🐦");
    let n = batch
        .column(position(&header, "n"))
        .as_any()
        .downcast_ref::<Int64Array>()
        .unwrap();
    assert_eq!((n.value(0), n.value(1)), (9007199254740991, -2));
    let f = batch
        .column(position(&header, "f"))
        .as_any()
        .downcast_ref::<Float64Array>()
        .unwrap();
    assert_eq!((f.value(0), f.value(1)), (1.5, 2.0));
    let yes = batch
        .column(position(&header, "yes"))
        .as_any()
        .downcast_ref::<BooleanArray>()
        .unwrap();
    assert!(yes.value(0) && !yes.value(1));
    assert_eq!(text(batch, position(&header, "tags"), 0), r#"["a",1]"#);
    assert_eq!(
        text(batch, position(&header, "where"), 0),
        r#"{"lat":1.25}"#
    );
    assert!(batch.column(position(&header, "tags")).is_null(1));
    // `*` gives Harper's own timestamps too, in milliseconds.
    let (header, _) = result(conn, &format!("SELECT * FROM {db}.animal WHERE id = 1")).await;
    let created = &header[position(&header, "__createdtime__")];
    assert_eq!(created.2, "number");
    drop_database(&db);
}

/// What the core checked is what the server runs: no encoding on the way changes a character.
#[tokio::test]
async fn a_statement_reaches_the_server_as_it_was_written() {
    let Some(conn) = connect().await else { return };
    let (header, batches) = result(
        conn.as_ref(),
        "SELECT 'a+b %41 & ñ' AS s, 'it''s' AS t, 'x\\'y' AS u",
    )
    .await;
    assert_eq!(text(&batches[0], position(&header, "s"), 0), "a+b %41 & ñ");
    assert_eq!(text(&batches[0], position(&header, "t"), 0), "it's");
    assert_eq!(text(&batches[0], position(&header, "u"), 0), "x'y");
}

/// The plugin never splits: given two statements, Harper runs the first and drops the second
/// without a word, which is why SpelaionDB's core sends one at a time.
#[tokio::test]
async fn harper_runs_only_the_first_of_two_statements() {
    let Some(conn) = connect().await else { return };
    let conn = conn.as_ref();
    let db = database("two", &["t"]);
    let events = run(
        conn,
        &format!(
            "INSERT INTO {db}.t (id, n) VALUES (1, 1); INSERT INTO {db}.t (id, n) VALUES (2, 2)"
        ),
    )
    .await
    .unwrap();
    assert_eq!(done(&events), Some(Some(1)));
    let (_, batches) = result(conn, &format!("SELECT id FROM {db}.t")).await;
    assert_eq!(batches[0].num_rows(), 1, "the second statement never ran");
    drop_database(&db);
}

#[tokio::test]
async fn errors_are_the_servers_and_the_session_survives() {
    let Some(conn) = connect().await else { return };
    let conn = conn.as_ref();
    for (statement, code) in [
        ("SELECT name FROM nowhere_db.nowhere_table", "404"),
        ("SELECT name FROM", "400"),
        // A line break after the first word: Harper cannot name the statement.
        ("SELECT\n1 AS one", "500"),
    ] {
        match run(conn, statement).await {
            Err(DriverError::Database {
                code: got, message, ..
            }) => {
                assert_eq!(got.as_deref(), Some(code), "{statement}: {message}")
            }
            other => panic!("{statement}: {other:?}"),
        }
    }
    let (_, batches) = result(conn, "SELECT 1 AS one").await;
    assert_eq!(batches[0].num_rows(), 1);
}

/// A change says how many records it changed; a `SELECT` says nothing.
#[tokio::test]
async fn a_change_reports_the_records_it_changed() {
    let Some(conn) = connect().await else { return };
    let conn = conn.as_ref();
    let db = database("counts", &["t"]);
    let inserted = run(
        conn,
        &format!("INSERT INTO {db}.t (id, n) VALUES (1, 1), (2, 2)"),
    )
    .await
    .unwrap();
    assert_eq!(done(&inserted), Some(Some(2)));
    let updated = run(conn, &format!("UPDATE {db}.t SET n = 5 WHERE id = 2"))
        .await
        .unwrap();
    assert_eq!(done(&updated), Some(Some(1)));
    let deleted = run(conn, &format!("DELETE FROM {db}.t WHERE id = 1"))
        .await
        .unwrap();
    assert_eq!(done(&deleted), Some(Some(1)));
    let selected = run(conn, &format!("SELECT * FROM {db}.t")).await.unwrap();
    assert_eq!(done(&selected), Some(None));
    drop_database(&db);
}

#[tokio::test]
async fn batches_respect_the_batch_size() {
    let Some(conn) = connect().await else { return };
    let db = database("batches", &["t"]);
    let records: Vec<Value> = (0..10).map(|i| json!({ "id": i })).collect();
    op(json!({ "operation": "insert", "database": db, "table": "t", "records": records }));
    let options = ExecOptions {
        batch_size: 3,
        ..ExecOptions::default()
    };
    let events: Vec<ExecEvent> = conn
        .execute(&format!("SELECT id FROM {db}.t ORDER BY id"), &options)
        .await
        .unwrap()
        .try_collect()
        .await
        .unwrap();
    let sizes: Vec<usize> = events
        .iter()
        .filter_map(|e| match e {
            ExecEvent::Batch(b) => Some(b.num_rows()),
            _ => None,
        })
        .collect();
    assert_eq!(sizes, [3, 3, 3, 1]);
    drop_database(&db);
}

#[tokio::test]
async fn the_explorer_lists_databases_tables_and_attributes() {
    let Some(conn) = connect().await else { return };
    let conn = conn.as_ref();
    let db = database("explorer", &["dog", "we'ird"]);
    op(
        json!({ "operation": "insert", "database": db, "table": "dog", "records": [
        { "id": 1, "name": "Penny", "age": 7 }
    ] }),
    );
    let schemas: Vec<String> = conn
        .list_schemas()
        .await
        .unwrap()
        .into_iter()
        .map(|s| s.name)
        .collect();
    assert!(schemas.contains(&db), "{schemas:?}");
    assert!(!schemas.contains(&"system".to_string()), "{schemas:?}");
    let objects = conn.list_objects(&db).await.unwrap();
    let names: Vec<(&str, ObjectKind)> =
        objects.iter().map(|o| (o.name.as_str(), o.kind)).collect();
    assert_eq!(
        names,
        [("dog", ObjectKind::Table), ("we'ird", ObjectKind::Table)]
    );
    let table = conn.describe_table(&db, "dog").await.unwrap();
    assert_eq!(table.primary_key, ["id"]);
    let columns: Vec<&str> = table.columns.iter().map(|c| c.name.as_str()).collect();
    assert_eq!(columns[0], "id");
    for name in ["name", "age", "__createdtime__", "__updatedtime__"] {
        assert!(columns.contains(&name), "{name}: {columns:?}");
    }
    assert!(conn.describe_table(&db, "nope").await.is_err());
    // A connection that names a database sees that one alone.
    let (host, port) = addr("SPELAION_TEST_HARPER").unwrap();
    let one = HarperDriver
        .connect(&ConnectParams {
            database: db.clone(),
            ..params(host, port)
        })
        .await
        .unwrap();
    assert_eq!(one.current_database().await.unwrap(), Some(db.clone()));
    let only: Vec<String> = one
        .list_schemas()
        .await
        .unwrap()
        .into_iter()
        .map(|s| s.name)
        .collect();
    assert_eq!(only, std::slice::from_ref(&db));
    assert_eq!(one.list_objects(&db).await.unwrap().len(), 2);
    drop_database(&db);
}

#[tokio::test]
async fn a_wrong_password_is_refused_and_never_shown_and_a_missing_role_is_the_statements() {
    let Some((host, port)) = addr("SPELAION_TEST_HARPER") else {
        return;
    };
    let wrong = ConnectParams {
        password: Some(Secret::new("not-the-password-42")),
        ..params(host.clone(), port)
    };
    let Err(refused) = HarperDriver.connect(&wrong).await else {
        panic!("a wrong password was accepted");
    };
    let message = refused.to_string();
    assert!(matches!(refused, DriverError::Connection(_)), "{message}");
    assert!(
        message.contains("refused the user or password"),
        "{message}"
    );
    assert!(!message.contains("not-the-password-42"), "{message}");
    // A user whose role may read nothing logs in; what it may not run is refused as the
    // statement's.
    let db = database("roles", &["t"]);
    let user = format!("norole{}", std::process::id());
    let role = format!("{user}_role");
    op(json!({ "operation": "add_role", "role": role, "permission": { "super_user": false } }));
    op(
        json!({ "operation": "add_user", "role": role, "username": user, "password": "norole-pw-1", "active": true }),
    );
    let limited = HarperDriver
        .connect(&ConnectParams {
            user: user.clone(),
            password: Some(Secret::new("norole-pw-1")),
            ..params(host, port)
        })
        .await
        .expect("a user without permissions logs in");
    let denied = run(limited.as_ref(), &format!("SELECT * FROM {db}.t")).await;
    op(json!({ "operation": "drop_user", "username": user }));
    op(json!({ "operation": "drop_role", "id": role }));
    drop_database(&db);
    match denied {
        Err(DriverError::Database { code, .. }) => assert_eq!(code.as_deref(), Some("403")),
        other => panic!("{other:?}"),
    }
}

/// Harper goes on with a request whose client has gone, so nothing here claims to cancel one.
#[tokio::test]
async fn a_statement_cannot_be_cancelled_and_says_so() {
    let Some(conn) = connect().await else { return };
    assert!(!conn.capabilities().cancel);
    let refused = conn.cancel_handle().cancel().await.unwrap_err();
    assert!(
        refused.to_string().contains("cannot be cancelled"),
        "{refused}"
    );
}

/// `prefer`, the connection form's default: plain HTTP against a plain port, TLS against an
/// HTTPS one.
#[tokio::test]
async fn prefer_speaks_plain_http_to_a_plain_port_and_tls_to_a_tls_one() {
    let Some((host, port)) = addr("SPELAION_TEST_HARPER") else {
        return;
    };
    let prefer = ConnectParams {
        tls: TlsMode::Prefer,
        ..params(host, port)
    };
    let started = std::time::Instant::now();
    let conn = HarperDriver.connect(&prefer).await.expect("connects");
    assert!(
        started.elapsed() < Duration::from_secs(8),
        "{:?}",
        started.elapsed()
    );
    let (_, batches) = result(conn.as_ref(), "SELECT 1 AS one").await;
    assert_eq!(batches[0].num_rows(), 1);

    let Some((tls_host, tls_port)) = addr("SPELAION_TEST_HARPER_TLS") else {
        return;
    };
    let over_tls = ConnectParams {
        tls: TlsMode::Prefer,
        ..params(tls_host, tls_port)
    };
    let conn = HarperDriver.connect(&over_tls).await.expect("connects");
    let (_, batches) = result(conn.as_ref(), "SELECT 1 AS one").await;
    assert_eq!(batches[0].num_rows(), 1);
}

fn keys() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("testing/keys")
}

/// TLS to 127.0.0.1, the address a tunnel gives, with the certificate checked against the
/// connection's host name.
#[tokio::test]
async fn tls_is_verified_against_the_host_name_not_the_address() {
    let Some((host, port)) = addr("SPELAION_TEST_HARPER_TLS") else {
        return;
    };
    let address = format!("{host}:{port}")
        .parse::<std::net::SocketAddr>()
        .expect("an address");
    let tls = |name: &str| ConnectParams {
        host: name.into(),
        port,
        connect_addr: Some(address),
        tls: TlsMode::VerifyFull,
        ca_certificate: Some(keys().join("ca.crt")),
        ..params(name.into(), port)
    };
    let conn = HarperDriver
        .connect(&tls("harper.spelaion.test"))
        .await
        .expect("connects over TLS");
    let (header, batches) = result(conn.as_ref(), "SELECT 'over tls' AS s").await;
    assert_eq!(text(&batches[0], position(&header, "s"), 0), "over tls");
    let Err(refused) = HarperDriver.connect(&tls("another.spelaion.test")).await else {
        panic!("a certificate for another name was accepted");
    };
    assert!(refused.to_string().contains("TLS"), "{refused}");
}
