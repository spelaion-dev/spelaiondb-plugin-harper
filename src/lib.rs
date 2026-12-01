//! Harper for SpelaionDB (ADR-056 and ADR-096 there): Harper's SQL, read by SpelaionDB's core
//! (its `harper` dialect splits, quotes and guards it) and sent here one statement at a time,
//! each run as it is written through Harper's operations API (`POST /`, port 9925) in its `sql`
//! operation.
//!
//! - `http.rs` opens the plugin's own connections to `connect_addr` when it is given (the local
//!   end of SpelaionDB's tunnel or proxy), never through a system proxy, with TLS verified
//!   against `host` (`tls.rs`, libpq's modes). The user and password travel in HTTP Basic on
//!   every request; the server keeps no session.
//! - `result.rs` turns Harper's JSON records into rows.
//! - The explorer: Harper's databases are the schemas (every one the user may see, or only the
//!   one the connection's `database` names) and their tables the objects, from `describe_all` /
//!   `describe_database`; a table's attributes, its primary key first, are its columns, from
//!   `describe_table`.
//!
//! Only three operations are ever sent: `sql`, the `describe_*` ones and `user_info` (which
//! checks the login when connecting), plus `registration_info` for the server's version. No
//! administrative operation. A running statement cannot be cancelled: Harper goes on with a
//! request whose client has gone, and has no operation that stops one. Requests of a session go
//! one at a time through an actor (a tokio task).

mod http;
mod result;
mod tls;

use std::collections::BTreeMap;
use std::sync::Arc;

use async_trait::async_trait;
use serde_json::{Map, Value, json};
use spelaion_driver_api::{
    CancelHandle, Capabilities, ColumnInfo, ConnectParams, Connection, Driver, DriverError,
    EventStream, ExecEvent, ExecOptions, ObjectInfo, ObjectKind, Result, SchemaInfo, TableInfo,
};
use tokio::sync::{mpsc, oneshot};

/// The operations API's one endpoint.
const OPERATIONS: &str = "/";

/// The Harper driver. `user` and `password` log in; `database`, when set, is the one database
/// the explorer shows.
#[derive(Debug, Default, Clone)]
pub struct HarperDriver;

#[async_trait]
impl Driver for HarperDriver {
    fn engine(&self) -> &str {
        "harper"
    }

    async fn connect(&self, params: &ConnectParams) -> Result<Box<dyn Connection>> {
        if let Some(key) = params.options.keys().next() {
            return Err(DriverError::Connection(format!(
                "{key} is not a setting of a Harper connection"
            )));
        }
        if params.client_certificate.is_some() || params.client_key.is_some() {
            return Err(DriverError::Connection(
                "this plugin logs in to Harper with a user and a password: client certificates are not supported".into(),
            ));
        }
        let database = params.database.trim();
        let database = (!database.is_empty()).then(|| database.to_string());
        let tls = tls::configure(params.tls, params.ca_certificate.as_deref())?;
        let endpoint = Arc::new(http::Endpoint::new(
            params.host.clone(),
            params.port,
            params.connect_addr,
            tls,
            params.connect_timeout(),
            params.user.clone(),
            params.password.clone(),
        ));
        let mut client = http::Client::new(endpoint.clone());
        // The first request checks the server, the TLS and the login, and reads no data.
        match tokio::time::timeout(
            params.connect_timeout(),
            operation(&mut client, &endpoint, json!({ "operation": "user_info" })),
        )
        .await
        {
            Ok(Ok(_)) => {}
            Ok(Err(e)) => return Err(e),
            Err(_) => {
                return Err(DriverError::Connection(format!(
                    "the server did not answer within {} s",
                    params.connect_timeout().as_secs()
                )));
            }
        }
        let (commands, inbox) = mpsc::unbounded_channel();
        tokio::spawn(actor(client, endpoint, database.clone(), inbox));
        Ok(Box::new(HarperConnection {
            commands,
            database,
            cancel: Arc::new(NoCancel),
            capabilities: Capabilities {
                schemas: true,
                ..Capabilities::default()
            },
        }))
    }
}

// ------------------------------------------------------------------------------ requests

/// One operation, and what the server answered when it succeeded.
async fn operation(
    client: &mut http::Client,
    endpoint: &http::Endpoint,
    body: Value,
) -> Result<Value> {
    let answer = client
        .post(OPERATIONS, body.to_string())
        .await
        .map_err(|e| scrubbed(e, endpoint))?;
    read(answer, endpoint)
}

/// What the server's answer says: its JSON when it succeeded, or its `{"error": …}`.
fn read(answer: http::Answer, endpoint: &http::Endpoint) -> Result<Value> {
    let status = answer.status;
    let parsed = serde_json::from_slice::<Value>(&answer.body).ok();
    if status.is_success()
        && let Some(value) = parsed
    {
        return Ok(value);
    }
    let message = parsed
        .as_ref()
        .and_then(|v| v.get("error"))
        .and_then(Value::as_str)
        .map(|m| endpoint.scrub(m))
        .unwrap_or_else(|| endpoint.scrub(String::from_utf8_lossy(&answer.body).trim()));
    if status == hyper::StatusCode::UNAUTHORIZED {
        return Err(DriverError::Connection(if message.is_empty() {
            "the server refused the user or password".into()
        } else {
            format!("the server refused the user or password: {message}")
        }));
    }
    if parsed.is_none() || status.is_success() {
        return Err(DriverError::Connection(if message.is_empty() {
            format!("the server answered {status}")
        } else {
            format!("the server answered {status}: {message}")
        }));
    }
    // A statement or operation the server refused: 400 one it could not read, 403 one the
    // user's role may not run, 404 a database or table it does not have, 500 one that failed.
    Err(DriverError::Database {
        code: Some(status.as_u16().to_string()),
        message: if message.is_empty() {
            "the statement failed".into()
        } else {
            message
        },
        detail: None,
        hint: None,
        position: None,
    })
}

/// What a statement gave back: its records, or how many records it changed.
enum Outcome {
    Rows(Vec<Value>),
    Changed(u64),
}

/// The answer of the `sql` operation: a list of records for a `SELECT`, or a message with the
/// keys an `INSERT` (`inserted_hashes`), an `UPDATE` (`update_hashes`) or a `DELETE`
/// (`deleted_hashes`) changed.
fn outcome(value: Value) -> Outcome {
    match value {
        Value::Array(rows) => Outcome::Rows(rows),
        Value::Object(map) => {
            let changed = ["inserted_hashes", "update_hashes", "deleted_hashes"]
                .iter()
                .filter_map(|key| map.get(*key).and_then(Value::as_array))
                .map(|keys| keys.len() as u64)
                .sum();
            Outcome::Changed(changed)
        }
        other => Outcome::Rows(vec![other]),
    }
}

fn scrubbed(e: DriverError, endpoint: &http::Endpoint) -> DriverError {
    match e {
        DriverError::Connection(m) => DriverError::Connection(endpoint.scrub(&m)),
        DriverError::Other(m) => DriverError::Other(endpoint.scrub(&m)),
        other => other,
    }
}

// ------------------------------------------------------------------------------ the catalog

/// Each database's tables, as `describe_all` or `describe_database` gives them.
type Catalog = BTreeMap<String, BTreeMap<String, Map<String, Value>>>;

/// The catalog from `describe_all` (every database) or `describe_database` (one: its tables at
/// the top), of `database` alone when it is given.
fn catalog(described: Value, database: Option<&str>) -> Catalog {
    let mut out = Catalog::new();
    let Value::Object(top) = described else {
        return out;
    };
    match database {
        Some(database) => {
            let tables = out.entry(database.to_string()).or_default();
            for (name, table) in top {
                if let Value::Object(table) = table {
                    tables.insert(name, table);
                }
            }
        }
        None => {
            for (db, tables) in top {
                let entry = out.entry(db).or_default();
                if let Value::Object(tables) = tables {
                    for (name, table) in tables {
                        if let Value::Object(table) = table {
                            entry.insert(name, table);
                        }
                    }
                }
            }
        }
    }
    out
}

/// The databases as schemas. `system`, Harper's own, is never in `describe_all`.
fn schemas(catalog: &Catalog) -> Vec<SchemaInfo> {
    catalog
        .keys()
        .map(|name| SchemaInfo {
            name: name.clone(),
            system: name == "system",
        })
        .collect()
}

fn table_object(database: &str, name: &str, table: &Map<String, Value>) -> ObjectInfo {
    let primary_key = table
        .get("primary_key")
        .or_else(|| table.get("hash_attribute"))
        .and_then(Value::as_str);
    ObjectInfo {
        schema: database.to_string(),
        name: name.to_string(),
        kind: ObjectKind::Table,
        estimated_rows: table.get("record_count").and_then(Value::as_i64),
        comment: primary_key.map(|k| format!("primary key {k}")),
    }
}

fn objects(catalog: &Catalog, database: &str) -> Result<Vec<ObjectInfo>> {
    let Some(tables) = catalog.get(database) else {
        return Err(DriverError::Other(format!(
            "there is no database {database} this connection sees"
        )));
    };
    Ok(tables
        .iter()
        .map(|(name, table)| table_object(database, name, table))
        .collect())
}

/// A table described: its attributes as columns, the primary key first. A table without a
/// schema takes any attribute, so its attributes are those seen so far and their type is
/// `any`; a table with a schema says each one's type.
fn described(database: &str, name: &str, table: &Map<String, Value>) -> TableInfo {
    let primary_key = table
        .get("primary_key")
        .or_else(|| table.get("hash_attribute"))
        .and_then(Value::as_str)
        .map(str::to_string);
    let mut columns: Vec<ColumnInfo> = table
        .get("attributes")
        .and_then(Value::as_array)
        .map(|attributes| {
            attributes
                .iter()
                .filter_map(|a| {
                    let name = a.get("attribute")?.as_str()?.to_string();
                    let key = Some(&name) == primary_key.as_ref();
                    Some(ColumnInfo {
                        native_type: a
                            .get("type")
                            .and_then(Value::as_str)
                            .unwrap_or("any")
                            .to_string(),
                        nullable: !key && a.get("nullable").and_then(Value::as_bool) != Some(false),
                        default: None,
                        comment: a
                            .get("indexed")
                            .and_then(Value::as_bool)
                            .filter(|i| *i)
                            .map(|_| "indexed".to_string()),
                        name,
                    })
                })
                .collect()
        })
        .unwrap_or_default();
    if let Some(key) = &primary_key
        && let Some(at) = columns.iter().position(|c| &c.name == key)
    {
        let column = columns.remove(at);
        columns.insert(0, column);
    }
    TableInfo {
        object: table_object(database, name, table),
        columns,
        primary_key: primary_key.into_iter().collect(),
        indexes: Vec::new(),
        foreign_keys: Vec::new(),
        constraints: Vec::new(),
    }
}

// ------------------------------------------------------------------------------ the session

type Reply<T> = oneshot::Sender<Result<T>>;

enum Command {
    Execute {
        statement: String,
        batch_size: usize,
        events: mpsc::Sender<Result<ExecEvent>>,
    },
    Version(Reply<String>),
    Catalog(Reply<Catalog>),
    Describe(String, String, Reply<TableInfo>),
}

/// The operation that describes what the connection shows: one database, or all of them.
fn describe_operation(database: Option<&str>) -> Value {
    match database {
        Some(database) => json!({ "operation": "describe_database", "database": database }),
        None => json!({ "operation": "describe_all" }),
    }
}

async fn actor(
    mut client: http::Client,
    endpoint: Arc<http::Endpoint>,
    database: Option<String>,
    mut inbox: mpsc::UnboundedReceiver<Command>,
) {
    while let Some(command) = inbox.recv().await {
        match command {
            Command::Execute {
                statement,
                batch_size,
                events,
            } => {
                let body = json!({ "operation": "sql", "sql": statement });
                let result = operation(&mut client, &endpoint, body)
                    .await
                    .and_then(|value| match outcome(value) {
                        Outcome::Rows(rows) => {
                            let rows = result::rows(rows);
                            Ok((result::batches(&rows, batch_size)?, None))
                        }
                        Outcome::Changed(n) => Ok((None, Some(n))),
                    });
                match result {
                    Ok((batches, changed)) => {
                        if let Some((schema, batches)) = batches {
                            if events.send(Ok(ExecEvent::Columns(schema))).await.is_err() {
                                continue;
                            }
                            for batch in batches {
                                if events.send(Ok(ExecEvent::Batch(batch))).await.is_err() {
                                    break;
                                }
                            }
                        }
                        let _ = events
                            .send(Ok(ExecEvent::Done {
                                rows_affected: changed,
                            }))
                            .await;
                    }
                    Err(e) => {
                        let _ = events.send(Err(e)).await;
                    }
                }
            }
            Command::Version(reply) => {
                // `registration_info` is the one operation that says the version; a server that
                // drops it is still Harper.
                let version = operation(
                    &mut client,
                    &endpoint,
                    json!({ "operation": "registration_info" }),
                )
                .await
                .ok()
                .and_then(|v| v.get("version").and_then(Value::as_str).map(str::to_string));
                let _ = reply.send(Ok(match version {
                    Some(version) => format!("Harper {version}"),
                    None => "Harper".to_string(),
                }));
            }
            Command::Catalog(reply) => {
                let result = operation(
                    &mut client,
                    &endpoint,
                    describe_operation(database.as_deref()),
                )
                .await
                .map(|v| catalog(v, database.as_deref()));
                let _ = reply.send(result);
            }
            Command::Describe(schema, name, reply) => {
                let body =
                    json!({ "operation": "describe_table", "database": schema, "table": name });
                let result = operation(&mut client, &endpoint, body)
                    .await
                    .and_then(|v| match v {
                        Value::Object(table) => Ok(described(&schema, &name, &table)),
                        _ => Err(DriverError::Other(format!(
                            "{schema} has no table {name} to describe"
                        ))),
                    });
                let _ = reply.send(result);
            }
        }
    }
}

struct HarperConnection {
    commands: mpsc::UnboundedSender<Command>,
    /// The one database the explorer shows, when the connection names one.
    database: Option<String>,
    cancel: Arc<NoCancel>,
    capabilities: Capabilities,
}

fn gone() -> DriverError {
    DriverError::Connection("the Harper connection is closed".into())
}

impl HarperConnection {
    async fn ask<T>(&self, make: impl FnOnce(Reply<T>) -> Command) -> Result<T> {
        let (tx, rx) = oneshot::channel();
        self.commands.send(make(tx)).map_err(|_| gone())?;
        rx.await.map_err(|_| gone())?
    }
}

#[async_trait]
impl Connection for HarperConnection {
    fn capabilities(&self) -> &Capabilities {
        &self.capabilities
    }

    /// One statement, sent exactly as SpelaionDB's core gives it: the plugin never reads it.
    async fn execute(&self, sql: &str, opts: &ExecOptions) -> Result<EventStream> {
        let (events, rx) = mpsc::channel(4);
        self.commands
            .send(Command::Execute {
                statement: sql.to_string(),
                batch_size: opts.batch_size.max(1),
                events,
            })
            .map_err(|_| gone())?;
        Ok(Box::pin(futures_util::stream::unfold(
            rx,
            |mut rx| async move { rx.recv().await.map(|event| (event, rx)) },
        )))
    }

    fn cancel_handle(&self) -> Arc<dyn CancelHandle> {
        self.cancel.clone()
    }

    async fn server_version(&self) -> Result<String> {
        self.ask(Command::Version).await
    }

    async fn current_database(&self) -> Result<Option<String>> {
        Ok(self.database.clone())
    }

    async fn database_context(&self) -> Result<Option<String>> {
        self.current_database().await
    }

    /// A Harper statement names its table's database (`db.table`): there is no database to move
    /// to, only the one the connection names.
    async fn select_database(&self, database: &str) -> Result<()> {
        if self.database.as_deref() == Some(database) {
            return Ok(());
        }
        Err(DriverError::Other(
            "a Harper statement names each table's database (database.table): there is no database to change to".into(),
        ))
    }

    async fn list_databases(&self) -> Result<Vec<String>> {
        Ok(self.ask(Command::Catalog).await?.into_keys().collect())
    }

    async fn list_schemas(&self) -> Result<Vec<SchemaInfo>> {
        Ok(schemas(&self.ask(Command::Catalog).await?))
    }

    async fn list_objects(&self, schema: &str) -> Result<Vec<ObjectInfo>> {
        objects(&self.ask(Command::Catalog).await?, schema)
    }

    async fn describe_table(&self, schema: &str, name: &str) -> Result<TableInfo> {
        let (schema, name) = (schema.to_string(), name.to_string());
        self.ask(|reply| Command::Describe(schema, name, reply))
            .await
    }
}

/// A Harper statement cannot be cancelled here (`Capabilities::cancel` is false): Harper goes
/// on with a request whose client has gone, and has no operation that stops one.
struct NoCancel;

#[async_trait]
impl CancelHandle for NoCancel {
    async fn cancel(&self) -> Result<()> {
        Err(DriverError::Other(
            "a Harper statement cannot be cancelled".into(),
        ))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn json(text: &str) -> Value {
        serde_json::from_str(text).unwrap()
    }

    #[test]
    fn a_change_counts_the_keys_it_changed() {
        let changed = |text: &str| match outcome(json(text)) {
            Outcome::Changed(n) => n,
            Outcome::Rows(_) => panic!("{text}"),
        };
        assert_eq!(
            changed(
                r#"{"message":"inserted 2 of 2 records","inserted_hashes":[1,2],"skipped_hashes":[]}"#
            ),
            2
        );
        assert_eq!(
            changed(
                r#"{"message":"updated 3 of 3 records","update_hashes":[1,2,4],"skipped_hashes":[]}"#
            ),
            3
        );
        assert_eq!(
            changed(
                r#"{"message":"0 of 0 records successfully deleted","deleted_hashes":[],"skipped_hashes":[]}"#
            ),
            0
        );
        assert!(matches!(outcome(json("[]")), Outcome::Rows(rows) if rows.is_empty()));
    }

    fn all() -> Value {
        json(
            r#"{"dev":{"dog":{"schema":"dev","name":"dog","primary_key":"id","record_count":3,
                 "attributes":[{"attribute":"__createdtime__","indexed":true},{"attribute":"name","indexed":true},{"attribute":"id","is_primary_key":true},{"attribute":"age"}]},
                 "we'ird":{"schema":"dev","name":"we'ird","primary_key":"id","attributes":[{"attribute":"id"}]}},
               "old":{"t":{"hash_attribute":"key","attributes":[{"attribute":"key"},{"attribute":"n","type":"Int","nullable":false}]}}}"#,
        )
    }

    #[test]
    fn databases_are_schemas_and_tables_objects() {
        let catalog = catalog(all(), None);
        let names: Vec<String> = schemas(&catalog).into_iter().map(|s| s.name).collect();
        assert_eq!(names, ["dev", "old"]);
        let tables = objects(&catalog, "dev").unwrap();
        let listed: Vec<(&str, ObjectKind, Option<i64>)> = tables
            .iter()
            .map(|o| (o.name.as_str(), o.kind, o.estimated_rows))
            .collect();
        assert_eq!(
            listed,
            [
                ("dog", ObjectKind::Table, Some(3)),
                ("we'ird", ObjectKind::Table, None)
            ]
        );
        assert!(objects(&catalog, "nope").is_err());
        // `describe_database` gives one database's tables at the top.
        let one = json(r#"{"dog":{"primary_key":"id","attributes":[]}}"#);
        let catalog = super::catalog(one, Some("dev"));
        assert_eq!(objects(&catalog, "dev").unwrap()[0].name, "dog");
        assert_eq!(
            describe_operation(Some("dev")),
            json(r#"{"operation":"describe_database","database":"dev"}"#)
        );
    }

    #[test]
    fn a_table_is_described_with_its_primary_key_first() {
        let catalog = catalog(all(), None);
        let table = described("dev", "dog", &catalog["dev"]["dog"]);
        let columns: Vec<(&str, &str, bool)> = table
            .columns
            .iter()
            .map(|c| (c.name.as_str(), c.native_type.as_str(), c.nullable))
            .collect();
        assert_eq!(
            columns,
            [
                ("id", "any", false),
                ("__createdtime__", "any", true),
                ("name", "any", true),
                ("age", "any", true)
            ]
        );
        assert_eq!(table.primary_key, ["id"]);
        // Harper 4's `hash_attribute`, and a schema's types.
        let old = described("old", "t", &catalog["old"]["t"]);
        assert_eq!(old.primary_key, ["key"]);
        assert_eq!(old.columns[1].native_type, "Int");
        assert!(!old.columns[1].nullable);
    }
}
