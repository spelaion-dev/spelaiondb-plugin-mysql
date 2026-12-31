//! MySQL and MariaDB driver for SpelaionDB (ADR-005, ADR-006).
//!
//! The connection lives in its own task (an actor) and the rest of the program talks to it
//! through channels, so a long query never blocks anything else. Statements use the text
//! protocol: values arrive exactly as the server writes them and [`decode`] turns them into
//! Arrow columns. Cancelling sends `KILL QUERY` over a second connection, which also goes
//! through the SSH tunnel when there is one; a cancel is remembered for what was sent before
//! it ([`cancel`]).

mod cancel;
mod decode;
mod details;
use spelaion_dialect::mysql as dialect;
mod introspect;
mod objects;

use std::sync::Arc;
use std::time::Duration;

use arrow::array::RecordBatch;
use async_trait::async_trait;
use futures_util::StreamExt;
use mysql_async::prelude::Queryable;
use mysql_async::{ClientIdentity, Conn, Opts, OptsBuilder, SslOpts};
use spelaion_driver_api::{
    CancelHandle, Capabilities, Cell, ColumnMeta, ConnectParams, Connection, ContextDialect,
    DatabaseContext, Dependencies, Dialect, Driver, DriverError, EventStream, ExecEvent,
    ExecOptions, InsertTarget, KeepAlive, LikeFilter, NameFilter, Notice, ObjectInfo,
    ObjectProperty, Partitioning, ReferencingKey, Result, ResultSchema, SchemaColumn, SchemaInfo,
    SchemaObject, ServerObject, TableInfo, TextRows, TlsMode, TransactionState,
};
use tokio::sync::{mpsc, oneshot};

pub use dialect::MysqlDialect;

/// MySQL and MariaDB speak the same protocol; the flavor only changes the engine name and a
/// few catalog details.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Flavor {
    Mysql,
    Mariadb,
}

pub struct MysqlDriver {
    pub flavor: Flavor,
}

impl MysqlDriver {
    pub fn mysql() -> Self {
        Self {
            flavor: Flavor::Mysql,
        }
    }

    pub fn mariadb() -> Self {
        Self {
            flavor: Flavor::Mariadb,
        }
    }
}

/// Server error "Query execution was interrupted" (after `KILL QUERY`).
const ER_QUERY_INTERRUPTED: u16 = 1317;

fn opts(params: &ConnectParams, tls: Option<SslOpts>) -> Opts {
    // Through a tunnel: connect to its local end, but TLS verifies the real name.
    let (address, port) = match params.connect_addr {
        Some(addr) => (addr.ip().to_string(), addr.port()),
        None => (params.host.clone(), params.port),
    };
    let tls = tls.map(|tls| match params.connect_addr {
        Some(_) => tls.with_danger_tls_hostname_override(Some(params.host.clone())),
        None => tls,
    });
    OptsBuilder::default()
        .ip_or_hostname(address)
        .tcp_port(port)
        .user(Some(params.user.clone()))
        .pass(params.password.as_ref().map(|p| p.expose().to_string()))
        .db_name((!params.database.is_empty()).then(|| params.database.clone()))
        // Always TCP: a local socket would bypass the host the user configured.
        .prefer_socket(false)
        // Affected rows count the rows matched, as other engines do: an UPDATE that leaves a
        // value as it was still reports its row (ADR-014 checks one row per statement).
        .client_found_rows(true)
        // TCP keepalive after a minute idle, so a NAT in front of the server does not drop a
        // direct connection (ADR-028).
        .tcp_keepalive(Some(Duration::from_secs(60)))
        // `mysql_clear_password` (SpelaionDB's SDB-396), only when the core sends the option:
        // the core sends it only for a connection whose TLS checks the server's certificate or
        // that goes through an SSH tunnel, and refuses to open any other.
        .enable_cleartext_plugin(cleartext_allowed(params))
        .ssl_opts(tls)
        .into()
}

/// The core's option for MySQL's cleartext password plugin (`cleartext_password = on`).
fn cleartext_allowed(params: &ConnectParams) -> bool {
    params.options.get("cleartext_password").map(String::as_str) == Some("on")
}

/// libpq-style modes mapped to MySQL TLS options. `Prefer` is handled by the caller (it
/// retries without TLS only if the server does not support it).
fn tls_opts(params: &ConnectParams) -> Option<SslOpts> {
    let roots = |opts: SslOpts| match params.ca_certificate.as_deref() {
        Some(ca) => opts
            .with_root_certs(vec![ca.to_path_buf().into()])
            .with_disable_built_in_roots(true),
        None => opts,
    };
    // The certificate a client presents to log in without a password (ADR-022).
    let identity = match (&params.client_certificate, &params.client_key) {
        (Some(cert), Some(key)) => {
            Some(ClientIdentity::new(cert.clone().into(), key.clone().into()))
        }
        _ => None,
    };
    let base = SslOpts::default().with_client_identity(identity);
    match params.tls {
        TlsMode::Disable => None,
        TlsMode::Prefer | TlsMode::Require => Some(
            base.with_danger_accept_invalid_certs(true)
                .with_danger_skip_domain_validation(true),
        ),
        TlsMode::VerifyCa => Some(roots(base).with_danger_skip_domain_validation(true)),
        TlsMode::VerifyFull => Some(roots(base)),
    }
}

async fn open(opts: Opts, timeout: Duration) -> std::result::Result<Conn, mysql_async::Error> {
    match tokio::time::timeout(timeout, Conn::new(opts)).await {
        Ok(result) => result,
        Err(_) => Err(mysql_async::Error::Io(mysql_async::IoError::Io(
            std::io::Error::new(
                std::io::ErrorKind::TimedOut,
                format!("no response in {} s", timeout.as_secs()),
            ),
        ))),
    }
}

#[async_trait]
impl Driver for MysqlDriver {
    fn engine(&self) -> &'static str {
        match self.flavor {
            Flavor::Mysql => "mysql",
            Flavor::Mariadb => "mariadb",
        }
    }

    async fn connect(&self, params: &ConnectParams) -> Result<Box<dyn Connection>> {
        // mysql_async builds its TLS with the process's rustls provider: ring, like the other
        // drivers (with more than one compiled in, rustls would not choose).
        let _ = rustls::crypto::ring::default_provider().install_default();
        let mut opts = opts(params, tls_opts(params));
        let timeout = params.connect_timeout();
        let conn = match open(opts.clone(), timeout).await {
            // `prefer`: without TLS only if the server does not offer it.
            Err(mysql_async::Error::Driver(
                mysql_async::DriverError::NoClientSslFlagFromServer,
            )) if params.tls == TlsMode::Prefer => {
                opts = self::opts(params, None);
                open(opts.clone(), timeout).await
            }
            other => other,
        }
        .map_err(map_error)?;
        let mut conn = conn;
        let (server, answered_id) = Server::read(&mut conn).await;
        // GreptimeDB's handshake gives another number than its `connection_id()`, which its
        // process ids end with. Every other server keeps the handshake's id, exactly as before (a
        // proxy may answer `connection_id()` with a server's id that its own `KILL` does not
        // know).
        let target = match server {
            Server::Greptime(id) => cancel::CancelTarget::Greptime(id),
            Server::Mysql | Server::Tidb | Server::StarRocks => {
                cancel::CancelTarget::Mysql(conn.id())
            }
        };
        // GreptimeDB's process ids name their server, and TiDB's servers share their numbers and
        // pass a `KILL` on to the one it is for. A proxy that numbers its connections itself
        // answers with the number of the server it asked, not with the handshake's: it knows whom
        // its own numbers are for, and may ask another server each time.
        let proxied = answered_id.is_some_and(|id| id as u32 != conn.id());
        let identity = match server {
            Server::Greptime(_) | Server::Tidb => None,
            Server::Mysql | Server::StarRocks if proxied => None,
            Server::Mysql | Server::StarRocks => cancel::Identity::read(&mut conn).await,
        };
        // An import's prepared INSERT and a data search's bound value. GreptimeDB's prepared
        // inserts do not convert the text every value is bound as ("Expected type: Float64,
        // actual: MYSQL_TYPE_VAR_STRING"); its reads bind it, prepared themselves
        // (`BoundReads::Prepared`). StarRocks 3.4 prepares neither ("This command is not supported
        // in the prepared statement protocol yet", 1295). What a server cannot do is refused, not
        // half done or sent.
        let (prepares_writes, bound_reads) = match server {
            Server::Mysql | Server::Tidb => (true, Some(BoundReads::UserVariables)),
            Server::Greptime(_) => (false, Some(BoundReads::Prepared)),
            Server::StarRocks => (false, None),
        };
        let expires = matches!(server, Server::Mysql) && !proxied;
        let canceller = cancel::Canceller::new(opts, timeout, target, identity, expires);
        let (requests, receiver) = mpsc::channel(8);
        tokio::spawn(actor(
            conn,
            receiver,
            Some(params.database.clone()),
            canceller.clone(),
            bound_reads,
        ));
        Ok(Box::new(MysqlConnection {
            requests,
            sending: tokio::sync::Mutex::new(()),
            cancel: Arc::new(cancel::MysqlCancel(canceller)),
            flavor: self.flavor,
            server,
            capabilities: Capabilities {
                // GreptimeDB's and StarRocks's transactions open nothing; the app recognises them
                // from the server itself and refuses manual commit and changes of several
                // statements there, saying which server it is (SpelaionDB's SDB-310).
                transactions: true,
                cancel: true,
                explain: true,
                editable_results: false,
                schemas: true,
                insert_rows: prepares_writes,
                bound_params: bound_reads.is_some(),
                // Bound as they are, like text: a binary column keeps them (SDB-464).
                insert_bytes: prepares_writes,
            },
        }))
    }
}

type Rows = Vec<Vec<Option<String>>>;

enum Request {
    DatabaseContext {
        reply: oneshot::Sender<Result<Option<String>>>,
    },
    CurrentDatabase {
        reply: oneshot::Sender<Result<Option<String>>>,
    },
    Execute {
        /// Its number for cancelling (`cancel::Canceller::submit`).
        id: u64,
        sql: String,
        /// The values of `@spelaion_p1`, `@spelaion_p2`… in the statement (ADR-043), bound as
        /// [`BoundReads`] says.
        params: Vec<String>,
        batch_size: usize,
        events: mpsc::Sender<Result<ExecEvent>>,
    },
    /// Small catalog queries: every value as text (parameters go through a prepared statement).
    Rows {
        sql: String,
        params: Vec<String>,
        reply: oneshot::Sender<Result<Rows>>,
    },
    /// COM_PING unless a transaction is open (ADR-028).
    KeepAlive {
        reply: oneshot::Sender<Result<KeepAlive>>,
    },
    /// The transaction flag of the last OK packet: nothing is sent (ADR-031).
    TransactionState {
        reply: oneshot::Sender<Result<TransactionState>>,
    },
    /// A multi-row INSERT of an import (ADR-038): `?` placeholders, values bound.
    Insert {
        sql: String,
        /// Each value's bytes: a text's UTF-8, or the bytes of a binary column (SDB-464).
        values: Vec<Option<Vec<u8>>>,
        reply: oneshot::Sender<Result<u64>>,
    },
}

/// How a read with bound values (`execute_bound`) reaches the server.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum BoundReads {
    /// The values go to user variables with a prepared `SET`; the statement is sent as it is.
    UserVariables,
    /// The statement itself is prepared, with a `?` where each placeholder is (GreptimeDB, which
    /// has no user variables; SpelaionDB's ADR-091).
    Prepared,
}

/// Owns the connection until every handle is dropped.
async fn actor(
    mut conn: Conn,
    mut requests: mpsc::Receiver<Request>,
    database: Option<String>,
    canceller: Arc<cancel::Canceller>,
    bound_reads: Option<BoundReads>,
) {
    let mut context = DatabaseContext::new(ContextDialect::Mysql, database);
    // An error is an ERR packet, which carries no status: the last OK packet may be older than
    // a deadlock that rolled the transaction back.
    let mut status_stale = false;
    while let Some(request) = requests.recv().await {
        // Nothing reaches the server while a cancel's `KILL QUERY` is on its way (SDB-222).
        let id = match &request {
            Request::Execute { id, .. } => Some(*id),
            _ => None,
        };
        if let cancel::Begin::Skip = canceller.begin(id).await {
            // Cancelled before it started: it never runs.
            if let Request::Execute { events, .. } = request {
                let _ = events.send(Err(DriverError::Cancelled)).await;
            }
            continue;
        }
        match request {
            Request::Execute {
                id,
                sql,
                params,
                batch_size,
                events,
            } => {
                let killed = || canceller.killed(id);
                let no_backslash_escapes = no_backslash_escapes(&conn);
                let outcome = if params.is_empty() {
                    execute(&mut conn, &sql, batch_size, &events, &killed).await
                } else {
                    match bound_reads {
                        Some(BoundReads::UserVariables) => {
                            execute_bound(&mut conn, &sql, params, batch_size, &events, &killed)
                                .await
                        }
                        Some(BoundReads::Prepared) => {
                            execute_prepared(&mut conn, &sql, &params, batch_size, &events, &killed)
                                .await
                        }
                        None => {
                            let refused = DriverError::Other(
                                "this server cannot bind a read's values".into(),
                            );
                            let _ = events.send(Err(refused)).await;
                            ExecutionOutcome::Failed
                        }
                    }
                };
                canceller.end(id);
                let complete = matches!(outcome, ExecutionOutcome::Complete);
                observe_database_context(&mut context, &sql, complete, no_backslash_escapes);
                if matches!(outcome, ExecutionOutcome::Uncertain) {
                    context.refresh(None);
                }
                status_stale = !complete;
            }
            Request::Rows { sql, params, reply } => {
                let no_backslash_escapes = no_backslash_escapes(&conn);
                let result = rows(&mut conn, &sql, params).await;
                observe_database_context(&mut context, &sql, result.is_ok(), no_backslash_escapes);
                if result.is_err() && !matches!(&result, Err(DriverError::Database { .. })) {
                    context.refresh(None);
                }
                status_stale = result.is_err();
                let _ = reply.send(result);
            }
            Request::DatabaseContext { reply } => {
                let _ = reply.send(Ok(context.snapshot()));
            }
            Request::CurrentDatabase { reply } => {
                let result = rows(&mut conn, "SELECT DATABASE()", vec![])
                    .await
                    .map(|rows| {
                        rows.into_iter()
                            .next()
                            .and_then(|row| row.into_iter().next().flatten())
                    });
                context.refresh(result.as_ref().ok().cloned().flatten());
                status_stale = result.is_err();
                let _ = reply.send(result);
            }
            Request::KeepAlive { reply } => {
                let _ = reply.send(keep_alive(&mut conn).await);
            }
            Request::Insert { sql, values, reply } => {
                let params: Vec<mysql_async::Value> = values
                    .into_iter()
                    .map(|v| v.map_or(mysql_async::Value::NULL, mysql_async::Value::Bytes))
                    .collect();
                let result = conn
                    .exec_drop(sql.as_str(), mysql_async::Params::Positional(params))
                    .await
                    .map(|()| conn.affected_rows())
                    .map_err(map_error);
                status_stale = result.is_err();
                let _ = reply.send(result);
            }
            Request::TransactionState { reply } => {
                // `DO 0` touches no table, so it opens nothing, and its OK packet is fresh.
                let refreshed = if status_stale {
                    conn.query_drop("DO 0").await.map_err(map_error)
                } else {
                    Ok(())
                };
                status_stale = refreshed.is_err();
                let _ = reply.send(refreshed.map(|()| {
                    if in_transaction(&conn) {
                        TransactionState::Open
                    } else {
                        TransactionState::Idle
                    }
                }));
            }
        }
    }
    canceller.close();
    let _ = conn.disconnect().await;
}

/// Read the mode before the statement runs. The next OK packet may reflect a mode the
/// statement itself set, and an ERR packet provides no reliable mode for a later statement.
fn no_backslash_escapes(conn: &Conn) -> Option<bool> {
    conn.last_ok_packet().map(|ok| {
        ok.status_flags()
            .contains(mysql_async::consts::StatusFlags::SERVER_STATUS_NO_BACKSLASH_ESCAPES)
    })
}

fn observe_database_context(
    context: &mut DatabaseContext,
    sql: &str,
    succeeded: bool,
    no_backslash_escapes: Option<bool>,
) {
    if let Some(no_backslash_escapes) = no_backslash_escapes {
        context.observe_mysql(sql, succeeded, no_backslash_escapes);
    } else {
        context.observe(sql, succeeded);
    }
}

/// The server reports an open transaction in the status of every OK packet: with one open,
/// nothing is sent at all.
async fn keep_alive(conn: &mut Conn) -> Result<KeepAlive> {
    if in_transaction(conn) {
        return Ok(KeepAlive::InTransaction);
    }
    conn.ping().await.map_err(map_error)?;
    Ok(KeepAlive::Alive)
}

/// The server's transaction flag in the status of the last OK packet (every statement ends
/// with one). MySQL has no failed state: after an error the transaction stays open, or the
/// server rolled it back (a deadlock) and says so in the flag.
fn in_transaction(conn: &Conn) -> bool {
    conn.last_ok_packet().is_some_and(|ok| {
        ok.status_flags()
            .contains(mysql_async::consts::StatusFlags::SERVER_STATUS_IN_TRANS)
    })
}

async fn rows(conn: &mut Conn, sql: &str, params: Vec<String>) -> Result<Rows> {
    let text = |value: mysql_async::Value| match value {
        mysql_async::Value::NULL => None,
        mysql_async::Value::Bytes(bytes) => Some(String::from_utf8_lossy(&bytes).into_owned()),
        other => Some(other.as_sql(true).trim_matches('\'').to_string()),
    };
    let result: Vec<mysql_async::Row> = if params.is_empty() {
        conn.query(sql).await
    } else {
        conn.exec(sql, params).await
    }
    .map_err(|e| map_error_in(e, sql))?;
    Ok(result
        .into_iter()
        .map(|row| row.unwrap().into_iter().map(text).collect())
        .collect())
}

/// An interrupted response may have changed context before the client lost its result.
enum ExecutionOutcome {
    Complete,
    Failed,
    Uncertain,
}

/// Runs one statement and streams its first result set. If the receiver goes away (tab
/// closed), reading stops; the connection discards the rest before the next statement.
async fn execute(
    conn: &mut Conn,
    sql: &str,
    batch_size: usize,
    events: &mpsc::Sender<Result<ExecEvent>>,
    killed: &(dyn Fn() -> bool + Sync),
) -> ExecutionOutcome {
    let streamed = match conn.query_iter(sql).await {
        Ok(result) => stream(result, sql, batch_size, events).await,
        Err(e) => return refused(e, sql, events).await,
    };
    match streamed {
        Ok(read) => complete(conn, sql, read, events, killed).await,
        Err(outcome) => outcome,
    }
}

/// Runs `sql` prepared, its `@spelaion_p1`, `@spelaion_p2`… sent as the parameters `params`
/// (each as often as the statement names it), and streams its result as [`execute`] does. The
/// binary protocol answers here, whose text values are the text protocol's: SpelaionDB's reads
/// ask every column as text (its ADR-091, point 4).
async fn execute_prepared(
    conn: &mut Conn,
    sql: &str,
    params: &[String],
    batch_size: usize,
    events: &mpsc::Sender<Result<ExecEvent>>,
    killed: &(dyn Fn() -> bool + Sync),
) -> ExecutionOutcome {
    let (prepared, order) = match positional(sql, params.len()) {
        Ok(found) => found,
        Err(e) => {
            let _ = events.send(Err(e)).await;
            return ExecutionOutcome::Failed;
        }
    };
    let values: Vec<mysql_async::Value> = order
        .into_iter()
        .map(|i| mysql_async::Value::Bytes(params[i].clone().into_bytes()))
        .collect();
    let bound = mysql_async::Params::Positional(values);
    let streamed = match conn.exec_iter(prepared.as_str(), bound).await {
        Ok(result) => stream(result, sql, batch_size, events).await,
        Err(e) => return refused(e, sql, events).await,
    };
    match streamed {
        Ok(read) => complete(conn, sql, read, events, killed).await,
        Err(outcome) => outcome,
    }
}

/// `sql` with a `?` in place of each `@spelaion_pN`, and which of the `count` values (from 0)
/// each `?` is, in order. Only the dialect's scanner says where code is (SpelaionDB's ADR-065):
/// a string, a quoted name or a comment that holds the same text is left as it is, and so is a
/// longer variable's name. A placeholder without a value, or a `?` already in the code (the
/// server would count it as one more), is refused.
fn positional(sql: &str, count: usize) -> Result<(String, Vec<usize>)> {
    const PREFIX: &str = "@spelaion_p";
    let in_name = |c: char| c.is_alphanumeric() || matches!(c, '_' | '$' | '@');
    let mut prepared = String::with_capacity(sql.len());
    let mut order = Vec::new();
    let mut copied = 0;
    for range in MysqlDialect.code_ranges(sql) {
        if sql[range.clone()].contains('?') {
            return Err(DriverError::Other(
                "a statement with bound values cannot hold a ? of its own".into(),
            ));
        }
        let mut from = range.start;
        while let Some(found) = sql[from..range.end].find(PREFIX) {
            let at = from + found;
            let digits_at = at + PREFIX.len();
            let digits = sql[digits_at..range.end]
                .bytes()
                .take_while(u8::is_ascii_digit)
                .count();
            let end = digits_at + digits;
            from = end;
            let inside_a_name = sql[..at].chars().next_back().is_some_and(in_name)
                || sql[end..].chars().next().is_some_and(in_name);
            if digits == 0 || inside_a_name {
                continue;
            }
            let index = sql[digits_at..end]
                .parse::<usize>()
                .ok()
                .filter(|n| (1..=count).contains(n))
                .ok_or_else(|| {
                    DriverError::Other(format!("no value was given for {}", &sql[at..end]))
                })?;
            prepared.push_str(&sql[copied..at]);
            prepared.push('?');
            copied = end;
            order.push(index - 1);
        }
    }
    prepared.push_str(&sql[copied..]);
    Ok((prepared, order))
}

/// Says why the server did not start a statement.
async fn refused(
    e: mysql_async::Error,
    sql: &str,
    events: &mpsc::Sender<Result<ExecEvent>>,
) -> ExecutionOutcome {
    let definite =
        matches!(&e,mysql_async::Error::Server(server) if server.code!=ER_QUERY_INTERRUPTED);
    let _ = events.send(Err(map_error_in(e, sql))).await;
    if definite {
        ExecutionOutcome::Failed
    } else {
        ExecutionOutcome::Uncertain
    }
}

/// How a statement that was read to its end answered.
struct Answered {
    /// It gave a result, even with no rows.
    columns: bool,
    /// When it counts them.
    rows_affected: Option<u64>,
}

/// Streams a statement's first result set to its end; `Err` when it stopped before that (the reason is already sent).
async fn stream<P: mysql_async::prelude::Protocol>(
    mut result: mysql_async::QueryResult<'_, '_, P>,
    sql: &str,
    batch_size: usize,
    events: &mpsc::Sender<Result<ExecEvent>>,
) -> std::result::Result<Answered, ExecutionOutcome> {
    let send = |event| async move { events.send(event).await.is_ok() };
    let columns = result.columns().unwrap_or_else(|| Arc::from(Vec::new()));
    if !columns.is_empty() {
        // Every column's type comes from its metadata: no value decides it, so a value far down
        // the result can never fail it (temporal columns are text, see `decode::logical_type`).
        let metas: Vec<ColumnMeta> = columns
            .iter()
            .map(|column| decode::column_meta(column, decode::logical_type(column)))
            .collect();
        let schema = Arc::new(ResultSchema::new(metas));
        if !send(Ok(ExecEvent::Columns(schema.clone()))).await {
            return Err(ExecutionOutcome::Uncertain);
        }
        let new_builders = || {
            schema
                .columns
                .iter()
                .map(|c| decode::ColumnBuilder::new(c.logical, batch_size))
                .collect::<Vec<_>>()
        };
        let mut builders = new_builders();
        let mut row_number: u64 = 0;
        let mut pending = 0usize;
        loop {
            let row = match result.next().await {
                Ok(Some(row)) => raw_values(row),
                Ok(None) => break,
                Err(e) => {
                    send(Err(map_error_in(e, sql))).await;
                    return Err(ExecutionOutcome::Uncertain);
                }
            };
            row_number += 1;
            for (i, builder) in builders.iter_mut().enumerate() {
                if let Err(mismatch) = builder.append(row[i].as_deref()) {
                    send(Err(decode::mismatch_error(
                        &schema.columns[i],
                        row_number,
                        mismatch,
                    )))
                    .await;
                    return Err(ExecutionOutcome::Uncertain);
                }
            }
            pending += 1;
            if pending == batch_size {
                let batch = finish(&schema, &mut builders);
                if !send(batch.map(ExecEvent::Batch)).await {
                    return Err(ExecutionOutcome::Uncertain);
                }
                pending = 0;
            }
        }
        if pending > 0 && !send(finish(&schema, &mut builders).map(ExecEvent::Batch)).await {
            return Err(ExecutionOutcome::Uncertain);
        }
    }
    let affected = result.affected_rows();
    // Only the first result set is shown; the rest (from procedures) is discarded.
    if let Err(e) = result.drop_result().await {
        send(Err(map_error_in(e, sql))).await;
        return Err(ExecutionOutcome::Uncertain);
    }
    Ok(Answered {
        columns: !columns.is_empty(),
        rows_affected: (columns.is_empty() && reports_row_count(sql)).then_some(affected),
    })
}

/// Ends a statement whose result was read whole: its warnings, then `Done`.
async fn complete(
    conn: &mut Conn,
    sql: &str,
    answered: Answered,
    events: &mpsc::Sender<Result<ExecEvent>>,
    killed: &(dyn Fn() -> bool + Sync),
) -> ExecutionOutcome {
    let send = |event| async move { events.send(event).await.is_ok() };
    // The server counts the statement's warnings and notes in its last OK packet: only when
    // there are some does it cost a round trip to read them (ADR-035).
    if conn.get_warnings() > 0 && dialect::first_word(sql) != "show" {
        for notice in warnings(conn).await {
            if !send(Ok(ExecEvent::Notice(notice))).await {
                return ExecutionOutcome::Complete;
            }
        }
    }
    // What gives a result may be killed and end without an error (`SLEEP()` returns 1, `OPTIMIZE`
    // tells it in a row): it was cancelled, and says so (SDB-222). A statement that gives none,
    // however it starts (`WITH … DELETE`, `SELECT … INTO`), or that writes and gives one
    // (`INSERT … RETURNING`), did what it says: "cancelled" would have the person run it again
    // (SDB-856).
    if killed() && answered.columns && !reports_row_count(sql) && !analyzes_a_write(sql) {
        send(Err(DriverError::Cancelled)).await;
        return ExecutionOutcome::Complete;
    }
    let rows_affected = answered.rows_affected;
    send(Ok(ExecEvent::Done { rows_affected })).await;
    ExecutionOutcome::Complete
}

/// Binds `params` to the user variables `@spelaion_p1`, `@spelaion_p2`… with a prepared `SET`
/// (the values travel as parameters, never as SQL), runs `sql` with the text protocol so its
/// values decode as every other result's, and clears the variables again.
async fn execute_bound(
    conn: &mut Conn,
    sql: &str,
    params: Vec<String>,
    batch_size: usize,
    events: &mpsc::Sender<Result<ExecEvent>>,
    killed: &(dyn Fn() -> bool + Sync),
) -> ExecutionOutcome {
    let names: Vec<String> = (1..=params.len())
        .map(|n| spelaion_driver_api::bound_placeholder("mysql", n))
        .collect();
    let set = names
        .iter()
        .map(|name| format!("{name} = ?"))
        .collect::<Vec<_>>()
        .join(", ");
    let values: Vec<mysql_async::Value> = params
        .into_iter()
        .map(|v| mysql_async::Value::Bytes(v.into_bytes()))
        .collect();
    if let Err(e) = conn
        .exec_drop(
            format!("SET {set}"),
            mysql_async::Params::Positional(values),
        )
        .await
    {
        let _ = events.send(Err(map_error(e))).await;
        return ExecutionOutcome::Failed;
    }
    let outcome = execute(conn, sql, batch_size, events, killed).await;
    let clear = names
        .iter()
        .map(|name| format!("{name} = NULL"))
        .collect::<Vec<_>>()
        .join(", ");
    if conn.query_drop(format!("SET {clear}")).await.is_err() {
        return ExecutionOutcome::Uncertain;
    }
    outcome
}

/// Most warnings read after one statement.
const MAX_WARNINGS: usize = 100;

/// The last statement's warnings and notes (`SHOW WARNINGS`), as notices: "Warning: Data
/// truncated for column 'v' at row 1 (1265)". A failure to read them is not the statement's.
async fn warnings(conn: &mut Conn) -> Vec<Notice> {
    let rows: Vec<(String, u32, String)> = match conn
        .query(format!("SHOW WARNINGS LIMIT {MAX_WARNINGS}"))
        .await
    {
        Ok(rows) => rows,
        Err(_) => return Vec::new(),
    };
    rows.into_iter()
        .map(|(level, code, message)| Notice {
            severity: level.to_uppercase(),
            message: format!("{message} ({code})"),
        })
        .collect()
}

fn raw_values(row: mysql_async::Row) -> Vec<Option<Vec<u8>>> {
    row.unwrap()
        .into_iter()
        .map(|value| match value {
            mysql_async::Value::NULL => None,
            mysql_async::Value::Bytes(bytes) => Some(bytes),
            // The text protocol only sends bytes; any other variant is written as SQL text.
            other => Some(other.as_sql(true).into_bytes()),
        })
        .collect()
}

fn finish(schema: &ResultSchema, builders: &mut [decode::ColumnBuilder]) -> Result<RecordBatch> {
    let columns = builders
        .iter_mut()
        .map(decode::ColumnBuilder::finish)
        .collect();
    RecordBatch::try_new(schema.arrow.clone(), columns)
        .map_err(|e| DriverError::Other(e.to_string()))
}

/// MySQL reports 0 affected rows for DDL too; only these statements have a real count.
fn reports_row_count(sql: &str) -> bool {
    const COUNTED: &[&str] = &["insert", "update", "delete", "replace", "load", "call"];
    let first = dialect::first_word(sql);
    COUNTED.iter().any(|k| first.eq_ignore_ascii_case(k))
}

/// MariaDB's `ANALYZE UPDATE …` and MySQL's `EXPLAIN ANALYZE UPDATE …` do the write, and give its
/// plan as rows. Read from the words of the code: a comment before them may say anything.
fn analyzes_a_write(sql: &str) -> bool {
    let one_of = |word: &str, list: &[&str]| list.iter().any(|w| word.eq_ignore_ascii_case(w));
    let writes = |word: &str| one_of(word, &["insert", "update", "delete", "replace"]);
    let code = MysqlDialect.code_ranges(sql).into_iter();
    let mut words = code
        .flat_map(|range| sql[range].split(|c: char| !c.is_alphanumeric() && c != '_'))
        .filter(|word| !word.is_empty())
        .peekable();
    let _ = words.next_if(|word| one_of(word, &["explain", "describe", "desc"]));
    if words
        .next_if(|word| word.eq_ignore_ascii_case("analyze"))
        .is_none()
    {
        return false;
    }
    if words
        .next_if(|word| word.eq_ignore_ascii_case("format"))
        .is_some()
    {
        // In quotes it is not among the words.
        let _ = words.next_if(|word| one_of(word, &["json", "tree", "traditional"]));
    }
    match words.next() {
        // The write is somewhere further on. To say "done" of a read is the lesser fault.
        Some(word) if word.eq_ignore_ascii_case("with") => words.any(writes),
        Some(word) => writes(word),
        None => false,
    }
}

/// A prepared statement takes at most 65,535 placeholders.
const MAX_PLACEHOLDERS: usize = 65_535;
/// Rows per INSERT of an import.
const MAX_INSERT_ROWS: usize = 1_000;
/// About this much data per INSERT, well under the default `max_allowed_packet` (64 MiB).
const MAX_INSERT_BYTES: usize = 4 * 1024 * 1024;

/// An error before any result (syntax, permissions…) is returned directly.
async fn first_event(
    mut stream: futures_util::stream::BoxStream<'static, Result<ExecEvent>>,
) -> Result<EventStream> {
    match stream.next().await {
        Some(Err(e)) => Err(e),
        Some(Ok(first)) => Ok(Box::pin(
            futures_util::stream::once(async { Ok(first) }).chain(stream),
        )),
        None => Err(closed()),
    }
}

struct MysqlConnection {
    requests: mpsc::Sender<Request>,
    /// Statements are numbered and sent under it, so they reach the actor in number order.
    sending: tokio::sync::Mutex<()>,
    cancel: Arc<cancel::MysqlCancel>,
    flavor: Flavor,
    server: Server,
    capabilities: Capabilities,
}

/// Which server of MySQL's protocol the connection reached, read once when it opens: only the
/// ones this driver treats differently.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Server {
    /// MySQL, MariaDB and every server not named below, exactly as before.
    Mysql,
    /// GreptimeDB, with its `connection_id()`: it cancels, and keys its rows, its own way.
    Greptime(u32),
    /// TiDB: it cancels its own way.
    Tidb,
    /// StarRocks: it says it is MySQL, prepares no writes and lists its keys only in
    /// `information_schema.columns`.
    StarRocks,
}

impl Server {
    /// GreptimeDB names itself in its `version()`. StarRocks answers as MySQL 8.0.33 with only
    /// its release and commit as its comment (`3.4.5-1207fa7`): a comment of that shape is
    /// checked against `current_version()`, StarRocks's own function, so MySQL is never asked
    /// it. A server that does not answer is taken for MySQL. The comment is asked apart:
    /// GreptimeDB refuses `@@version_comment` ("has no type information"). Also the number that
    /// the server gives the connection, if it says.
    async fn read(conn: &mut Conn) -> (Server, Option<u64>) {
        let (version, id) = conn
            .query_first::<(Option<String>, Option<u64>), _>("select version(), connection_id()")
            .await
            .ok()
            .flatten()
            .unwrap_or_default();
        let version = version.unwrap_or_default();
        let greptime = id.and_then(|id| u32::try_from(id).ok());
        let server = match greptime {
            Some(id) if is_greptime(&version) => Server::Greptime(id),
            _ if version.to_ascii_lowercase().contains("-tidb-") => Server::Tidb,
            _ => Server::by_comment(conn).await,
        };
        (server, id)
    }

    /// StarRocks, or MySQL and all that is taken for it.
    async fn by_comment(conn: &mut Conn) -> Server {
        let comment = match conn
            .query_first::<Option<String>, _>("select @@version_comment")
            .await
        {
            Ok(Some(Some(comment))) if starrocks_comment(&comment) => comment,
            Ok(_) | Err(_) => return Server::Mysql,
        };
        match conn
            .query_first::<Option<String>, _>("select current_version()")
            .await
        {
            Ok(Some(Some(current))) if current.trim() == comment.trim() => Server::StarRocks,
            Ok(_) | Err(_) => Server::Mysql,
        }
    }
}

/// GreptimeDB's `version()` ends with its own name and release (`8.4.2-GreptimeDB-1.3.1`).
fn is_greptime(version: &str) -> bool {
    version.to_ascii_lowercase().contains("greptimedb")
}

/// StarRocks's `@@version_comment`: a release of three numbers, `-` and a hex commit
/// (`3.4.5-1207fa7`). MySQL's and its forks' comments name their distributor.
fn starrocks_comment(comment: &str) -> bool {
    let Some((release, commit)) = comment.trim().split_once('-') else {
        return false;
    };
    let parts: Vec<&str> = release.split('.').collect();
    parts.len() == 3
        && parts
            .iter()
            .all(|p| !p.is_empty() && p.bytes().all(|b| b.is_ascii_digit()))
        && !commit.is_empty()
        && commit.bytes().all(|b| b.is_ascii_hexdigit())
}

fn closed() -> DriverError {
    DriverError::Connection("the connection is closed".into())
}

impl MysqlConnection {
    /// Numbers a statement for cancelling and sends it to the actor (SDB-222).
    async fn send_statement(
        &self,
        sql: &str,
        params: Vec<String>,
        opts: &ExecOptions,
    ) -> Result<EventStream> {
        let (events, receiver) = mpsc::channel(4);
        {
            let _order = self.sending.lock().await;
            let id = self.cancel.0.submit();
            let request = Request::Execute {
                id,
                sql: sql.to_string(),
                params,
                batch_size: opts.batch_size.max(1),
                events,
            };
            if self.requests.send(request).await.is_err() {
                self.cancel.0.not_sent(id);
                return Err(closed());
            }
        }
        first_event(tokio_stream_from(receiver)).await
    }

    pub(crate) async fn rows(&self, sql: &str, params: Vec<String>) -> Result<Rows> {
        let (reply, response) = oneshot::channel();
        self.requests
            .send(Request::Rows {
                sql: sql.to_string(),
                params,
                reply,
            })
            .await
            .map_err(|_| closed())?;
        response.await.map_err(|_| closed())?
    }
}

#[async_trait]
impl Connection for MysqlConnection {
    fn capabilities(&self) -> &Capabilities {
        &self.capabilities
    }

    async fn execute(&self, sql: &str, opts: &ExecOptions) -> Result<EventStream> {
        self.send_statement(sql, Vec::new(), opts).await
    }

    async fn execute_bound(
        &self,
        sql: &str,
        params: Vec<String>,
        opts: &ExecOptions,
    ) -> Result<EventStream> {
        self.send_statement(sql, params, opts).await
    }

    fn cancel_handle(&self) -> Arc<dyn CancelHandle> {
        self.cancel.clone()
    }

    async fn keep_alive(&self) -> Result<KeepAlive> {
        let (reply, response) = oneshot::channel();
        self.requests
            .send(Request::KeepAlive { reply })
            .await
            .map_err(|_| DriverError::Connection("the connection is closed".into()))?;
        response
            .await
            .map_err(|_| DriverError::Connection("the connection is closed".into()))?
    }

    async fn transaction_state(&self) -> Result<TransactionState> {
        let (reply, response) = oneshot::channel();
        self.requests
            .send(Request::TransactionState { reply })
            .await
            .map_err(|_| DriverError::Connection("the connection is closed".into()))?;
        response
            .await
            .map_err(|_| DriverError::Connection("the connection is closed".into()))?
    }

    fn is_closed(&self) -> bool {
        self.requests.is_closed()
    }

    async fn server_version(&self) -> Result<String> {
        let rows = self.rows("select version()", vec![]).await?;
        Ok(rows
            .into_iter()
            .next()
            .and_then(|row| row.into_iter().next().flatten())
            .unwrap_or_default())
    }

    async fn current_database(&self) -> Result<Option<String>> {
        let (reply, response) = oneshot::channel();
        self.requests
            .send(Request::CurrentDatabase { reply })
            .await
            .map_err(|_| closed())?;
        response.await.map_err(|_| closed())?
    }

    async fn database_context(&self) -> Result<Option<String>> {
        let (reply, response) = oneshot::channel();
        self.requests
            .send(Request::DatabaseContext { reply })
            .await
            .map_err(|_| closed())?;
        response.await.map_err(|_| closed())?
    }

    /// MySQL calls its databases schemas: the same list as the explorer.
    /// Prepared multi-row INSERTs with `?` placeholders. `LOAD DATA LOCAL INFILE` is not used:
    /// it needs `local_infile` on the server and the client, off by default (ADR-038).
    async fn insert_rows(&self, target: &InsertTarget, rows: TextRows) -> Result<u64> {
        target.check_rows(&rows)?;
        let mut inserted = 0;
        for chunk in
            target.statement_chunks(&rows, MAX_PLACEHOLDERS, MAX_INSERT_ROWS, MAX_INSERT_BYTES)
        {
            let sql = target.insert_sql(&dialect::MysqlDialect, chunk.len(), |_| "?".into());
            let (reply, response) = oneshot::channel();
            self.requests
                .send(Request::Insert {
                    sql,
                    values: (0..chunk.len())
                        .flat_map(|row| chunk.cells(row))
                        .map(|value| {
                            value.map(|cell| match cell {
                                Cell::Text(text) => text.as_bytes().to_vec(),
                                Cell::Bytes(bytes) => bytes.to_vec(),
                            })
                        })
                        .collect(),
                    reply,
                })
                .await
                .map_err(|_| closed())?;
            inserted += response.await.map_err(|_| closed())??;
        }
        Ok(inserted)
    }

    async fn list_databases(&self) -> Result<Vec<String>> {
        Ok(introspect::list_schemas(self, &LikeFilter::default())
            .await?
            .into_iter()
            .map(|s| s.name)
            .collect())
    }

    async fn select_database(&self, database: &str) -> Result<()> {
        let sql = format!("USE {}", MysqlDialect.quote_identifier(database));
        self.rows(&sql, vec![]).await?;
        Ok(())
    }

    async fn list_schemas(&self) -> Result<Vec<SchemaInfo>> {
        introspect::list_schemas(self, &LikeFilter::default()).await
    }

    async fn list_objects(&self, schema: &str) -> Result<Vec<ObjectInfo>> {
        introspect::list_objects(self, schema, &LikeFilter::default()).await
    }

    // Narrowed in the catalog query, then matched exactly (ADR-025).
    async fn list_schemas_matching(&self, filter: &NameFilter) -> Result<Vec<SchemaInfo>> {
        let mut schemas = introspect::list_schemas(self, &filter.server_side()).await?;
        schemas.retain(|s| filter.matches(&s.name));
        Ok(schemas)
    }

    async fn list_objects_matching(
        &self,
        schema: &str,
        filter: &NameFilter,
    ) -> Result<Vec<ObjectInfo>> {
        let mut objects = introspect::list_objects(self, schema, &filter.server_side()).await?;
        objects.retain(|o| filter.matches(&o.name));
        Ok(objects)
    }

    async fn list_schema_objects_matching(
        &self,
        schema: &str,
        filter: &NameFilter,
    ) -> Result<Vec<SchemaObject>> {
        let mut objects = objects::list_schema_objects(self, schema, &filter.server_side()).await?;
        objects.retain(|o| filter.matches(&o.name));
        Ok(objects)
    }

    async fn describe_table(&self, schema: &str, name: &str) -> Result<TableInfo> {
        introspect::describe_table(self, self.flavor, self.server, schema, name).await
    }

    async fn describe_tables(&self, schema: &str) -> Result<Option<Vec<TableInfo>>> {
        introspect::describe_tables(self, self.flavor, self.server, schema)
            .await
            .map(Some)
    }

    async fn list_columns(&self, schema: &str) -> Result<Vec<SchemaColumn>> {
        introspect::list_columns(self, schema).await
    }

    async fn list_referencing_keys(&self, schema: &str, name: &str) -> Result<Vec<ReferencingKey>> {
        introspect::list_referencing_keys(self, schema, name).await
    }

    async fn list_schema_objects(&self, schema: &str) -> Result<Vec<SchemaObject>> {
        objects::list_schema_objects(self, schema, &LikeFilter::default()).await
    }

    async fn list_server_objects(&self) -> Result<Vec<ServerObject>> {
        objects::list_server_objects(self, self.flavor).await
    }

    async fn object_definition(&self, object: &SchemaObject) -> Result<String> {
        objects::object_definition(self, object).await
    }

    async fn relation_definition(&self, schema: &str, name: &str) -> Result<String> {
        objects::relation_definition(self, schema, name).await
    }

    async fn object_properties(&self, schema: &str, name: &str) -> Result<Vec<ObjectProperty>> {
        details::properties(self, schema, name).await
    }

    async fn table_partitions(&self, schema: &str, name: &str) -> Result<Option<Partitioning>> {
        details::partitions(self, self.server, schema, name).await
    }

    async fn object_dependencies(&self, schema: &str, name: &str) -> Result<Option<Dependencies>> {
        details::dependencies(self, schema, name).await
    }

    async fn procedure_call(&self, object: &SchemaObject) -> Result<String> {
        objects::procedure_call(self, object).await
    }
}

fn tokio_stream_from<T: Send + 'static>(
    mut receiver: mpsc::Receiver<T>,
) -> futures_util::stream::BoxStream<'static, T> {
    Box::pin(futures_util::stream::poll_fn(move |cx| {
        receiver.poll_recv(cx)
    }))
}

/// Server errors keep their SQLSTATE as `code` (`28000` = access denied, like PostgreSQL)
/// and the MySQL error number in `detail`.
pub(crate) fn map_error(e: mysql_async::Error) -> DriverError {
    match e {
        mysql_async::Error::Server(server) if server.code == ER_QUERY_INTERRUPTED => {
            DriverError::Cancelled
        }
        mysql_async::Error::Server(server) => DriverError::Database {
            code: Some(server.state.clone()),
            message: server.message.clone(),
            detail: Some(format!("MySQL error {}", server.code)),
            hint: None,
            position: None,
        },
        // Both the error and the one inside it start with "Input/output error": the inner says it.
        mysql_async::Error::Io(e) => DriverError::Connection(with_causes(&e)),
        other => DriverError::Connection(with_causes(&other)),
    }
}

/// The error's text followed by its causes, each once: most of `mysql_async`'s errors already
/// say theirs.
fn with_causes(e: &dyn std::error::Error) -> String {
    let mut text = e.to_string();
    let mut source = e.source();
    while let Some(cause) = source {
        let cause_text = cause.to_string();
        if !text.contains(&cause_text) {
            text.push_str(": ");
            text.push_str(&cause_text);
        }
        source = cause.source();
    }
    text
}

/// Like [`map_error`], and syntax errors get a position: MySQL only says
/// "near '…' at line N", so the quoted text is looked up in the statement.
fn map_error_in(e: mysql_async::Error, sql: &str) -> DriverError {
    match map_error(e) {
        DriverError::Database {
            code,
            message,
            detail,
            hint,
            position: None,
        } => {
            let position = message
                .split_once("near '")
                .and_then(|(_, rest)| rest.rsplit_once("' at line"))
                .map(|(snippet, _)| snippet)
                .filter(|snippet| !snippet.is_empty())
                .and_then(|snippet| sql.find(snippet))
                .and_then(|byte| u32::try_from(sql[..byte].chars().count() + 1).ok());
            DriverError::Database {
                code,
                message,
                detail,
                hint,
                position,
            }
        }
        other => other,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Each placeholder in the code becomes a `?`, once per occurrence and in order; the same
    /// text in a quoted name, a string or a comment, or inside a longer name, is not one.
    #[test]
    fn only_the_placeholders_of_the_code_are_bound_by_position() {
        let bound = |sql: &str, count: usize| positional(sql, count).unwrap();
        assert_eq!(
            bound("select @spelaion_p2, @spelaion_p1 + @spelaion_p2", 2),
            ("select ?, ? + ?".to_string(), vec![1, 0, 1])
        );
        assert_eq!(
            bound("lower(@spelaion_p1)", 1),
            ("lower(?)".into(), vec![0])
        );
        let untouched = "select `a@spelaion_p1`, `x``@spelaion_p1 ?`, '@spelaion_p1 ?', \
                         \"@spelaion_p1\", 'it''s @spelaion_p1' /* @spelaion_p1 ? */ \
                         from t -- @spelaion_p1 ?";
        assert_eq!(bound(untouched, 1), (untouched.to_string(), vec![]));
        assert_eq!(
            bound("select `ñ@spelaion_p1` = @spelaion_p1, `?`", 1),
            ("select `ñ@spelaion_p1` = ?, `?`".into(), vec![0])
        );
        for longer in [
            "@spelaion_p1x",
            "@spelaion_p1_",
            "@@spelaion_p1",
            "a@spelaion_p1",
            "@spelaion_p",
            "@spelaion_p1ñ",
        ] {
            assert_eq!(bound(longer, 1), (longer.to_string(), vec![]), "{longer}");
        }
        for refused in [
            "select @spelaion_p2",
            "select @spelaion_p0",
            "select @spelaion_p10",
            "select @spelaion_p99999999999999999999999",
            "select @spelaion_p1, ?",
        ] {
            assert!(positional(refused, 1).is_err(), "{refused}");
        }
    }

    #[test]
    fn a_write_that_is_analyzed_is_told_from_a_read() {
        for sql in [
            "analyze update t set a = 1",
            "/* analyze one two three four five six */ analyze update t set a = 1",
            "analyze /* one two three four five six */ update t set a = 1",
            "ANALYZE FORMAT=JSON DELETE FROM t",
            "analyze format = json insert into t values (1)",
            "analyze format='json' replace into t values (1)",
            "explain analyze -- all\n update t join u using (a) set t.a = 1",
            "explain analyze format=tree delete t from t join u using (a)",
            "explain analyze with a as (select 1 id) delete t from t join a using (id)",
        ] {
            assert!(analyzes_a_write(sql), "{sql}");
        }
        for sql in [
            "analyze select 1 for update",
            "analyze format=json select a from `update`",
            "analyze table t",
            "/* analyze update */ select sleep(1)",
            "explain update t set a = 1",
            "explain analyze select 'delete'",
            "analyze format='json",
            "analyze",
            "",
        ] {
            assert!(!analyzes_a_write(sql), "{sql}");
        }
    }

    #[test]
    fn only_a_bare_release_and_commit_looks_like_starrocks() {
        for comment in ["3.4.5-1207fa7", " 3.3.12-ab12CD "] {
            assert!(starrocks_comment(comment), "{comment:?}");
        }
        for comment in [
            "MySQL Community Server - GPL",
            "Source distribution",
            "Percona Server (GPL), Release 30, Revision 1",
            "mariadb.org binary distribution",
            "3.4.5",
            "3.4-1207fa7",
            "3.4.5-",
            "3.4.5-release",
            "v3.4.5-1207fa7",
            "",
        ] {
            assert!(!starrocks_comment(comment), "{comment:?}");
        }
    }

    #[test]
    fn the_cleartext_plugin_is_answered_only_when_the_core_says_so() {
        let mut params = ConnectParams {
            host: "db.internal".into(),
            port: 3306,
            ..Default::default()
        };
        assert!(!opts(&params, None).enable_cleartext_plugin());
        for other in ["off", "true", "ON", ""] {
            params
                .options
                .insert("cleartext_password".into(), other.into());
            assert!(!opts(&params, None).enable_cleartext_plugin(), "{other:?}");
        }
        params
            .options
            .insert("cleartext_password".into(), "on".into());
        assert!(opts(&params, None).enable_cleartext_plugin());
        // The retry without TLS (`prefer`) keeps the same choice.
        assert!(opts(&params, tls_opts(&params)).enable_cleartext_plugin());
    }

    #[test]
    fn only_counted_statements_report_rows() {
        for sql in [
            "insert into t values (1)",
            "/* x */ UPDATE t set a = 1",
            "replace into t values (1)",
        ] {
            assert!(reports_row_count(sql), "{sql}");
        }
        for sql in [
            "create table t (a int)",
            "set names utf8mb4",
            "begin",
            "select 1",
        ] {
            assert!(!reports_row_count(sql), "{sql}");
        }
    }

    #[test]
    fn syntax_errors_point_at_the_quoted_text() {
        let sql = "select id\nfrom orders\nwher id = 1";
        let error = map_error_in(
            mysql_async::Error::Server(mysql_async::ServerError {
                code: 1064,
                message: "You have an error in your SQL syntax; check the manual that corresponds to your MySQL server version for the right syntax to use near 'wher id = 1' at line 3".into(),
                state: "42000".into(),
            }),
            sql,
        );
        let DriverError::Database { position, code, .. } = error else {
            panic!("{error:?}");
        };
        assert_eq!(position, Some(23));
        assert_eq!(code.as_deref(), Some("42000"));
    }
}
