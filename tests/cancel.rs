//! Cancelling a statement whatever moment the cancel arrives (SpelaionDB's SDB-222): before
//! the statement starts (still queued behind another one), at its start, and while it runs,
//! on MySQL and MariaDB. Each cancelled statement must end as cancelled within 10 seconds, and
//! a cancel must never reach a statement sent after it: one with nothing running touches
//! nothing, and the statement that follows a cancelled one runs to its end.
//!
//! They need `SPELAION_TEST_MYSQL=host:port` and/or `SPELAION_TEST_MARIADB=host:port` (user,
//! password and database: `spelaion`); a server without its variable is skipped.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::Duration;

use futures_util::TryStreamExt;
use spelaion_driver_api::{
    ConnectParams, Connection, Driver, DriverError, ExecEvent, ExecOptions, Secret, TlsMode,
};
use spelaion_driver_mysql::MysqlDriver;
use tokio::io::{AsyncReadExt, AsyncWriteExt};

/// A statement that runs for hours unless it is cancelled, and fails when it is.
const SLOW: &str = "select count(*) from information_schema.columns a, \
                    information_schema.columns b, information_schema.columns c";
/// The longest a cancelled statement may take to end.
const LIMIT: Duration = Duration::from_secs(10);

fn servers() -> Vec<(&'static str, MysqlDriver, String, u16)> {
    let mut list = Vec::new();
    for (label, var, driver) in [
        ("mysql", "SPELAION_TEST_MYSQL", MysqlDriver::mysql()),
        ("mariadb", "SPELAION_TEST_MARIADB", MysqlDriver::mariadb()),
    ] {
        match std::env::var(var) {
            Ok(addr) => {
                let (host, port) = addr.rsplit_once(':').expect("host:port");
                list.push((label, driver, host.into(), port.parse().expect("port")));
            }
            Err(_) => eprintln!("{var} not set: {label} skipped"),
        }
    }
    list
}

async fn connect(driver: &MysqlDriver, host: &str, port: u16) -> Arc<dyn Connection> {
    let params = ConnectParams {
        host: host.into(),
        port,
        user: "spelaion".into(),
        password: Some(Secret::new("spelaion")),
        database: "spelaion".into(),
        ..Default::default()
    };
    Arc::from(driver.connect(&params).await.expect("connecting"))
}

/// Runs `sql` to its end: every event, or the first error.
async fn run(conn: Arc<dyn Connection>, sql: &'static str) -> Result<Vec<ExecEvent>, DriverError> {
    conn.execute(sql, &ExecOptions::default())
        .await?
        .try_collect()
        .await
}

/// The first value of `sql`'s result, as text.
async fn value(conn: &Arc<dyn Connection>, sql: &'static str) -> String {
    let events = tokio::time::timeout(LIMIT, run(conn.clone(), sql))
        .await
        .unwrap_or_else(|_| panic!("{sql}: did not end in time"))
        .unwrap_or_else(|e| panic!("{sql}: {e}"));
    events
        .iter()
        .find_map(|event| match event {
            ExecEvent::Batch(batch) if batch.num_rows() > 0 => {
                Some(arrow::util::display::array_value_to_string(batch.column(0), 0).unwrap())
            }
            _ => None,
        })
        .unwrap_or_else(|| panic!("{sql}: no row"))
}

/// Waits for `task` to end, at most [`LIMIT`], and checks that it was cancelled.
async fn cancelled(
    label: &str,
    what: &str,
    task: tokio::task::JoinHandle<Result<Vec<ExecEvent>, DriverError>>,
) {
    let outcome = tokio::time::timeout(LIMIT, task)
        .await
        .unwrap_or_else(|_| {
            panic!(
                "{label}, {what}: still running {} s after the cancel",
                LIMIT.as_secs()
            )
        })
        .expect("the task");
    assert!(
        matches!(outcome, Err(DriverError::Cancelled)),
        "{label}, {what}: {outcome:?}"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_cancel_stops_a_statement_at_its_start_and_while_it_runs() {
    for (label, driver, host, port) in servers() {
        let conn = connect(&driver, &host, port).await;
        // At the start (the statement just sent, maybe not on the server yet) and while it
        // runs. Each time the same connection then runs something else normally.
        for delay in [1, 5, 20, 100, 1_000] {
            let task = tokio::spawn(run(conn.clone(), SLOW));
            tokio::time::sleep(Duration::from_millis(delay)).await;
            conn.cancel_handle().cancel().await.unwrap();
            cancelled(label, &format!("cancelled after {delay} ms"), task).await;
            assert_eq!(
                value(&conn, "select 42").await,
                "42",
                "{label}: after {delay} ms"
            );
        }
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_statement_cancelled_before_it_starts_never_runs() {
    for (label, driver, host, port) in servers() {
        let conn = connect(&driver, &host, port).await;
        let marker = format!("sdb222_{label}_{}", std::process::id());
        // The second statement waits in the connection's queue behind the first: the cancel
        // reaches it before it starts, so it never runs (it would create the table).
        let first = tokio::spawn(run(conn.clone(), SLOW));
        tokio::time::sleep(Duration::from_millis(300)).await;
        let create: &'static str =
            Box::leak(format!("create table {marker} (id int)").into_boxed_str());
        let second = tokio::spawn(run(conn.clone(), create));
        tokio::time::sleep(Duration::from_millis(300)).await;
        conn.cancel_handle().cancel().await.unwrap();
        cancelled(label, "the running one", first).await;
        cancelled(label, "the queued one", second).await;
        let exists: &'static str = Box::leak(
            format!(
                "select count(*) from information_schema.tables where table_schema = database() and table_name = '{marker}'"
            )
            .into_boxed_str(),
        );
        assert_eq!(
            value(&conn, exists).await,
            "0",
            "{label}: the queued statement ran"
        );
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_killed_sleep_that_returns_a_value_ends_as_cancelled() {
    // MySQL ends a killed `SLEEP()` that is a query's only call with 1 and no error.
    for (label, driver, host, port) in servers() {
        let conn = connect(&driver, &host, port).await;
        let task = tokio::spawn(run(conn.clone(), "select sleep(30)"));
        tokio::time::sleep(Duration::from_millis(500)).await;
        conn.cancel_handle().cancel().await.unwrap();
        cancelled(label, "select sleep(30)", task).await;
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_cancel_never_reaches_a_statement_sent_after_it() {
    for (label, driver, host, port) in servers() {
        let conn = connect(&driver, &host, port).await;
        // Nothing running: the cancel touches nothing, and the next statement runs its full
        // second (a `KILL QUERY` that reached it would end it at once, with 1).
        conn.cancel_handle().cancel().await.unwrap();
        let started = std::time::Instant::now();
        assert_eq!(value(&conn, "select sleep(1)").await, "0", "{label}");
        assert!(
            started.elapsed() >= Duration::from_millis(900),
            "{label}: the next statement was cut short"
        );
        // After a cancelled statement, and after a finished one cancelled too late.
        let task = tokio::spawn(run(conn.clone(), SLOW));
        tokio::time::sleep(Duration::from_millis(200)).await;
        conn.cancel_handle().cancel().await.unwrap();
        cancelled(label, "the slow statement", task).await;
        let started = std::time::Instant::now();
        assert_eq!(value(&conn, "select sleep(1)").await, "0", "{label}");
        assert!(
            started.elapsed() >= Duration::from_millis(900),
            "{label}: the statement after a cancelled one was cut short"
        );
        assert_eq!(value(&conn, "select 1").await, "1");
        conn.cancel_handle().cancel().await.unwrap();
        let started = std::time::Instant::now();
        assert_eq!(value(&conn, "select sleep(1)").await, "0", "{label}");
        assert!(
            started.elapsed() >= Duration::from_millis(900),
            "{label}: a late cancel reached the next statement"
        );
    }
}

/// What the local port of [`through_a_port`] does with a cancel.
#[derive(Clone, Copy, PartialEq)]
enum Stuck {
    /// Passes the `KILL QUERY` on as a harmless statement: accepted, and nothing stops.
    KillsStopNothing,
    /// Closes every new connection.
    TakesNoConnection,
    /// Holds back what the first connection, the session's, sends.
    HoldsTheStatement,
    /// Keeps the `KILL QUERY`, and never answers it.
    KillsGetNoAnswer,
    /// Passes the `KILL QUERY` on 7 seconds later.
    KillsComeLate,
    /// Takes a `KILL QUERY` of a number, and refuses any other.
    KillsOnlyNumbers,
    /// Takes every new connection to another server, at this address.
    AnotherServer(&'static str, u16),
    /// As a proxy in front of two replicas: it numbers its connections itself, takes a `KILL` of
    /// its own numbers, and sends the rest of what a new connection asks to the server at this
    /// address.
    OwnNumbers(&'static str, u16),
}

/// Where the connection's number is in a server's first packet: after its version.
fn number_at(greeting: &[u8]) -> std::ops::Range<usize> {
    let version = greeting[5..].iter().position(|b| *b == 0).unwrap();
    let at = 5 + version + 1;
    at..at + 4
}

/// Connects through a local port that is `stuck` while the flag it gives says so, and counts what
/// a cancel sends.
async fn through_a_port(
    driver: &MysqlDriver,
    host: String,
    port: u16,
    stuck: Stuck,
) -> (Arc<dyn Connection>, Arc<AtomicUsize>, Arc<AtomicBool>) {
    let listener = tokio::net::TcpListener::bind(("127.0.0.1", 0))
        .await
        .unwrap();
    let local = listener.local_addr().unwrap().port();
    let on = Arc::new(AtomicBool::new(false));
    let count = Arc::new(AtomicUsize::new(0));
    let (is_on, counted) = (on.clone(), count.clone());
    let direct = match stuck {
        Stuck::OwnNumbers(..) => Some(connect(driver, &host, port).await),
        _ => None,
    };
    let real = Arc::new(AtomicUsize::new(0));
    tokio::spawn(async move {
        let mut sessions = true;
        loop {
            let (client, _) = listener.accept().await.unwrap();
            let session = std::mem::replace(&mut sessions, false);
            if stuck == Stuck::TakesNoConnection && is_on.load(Ordering::SeqCst) {
                counted.fetch_add(1, Ordering::SeqCst);
                continue;
            }
            let (host, port, other) = match stuck {
                Stuck::AnotherServer(host, port) | Stuck::OwnNumbers(host, port)
                    if is_on.load(Ordering::SeqCst) =>
                {
                    (host, port, true)
                }
                _ => (host.as_str(), port, false),
            };
            let server = tokio::net::TcpStream::connect((host, port)).await.unwrap();
            let (mut from_client, to_client) = client.into_split();
            let to_client = Arc::new(tokio::sync::Mutex::new(to_client));
            let (mut from_server, mut to_server) = server.into_split();
            let (answers, number) = (to_client.clone(), real.clone());
            tokio::spawn(async move {
                let mut buffer = vec![0; 64 * 1024];
                let mut greets = matches!(stuck, Stuck::OwnNumbers(..));
                while let Ok(read @ 1..) = from_server.read(&mut buffer).await {
                    let answer = &mut buffer[..read];
                    if std::mem::take(&mut greets) {
                        let at = number_at(answer);
                        let at = &mut answer[at];
                        let given = u32::from_le_bytes(at.try_into().unwrap());
                        if session {
                            number.store(given as usize, Ordering::SeqCst);
                        }
                        at.copy_from_slice(&(given + 1_000_000).to_le_bytes());
                    }
                    if answers.lock().await.write_all(answer).await.is_err() {
                        return;
                    }
                }
            });
            let (direct, real) = (direct.clone(), real.clone());
            let (counted, is_on) = (counted.clone(), is_on.clone());
            tokio::spawn(async move {
                let mut buffer = vec![0; 64 * 1024];
                while let Ok(read @ 1..) = from_client.read(&mut buffer).await {
                    let sent = &mut buffer[..read];
                    while session
                        && stuck == Stuck::HoldsTheStatement
                        && is_on.load(Ordering::SeqCst)
                    {
                        tokio::time::sleep(Duration::from_millis(5)).await;
                    }
                    let kill = b"KILL QUERY";
                    if let Some(at) = sent.windows(kill.len()).position(|w| w == kill) {
                        if other || !matches!(stuck, Stuck::AnotherServer(..)) {
                            counted.fetch_add(1, Ordering::SeqCst);
                        }
                        if let Some(direct) = &direct {
                            let number = real.load(Ordering::SeqCst);
                            let own = format!("KILL QUERY {}", number + 1_000_000);
                            assert_eq!(&sent[at..], own.as_bytes());
                            let kill = format!("KILL QUERY {number}");
                            let kill = Box::leak(kill.into_boxed_str());
                            run(direct.clone(), kill).await.unwrap();
                            let ok = [7, 0, 0, 1, 0, 0, 0, 2, 0, 0, 0];
                            to_client.lock().await.write_all(&ok).await.unwrap();
                            continue;
                        }
                        if stuck == Stuck::KillsGetNoAnswer {
                            std::future::pending::<()>().await;
                        }
                        if stuck == Stuck::KillsOnlyNumbers
                            && !sent[at + kill.len() + 1].is_ascii_digit()
                        {
                            // An error packet: 1064, a syntax error.
                            let error = b"\x0b\0\0\x01\xff\x28\x04#42000no";
                            to_client.lock().await.write_all(error).await.unwrap();
                            continue;
                        }
                        if stuck == Stuck::KillsComeLate {
                            tokio::time::sleep(Duration::from_secs(7)).await;
                        }
                        if stuck == Stuck::KillsStopNothing && is_on.load(Ordering::SeqCst) {
                            // As long as what it takes the place of.
                            sent[at..at + kill.len()].copy_from_slice(b"SELECT 1 +");
                        }
                    }
                    if to_server.write_all(sent).await.is_err() {
                        return;
                    }
                }
            });
        }
    });
    let params = ConnectParams {
        host: "127.0.0.1".into(),
        port: local,
        user: "spelaion".into(),
        password: Some(Secret::new("spelaion")),
        database: "spelaion".into(),
        tls: TlsMode::Disable,
        ..Default::default()
    };
    let conn = driver.connect(&params).await.expect("connecting");
    on.store(true, Ordering::SeqCst);
    (Arc::from(conn), count, on)
}

/// SDB-852: a server that does not stop the statement, or takes no connection, was asked every
/// 50 ms without end. SDB-856: then it was asked six times, and the statement ran to its end.
#[tokio::test(flavor = "multi_thread")]
async fn a_statement_the_first_kills_did_not_stop_is_asked_slowly_and_stopped_later() {
    let mut cases = tokio::task::JoinSet::new();
    for stuck in [Stuck::KillsStopNothing, Stuck::TakesNoConnection] {
        for (label, driver, host, port) in servers() {
            cases.spawn(async move {
                let (conn, count, on) = through_a_port(&driver, host, port, stuck).await;
                let task = tokio::spawn(run(conn.clone(), "select sleep(60)"));
                tokio::time::sleep(Duration::from_millis(300)).await;
                conn.cancel_handle().cancel().await.unwrap();
                tokio::time::sleep(Duration::from_millis(8500)).await;
                let asked = count.load(Ordering::SeqCst);
                assert!((4..=7).contains(&asked), "{label}: asked {asked} times");
                on.store(false, Ordering::SeqCst);
                cancelled(label, "once the server listens", task).await;
                // The wait for the next try ends with the statement: it holds nothing back.
                let next = std::time::Instant::now();
                assert_eq!(value(&conn, "select 42").await, "42", "{label}");
                assert!(next.elapsed() < Duration::from_secs(1), "{label}");
            });
        }
    }
    while let Some(case) = cases.join_next().await {
        case.unwrap();
    }
}

/// SDB-856: a write that every `KILL` came too early for was done, and said "cancelled": whoever
/// ran it again had its rows twice.
#[tokio::test(flavor = "multi_thread")]
async fn a_write_that_was_done_in_spite_of_its_cancel_says_so() {
    let mut cases = tokio::task::JoinSet::new();
    for (label, driver, host, port) in servers() {
        cases.spawn(async move {
            let (conn, count, on) =
                through_a_port(&driver, host, port, Stuck::HoldsTheStatement).await;
            on.store(false, Ordering::SeqCst);
            let table = format!("sdb856_{}", std::process::id());
            let sql = |text: &str| -> &'static str {
                Box::leak(text.replace("{t}", &table).into_boxed_str())
            };
            run(conn.clone(), sql("create table {t} (id int)"))
                .await
                .unwrap();
            // What it says it changed, and the rows that the table has after it.
            let mut writes = vec![
                ("insert into {t} values (1), (2), (3), (4)", Some(4), "4"),
                ("/*!50000 delete from {t} where id = 4 */", None, "3"),
                ("select count(*) from {t} into @sdb856", None, "3"),
            ];
            if label == "mysql" {
                writes.push((
                    "with a as (select 1 id) delete {t} from {t} join a using (id)",
                    None,
                    "2",
                ));
            } else {
                writes.push(("delete from {t} where id = 1 returning id", None, "2"));
            }
            for (write, affected, rows) in writes {
                let task = held_through_its_kills(&conn, &count, &on, sql(write)).await;
                let events = task.unwrap_or_else(|e| panic!("{label}: {write}: {e}"));
                assert!(
                    matches!(events.last(), Some(ExecEvent::Done { rows_affected }) if *rows_affected == affected),
                    "{label}: {write}: {events:?}"
                );
                let left = value(&conn, sql("select count(*) from {t}")).await;
                assert_eq!(left, rows, "{label}: {write}");
            }
            assert_eq!(value(&conn, "select @sdb856").await, "3", "{label}");
            if label == "mariadb" {
                for write in ["/* analyze one two three four five six */ analyze update {t} set id = 6", "analyze update {t} set id = 7", "analyze format=json update {t} set id = 8"] {
                    let task = held_through_its_kills(&conn, &count, &on, sql(write)).await;
                    assert!(task.is_ok(), "{label}: {write}: {task:?}");
                }
            }
            // One that gives rows may have been cut, and says it only there.
            let task = held_through_its_kills(&conn, &count, &on, sql("optimize table {t}")).await;
            assert!(matches!(task, Err(DriverError::Cancelled)), "{label}: {task:?}");
            run(conn.clone(), sql("drop table {t}")).await.unwrap();
        });
    }
    while let Some(case) = cases.join_next().await {
        case.unwrap();
    }
}

/// SDB-866: behind a balancer the `KILL` could reach another server, whose connection of the same
/// number is someone else's: their query was stopped, and one's own ran to its end.
#[tokio::test(flavor = "multi_thread")]
async fn a_kill_goes_to_no_other_server() {
    let servers = servers();
    let others: Vec<(&'static str, u16)> = servers
        .iter()
        .rev()
        .map(|(_, _, host, port)| (&*Box::leak(host.clone().into_boxed_str()), *port))
        .collect();
    if servers.len() < 2 {
        eprintln!("two servers are needed: test skipped");
        return;
    }
    for ((label, driver, host, port), (other, other_port)) in servers.into_iter().zip(others) {
        let stuck = Stuck::AnotherServer(other, other_port);
        let (conn, count, on) = through_a_port(&driver, host, port, stuck).await;
        let task = tokio::spawn(run(conn.clone(), "select sleep(60)"));
        tokio::time::sleep(Duration::from_millis(300)).await;
        conn.cancel_handle().cancel().await.unwrap();
        tokio::time::sleep(Duration::from_millis(2000)).await;
        assert_eq!(
            count.load(Ordering::SeqCst),
            0,
            "{label}: the other was asked"
        );
        assert!(!task.is_finished(), "{label}");
        // The next try reaches its own server.
        on.store(false, Ordering::SeqCst);
        cancelled(label, "once its server is reached", task).await;
        assert_eq!(value(&conn, "select 42").await, "42", "{label}");
    }
}

/// SDB-866: MaxScale and ProxySQL stop a query by the number they gave its connection. Which server
/// answers a new connection's questions says nothing there, and it may well be another one.
#[tokio::test(flavor = "multi_thread")]
async fn a_proxy_with_its_own_numbers_is_always_sent_the_kill() {
    let servers = servers();
    let Some((host, other)) = servers.last().map(|s| (s.2.clone(), s.3)) else {
        return;
    };
    let host: &'static str = Box::leak(host.into_boxed_str());
    for (label, driver, own_host, port) in servers {
        let stuck = Stuck::OwnNumbers(host, other);
        let (conn, count, _) = through_a_port(&driver, own_host, port, stuck).await;
        for _ in 0..3 {
            let task = tokio::spawn(run(conn.clone(), "select sleep(60)"));
            tokio::time::sleep(Duration::from_millis(300)).await;
            conn.cancel_handle().cancel().await.unwrap();
            cancelled(label, "through the proxy", task).await;
            assert_eq!(value(&conn, "select 42").await, "42", "{label}");
        }
        assert!(count.load(Ordering::SeqCst) >= 3, "{label}");
    }
}

/// SDB-866: what ran after a statement whose `KILL` got no answer waited for it without end.
#[tokio::test(flavor = "multi_thread")]
async fn a_kill_with_no_answer_does_not_hold_the_next_statement_for_ever() {
    for (label, driver, host, port) in servers() {
        let (conn, count, _) = through_a_port(&driver, host, port, Stuck::KillsGetNoAnswer).await;
        let task = tokio::spawn(run(conn.clone(), "select sleep(1)"));
        tokio::time::sleep(Duration::from_millis(300)).await;
        conn.cancel_handle().cancel().await.unwrap();
        let _ = tokio::time::timeout(LIMIT, task).await.unwrap().unwrap();
        assert_eq!(count.load(Ordering::SeqCst), 1, "{label}");
        let next = tokio::time::timeout(LIMIT, value(&conn, "select 42")).await;
        assert_eq!(next.as_deref(), Ok("42"), "{label}: it still waits");
    }
}

/// SDB-874: a `KILL` that landed when it was not waited for any more cut the next statement, which
/// nobody had cancelled.
#[tokio::test(flavor = "multi_thread")]
async fn a_kill_that_lands_late_stops_nothing() {
    let mut cases = tokio::task::JoinSet::new();
    for (label, driver, host, port) in servers() {
        cases.spawn(async move {
            let (conn, count, _) = through_a_port(&driver, host, port, Stuck::KillsComeLate).await;
            let task = tokio::spawn(run(conn.clone(), "select sleep(1)"));
            tokio::time::sleep(Duration::from_millis(300)).await;
            conn.cancel_handle().cancel().await.unwrap();
            let sent = std::time::Instant::now();
            let _ = task.await.unwrap();
            assert_eq!(count.load(Ordering::SeqCst), 1, "{label}");
            // It starts when the `KILL` is given up, and runs while it lands.
            assert_eq!(value(&conn, "select sleep(4)").await, "0", "{label}");
            assert!(sent.elapsed() > Duration::from_secs(8), "{label}");
        });
    }
    while let Some(case) = cases.join_next().await {
        case.unwrap();
    }
}

/// SDB-874: something in between may read the `KILL` itself, and know a number only.
#[tokio::test(flavor = "multi_thread")]
async fn a_kill_with_a_number_alone_goes_when_the_other_is_refused() {
    for (label, driver, host, port) in servers() {
        let (conn, count, _) = through_a_port(&driver, host, port, Stuck::KillsOnlyNumbers).await;
        let task = tokio::spawn(run(conn.clone(), "select sleep(60)"));
        tokio::time::sleep(Duration::from_millis(300)).await;
        conn.cancel_handle().cancel().await.unwrap();
        cancelled(label, "by its number alone", task).await;
        assert_eq!(count.load(Ordering::SeqCst), 2, "{label}");
        assert_eq!(value(&conn, "select 42").await, "42", "{label}");
    }
}

/// SDB-874: the connections that were open when the server's number changed could not cancel until
/// they connected again.
#[tokio::test(flavor = "multi_thread")]
async fn a_server_whose_number_changes_is_still_the_same() {
    for (label, driver, host, port) in servers() {
        let conn = connect(&driver, &host, port).await;
        let params = ConnectParams {
            host,
            port,
            user: "root".into(),
            password: Some(Secret::new("spelaion-root")),
            ..Default::default()
        };
        let root: Arc<dyn Connection> = Arc::from(driver.connect(&params).await.unwrap());
        let number = value(&conn, "select @@global.server_id").await;
        let set = |to: String| -> &'static str {
            Box::leak(format!("set global server_id = {to}").into_boxed_str())
        };
        run(root.clone(), set("874".into())).await.unwrap();
        let task = tokio::spawn(run(conn.clone(), SLOW));
        tokio::time::sleep(Duration::from_millis(300)).await;
        conn.cancel_handle().cancel().await.unwrap();
        let ended = tokio::time::timeout(LIMIT, task).await;
        run(root, set(number)).await.unwrap();
        let ended = ended.unwrap_or_else(|_| panic!("{label}: it went on running"));
        assert!(
            matches!(ended.unwrap(), Err(DriverError::Cancelled)),
            "{label}"
        );
    }
}

/// Runs `sql`, which reaches the server between two tries of its cancel.
async fn held_through_its_kills(
    conn: &Arc<dyn Connection>,
    count: &AtomicUsize,
    on: &AtomicBool,
    sql: &'static str,
) -> Result<Vec<ExecEvent>, DriverError> {
    let before = count.load(Ordering::SeqCst);
    on.store(true, Ordering::SeqCst);
    let task = tokio::spawn(run(conn.clone(), sql));
    tokio::time::sleep(Duration::from_millis(100)).await;
    conn.cancel_handle().cancel().await.unwrap();
    // The try after the fourth is more than a second away.
    while count.load(Ordering::SeqCst) < before + 4 {
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    tokio::time::sleep(Duration::from_millis(300)).await;
    on.store(false, Ordering::SeqCst);
    tokio::time::timeout(LIMIT, task).await.unwrap().unwrap()
}
