//! Cancelling a statement (SpelaionDB's SDB-222).
//!
//! MySQL and MariaDB cancel with `KILL QUERY <connection id>` sent over another connection,
//! and it only stops the statement that connection runs at that moment. A cancel pressed right
//! after Run, while the statement still waits in the actor's queue or has not reached the
//! server, used to land on an idle connection and do nothing, and the statement ran to its end.
//! Opening the second connection takes time too, so the window was wide.
//!
//! A cancel is remembered instead, by the rule of the core's `thread_cancel` (DuckDB, SQLite):
//! it applies to every statement sent before it, queued or running.
//! - A statement that has not started when its cancel arrives never starts: the actor checks
//!   before it runs one, and answers that it was cancelled.
//! - A statement that is running gets `KILL QUERY` again, further and further apart
//!   ([`KILL_AGAIN_AFTER`], then every [`THEN_EVERY`]) while it has not ended, over one connection
//!   kept for that, so a `KILL` that arrived before the statement reached the server is followed
//!   by one it sees. A server that does not stop it, or that takes no connection, is asked slowly
//!   (SDB-852), and never given up: the statement would run to its end (SDB-856).
//! - A cancel never reaches a statement sent after it. A `KILL` is sent only while a cancelled
//!   statement is running, and while one is on its way the actor starts nothing (it waits in
//!   [`Canceller::begin`]); the server forgets a `KILL QUERY` when its next statement starts.
//! - A cancel with no statement in flight does nothing at all.
//! - A `KILL` is sent only to the server that runs the statement ([`Identity`]). Behind a balancer,
//!   or a name with several addresses, its connection may reach another server, where the same
//!   number is someone else's: that connection is closed, and the next try opens a new one
//!   (SDB-866). A proxy with connection numbers of its own (MaxScale, ProxySQL) takes a `KILL` of
//!   them whichever server answers its questions: there every `KILL` is sent.
//! - A `KILL` with no answer holds the next statement back for [`KILL_ANSWERS_IN`] and no more. One
//!   that lands later stops nothing: it carries the time until which it is good, by the server's own
//!   clock ([`Clock`], SDB-874). Only MySQL and MariaDB take one: TiDB, GreptimeDB, StarRocks and a
//!   proxy with its own numbers get a plain one, which could still cut the next statement.
//!
//! MySQL ends `SLEEP()` with 1 instead of an error when it is killed: a read that got a `KILL`
//! while it ran ends as cancelled even when the server says it succeeded
//! ([`Canceller::killed`]). Any other statement that the server says it ended did what it says,
//! whatever `KILL` was sent, and ends as done (SDB-856). Nothing is ever run again.

use std::pin::pin;
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::Duration;

use async_trait::async_trait;
use mysql_async::prelude::Queryable;
use mysql_async::{Conn, Opts};
use spelaion_driver_api::{CancelHandle, Result};
use tokio::sync::Notify;
use tokio::time::Instant;

/// How long after each try a running cancelled statement is killed again.
const KILL_AGAIN_AFTER: [Duration; 5] = [
    Duration::from_millis(200),
    Duration::from_millis(400),
    Duration::from_millis(800),
    Duration::from_millis(1600),
    Duration::from_millis(3200),
];
/// How often after those.
const THEN_EVERY: Duration = Duration::from_secs(5);

fn waits() -> impl Iterator<Item = Duration> {
    KILL_AGAIN_AFTER
        .into_iter()
        .chain(std::iter::repeat(THEN_EVERY))
}

/// The most a `KILL` is waited for, while nothing else is sent, and how long it is good for
/// ([`Clock`]).
const KILL_ANSWERS_IN: Duration = Duration::from_secs(5);

/// How often a cancel looks again at a statement that has not started.
const LOOK_EVERY: Duration = Duration::from_millis(50);

/// What a cancel names, read when the connection opened.
#[derive(Debug, Clone, Copy)]
pub(crate) enum CancelTarget {
    /// The handshake's connection id, for `KILL QUERY`.
    Mysql(u32),
    /// GreptimeDB's `connection_id()`, the end of its process id.
    Greptime(u32),
}

/// The server's time in microseconds, in UTC: a clock change of its time zone does not move it.
const SERVER_TIME: &str = "TO_SECONDS(UTC_TIMESTAMP(6)) * 1000000 + MICROSECOND(UTC_TIMESTAMP(6))";
/// Server error "Unknown thread id".
const ER_NO_SUCH_THREAD: u16 = 1094;

/// What the server's clock said, and when: a `KILL` says by it until when it is good.
#[derive(Debug, Clone, Copy)]
struct Clock {
    said: u64,
    /// When its answer was here. It said it before, so what is counted from here is never late.
    at: Instant,
}

impl Clock {
    /// `None` when the server does not say.
    async fn read(conn: &mut Conn) -> Option<Clock> {
        let said = conn.query_first(format!("SELECT {SERVER_TIME}")).await;
        let said = said.ok()??;
        let at = Instant::now();
        Some(Clock { said, at })
    }

    /// `KILL QUERY` of `id` for as long as the next statement waits for it, and of no connection
    /// (none has the number 0) from then on.
    fn kill(self, id: u32, now: Instant) -> String {
        let until = now.duration_since(self.at) + KILL_ANSWERS_IN;
        let until = self.said + u64::try_from(until.as_micros()).unwrap_or(0);
        format!("KILL QUERY IF({SERVER_TIME} < {until}, {id}, 0)")
    }
}

/// The connection a cancel kills from.
struct Admin {
    conn: Conn,
    /// `None` when the server takes only a plain `KILL`.
    clock: Option<Clock>,
}

/// Which server a connection reached, by what it says of itself: MySQL's `server_uuid` or MariaDB's
/// `server_uid`, with its name and port. Its number too when it has neither of the first two, and
/// only then: it can be changed while the server runs, and no cancel would work until the person
/// connected again (SDB-874).
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Identity(Vec<(String, String)>);

impl Identity {
    /// `None` when the server does not say.
    pub(crate) async fn read(conn: &mut Conn) -> Option<Identity> {
        let rows: Vec<mysql_async::Row> = conn
            .query(
                "show global variables where variable_name in \
                 ('server_uuid', 'server_uid', 'hostname', 'port', 'server_id')",
            )
            .await
            .ok()?;
        let text = |row: &mysql_async::Row, at| row.get_opt::<String, _>(at)?.ok();
        let said = rows
            .iter()
            .filter_map(|row| Some((text(row, 0)?, text(row, 1)?)));
        Identity::of(said.collect())
    }

    fn of(mut said: Vec<(String, String)>) -> Option<Identity> {
        if said
            .iter()
            .any(|(name, _)| name == "server_uuid" || name == "server_uid")
        {
            said.retain(|(name, _)| name != "server_id");
        }
        said.sort();
        (!said.is_empty()).then_some(Identity(said))
    }
}

#[derive(Default)]
struct State {
    /// Number of the last statement sent to the actor (numbers start at 1).
    submitted: u64,
    /// Number of the last statement the actor finished or skipped (they go in order).
    finished: u64,
    /// The statement the actor is running, if any.
    running: Option<u64>,
    /// Statements numbered up to this one are cancelled.
    cancelled_up_to: u64,
    /// A `KILL QUERY` is on its way: the actor starts nothing until it has landed.
    killing: bool,
    /// The last statement that got a `KILL` while it ran.
    killed: Option<u64>,
    /// A task is killing the running cancelled statement.
    interrupter: bool,
    /// The actor has ended: nothing will finish any more.
    closed: bool,
}

/// The cancel state of one connection, shared by its handle, its actor and the task a cancel
/// starts.
pub(crate) struct Canceller {
    state: Mutex<State>,
    changed: Notify,
    opts: Opts,
    timeout: Duration,
    target: CancelTarget,
    /// The server the statements run on. `None` when it does not say, or when its numbers are not
    /// another server's too (TiDB, GreptimeDB, a proxy's own): every `KILL` is sent then.
    server: Option<Identity>,
    /// A `KILL` may carry until when it is good ([`Clock`]).
    expires: bool,
}

/// What the actor does with a statement.
pub(crate) enum Begin {
    Run,
    /// Cancelled before it started: it is not sent.
    Skip,
}

impl Canceller {
    pub(crate) fn new(
        opts: Opts,
        timeout: Duration,
        target: CancelTarget,
        server: Option<Identity>,
        expires: bool,
    ) -> Arc<Self> {
        Arc::new(Self {
            state: Mutex::new(State::default()),
            changed: Notify::new(),
            opts,
            timeout,
            target,
            server,
            expires,
        })
    }

    /// A connection to kill from, if it is to the server that runs the statements.
    async fn admin(&self) -> Option<Admin> {
        let mut conn = crate::open(self.opts.clone(), self.timeout).await.ok()?;
        if let Some(server) = &self.server {
            let reached = tokio::time::timeout(self.timeout, Identity::read(&mut conn)).await;
            if reached.ok()?.as_ref() != Some(server) {
                let _ = tokio::time::timeout(self.timeout, conn.disconnect()).await;
                return None;
            }
        }
        let clock = match self.expires {
            true => tokio::time::timeout(self.timeout, Clock::read(&mut conn))
                .await
                .ok()?,
            false => None,
        };
        Some(Admin { conn, clock })
    }

    fn lock(&self) -> MutexGuard<'_, State> {
        // A few counters, valid whatever a panicking holder left.
        self.state.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// Numbers the next statement. The caller sends it to the actor in that order (it holds
    /// its sending lock), and calls [`Canceller::not_sent`] if it could not be sent.
    pub(crate) fn submit(&self) -> u64 {
        let mut state = self.lock();
        state.submitted += 1;
        state.submitted
    }

    /// Statement `id` never reached the actor (it has ended): nothing will run it.
    pub(crate) fn not_sent(&self, id: u64) {
        let mut state = self.lock();
        state.finished = state.finished.max(id);
        state.closed = true;
        drop(state);
        self.changed.notify_waiters();
    }

    /// The actor is about to send something to the server: statement `id`, or (with `None`)
    /// work of its own. It waits while a `KILL` is on its way, so the `KILL` cannot reach it,
    /// and a cancelled statement is skipped.
    pub(crate) async fn begin(&self, id: Option<u64>) -> Begin {
        loop {
            let mut notified = pin!(self.changed.notified());
            notified.as_mut().enable();
            {
                let mut state = self.lock();
                if !state.killing {
                    let Some(id) = id else { return Begin::Run };
                    if id <= state.cancelled_up_to {
                        state.finished = id;
                        drop(state);
                        self.changed.notify_waiters();
                        return Begin::Skip;
                    }
                    state.running = Some(id);
                    return Begin::Run;
                }
            }
            notified.await;
        }
    }

    /// Statement `id` got a `KILL` while it ran.
    pub(crate) fn killed(&self, id: u64) -> bool {
        self.lock().killed == Some(id)
    }

    /// The actor finished statement `id` (its result fully read or given up).
    pub(crate) fn end(&self, id: u64) {
        let mut state = self.lock();
        state.running = None;
        state.finished = id;
        drop(state);
        self.changed.notify_waiters();
    }

    /// The actor has ended.
    pub(crate) fn close(&self) {
        self.lock().closed = true;
        self.changed.notify_waiters();
    }

    /// Kills the running cancelled statement until every cancelled statement has finished.
    async fn kill_until_done(self: Arc<Self>) {
        let mut admin: Option<Admin> = None;
        // The statement being killed, the waits left for it and when its next try is.
        let mut trying = None;
        let mut left = waits();
        let mut next = Instant::now();
        loop {
            let mut notified = pin!(self.changed.notified());
            notified.as_mut().enable();
            let running = {
                let mut state = self.lock();
                if state.closed || state.finished >= state.cancelled_up_to {
                    state.interrupter = false;
                    break;
                }
                let running = state.running.filter(|id| *id <= state.cancelled_up_to);
                if running.is_some() && running != trying {
                    trying = running;
                    left = waits();
                    next = Instant::now();
                }
                running
            };
            if running.is_some() && Instant::now() < next {
                // Whatever changes is looked at: the statement may have ended.
                let _ = tokio::time::timeout_at(next, notified).await;
                continue;
            }
            match (running, admin.as_mut()) {
                (Some(_), None) => {
                    // Connected first, without holding the actor back meanwhile.
                    admin = self.admin().await;
                    if admin.is_none() {
                        next = Instant::now() + left.next().unwrap_or(THEN_EVERY);
                    }
                }
                (Some(_), Some(admin_now)) => {
                    // Checked again with the flag set: the statement may have ended meanwhile.
                    let target = {
                        let mut state = self.lock();
                        match state.running.filter(|id| *id <= state.cancelled_up_to) {
                            Some(id) => {
                                state.killing = true;
                                state.killed = Some(id);
                                true
                            }
                            None => false,
                        }
                    };
                    if target {
                        let sent = cancel_on(admin_now, self.target);
                        let sent = tokio::time::timeout(KILL_ANSWERS_IN, sent).await;
                        self.lock().killing = false;
                        self.changed.notify_waiters();
                        if !matches!(sent, Ok(Ok(()))) {
                            admin = None;
                        }
                        next = Instant::now() + left.next().unwrap_or(THEN_EVERY);
                    }
                }
                (None, _) => {
                    // Still queued, or between two cancelled statements.
                    let _ = tokio::time::timeout(LOOK_EVERY, notified).await;
                }
            }
        }
        if let Some(admin) = admin {
            let _ = admin.conn.disconnect().await;
        }
    }
}

/// The handle the core cancels with.
pub(crate) struct MysqlCancel(pub(crate) Arc<Canceller>);

#[async_trait]
impl CancelHandle for MysqlCancel {
    async fn cancel(&self) -> Result<()> {
        let canceller = &self.0;
        let mut state = canceller.lock();
        // Nothing sent is in flight: there is nothing to cancel, and a `KILL` now could only
        // reach whatever is sent next.
        if state.submitted == state.finished || state.closed {
            return Ok(());
        }
        state.cancelled_up_to = state.submitted;
        let start = !state.interrupter;
        state.interrupter = true;
        drop(state);
        canceller.changed.notify_waiters();
        if start {
            tokio::spawn(Arc::clone(canceller).kill_until_done());
        }
        Ok(())
    }
}

/// `KILL QUERY` of the connection. GreptimeDB accepts that and stops nothing: its queries are
/// killed by their process id, `<frontend>/<connection id>`, read from its process list. Only
/// a single match is killed: with several frontends, the same connection id on another one is
/// someone else's query.
async fn cancel_on(
    admin: &mut Admin,
    target: CancelTarget,
) -> std::result::Result<(), mysql_async::Error> {
    let conn = &mut admin.conn;
    match target {
        CancelTarget::Mysql(id) => {
            if let Some(clock) = admin.clock {
                match conn.query_drop(clock.kill(id, Instant::now())).await {
                    // Something in between that reads the `KILL` itself, and knows a number only.
                    Err(mysql_async::Error::Server(e)) if e.code != ER_NO_SUCH_THREAD => {
                        admin.clock = None;
                    }
                    sent => return sent,
                }
            }
            conn.query_drop(format!("KILL QUERY {id}")).await
        }
        CancelTarget::Greptime(id) => {
            let processes: Vec<String> = conn
                .exec(
                    "select id from information_schema.process_list where id like ?",
                    (format!("%/{id}"),),
                )
                .await?;
            if let [process] = processes.as_slice() {
                conn.query_drop(format!("KILL '{}'", process.replace('\'', "''")))
                    .await?;
            }
            Ok(())
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn said(values: &[(&str, &str)]) -> Option<Identity> {
        let owned = |(name, value): &(&str, &str)| (name.to_string(), value.to_string());
        Identity::of(values.iter().map(owned).collect())
    }

    #[test]
    fn a_server_is_known_by_its_number_only_when_it_has_nothing_better() {
        for own in ["server_uuid", "server_uid"] {
            let one = said(&[(own, "a"), ("port", "3306"), ("server_id", "1")]);
            let renumbered = said(&[(own, "a"), ("port", "3306"), ("server_id", "2")]);
            let other = said(&[(own, "b"), ("port", "3306"), ("server_id", "1")]);
            assert_eq!(one, renumbered, "{own}");
            assert_ne!(one, other, "{own}");
        }
        assert_ne!(
            said(&[("port", "3306"), ("server_id", "1")]),
            said(&[("port", "3306"), ("server_id", "2")])
        );
        assert_eq!(said(&[]), None);
    }

    #[test]
    fn a_kill_is_good_for_as_long_as_it_is_waited_for() {
        let at = Instant::now();
        let clock = Clock { said: 1_000, at };
        let kill = clock.kill(7, at + Duration::from_secs(2));
        assert_eq!(
            kill,
            format!("KILL QUERY IF({SERVER_TIME} < 7001000, 7, 0)")
        );
    }
}
