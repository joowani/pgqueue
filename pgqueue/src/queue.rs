//! The Postgres-backed queue: connection, notifications, lifecycle
//! transitions, sweeping, and introspection.

use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::Duration;

use serde::Deserialize;
use serde_json::Value;
use sqlx::postgres::{PgListener, PgPool, PgPoolOptions};
use tokio::sync::{broadcast, mpsc, watch};
use tokio_util::task::AbortOnDropHandle;
use uuid::Uuid;

use crate::Error;
#[cfg(feature = "_test")]
use crate::database::DatabaseEnqueueResult;
use crate::database::{Database, DatabaseConnectOptions, FinalizeMode, leaves_in_doubt};
#[cfg(feature = "_test")]
use crate::job::{EnqueueResult, JobRequest};
use crate::job::{JobFilter, JobRow, JobStatus, MIN_TIMESTAMPTZ, validate_dedupe_key};
use crate::sweeper::Sweeper;
use crate::worker::{WorkerFilter, WorkerInfo};

/// One of a queue's cron schedules, from [`Queue::cron_schedules`].
///
/// Read-only, and `#[non_exhaustive]` so a new column can be reported without a
/// breaking release.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize)]
#[non_exhaustive]
pub struct CronScheduleInfo {
    /// Name of the job the cron runs.
    pub name: String,
    /// The key that identifies the schedule within its queue, as [`Queue::remove_cron_schedule`] takes it.
    pub dedupe_key: String,
    /// The five-field cron expression, evaluated in UTC.
    pub expression: String,
    /// When the scheduler next acts on the cron. This moves on whether or not a run succeeds, or is even queued.
    pub next_run_at: jiff::Timestamp,
    /// When a run of this cron was last recorded as a success, or `None` if none was.
    ///
    /// A run retried with [`Queue::retry_job`] counts if exactly one cron still has the job, expression, payload and
    /// `meta` it runs with. A job of the same name enqueued directly does not. A success goes unrecorded, with a
    /// warning in the log, when another transaction keeps the schedule's row locked and the worker cannot wait.
    pub last_success_at: Option<jiff::Timestamp>,
    /// When the next success is due: the first occurrence after `last_success_at`.
    ///
    /// Counted instead from when the cron was added or got its present expression, if that is later, so neither makes
    /// a cron overdue at once.
    pub next_success_due_at: jiff::Timestamp,
}

/// Current and retained job counts for one queue.
///
/// Read-only, and `#[non_exhaustive]` so a new gauge can be reported without a
/// breaking release.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, sqlx::FromRow)]
#[non_exhaustive]
pub struct QueueCounts {
    /// Jobs ready to run now.
    pub queued: i64,
    /// Jobs currently running or finishing abort cleanup.
    pub running: i64,
    /// Jobs queued for a future execution time.
    pub scheduled: i64,
    /// Retained jobs that reported an error on their last allowed attempt or
    /// one that is never retried
    /// ([`JobErrorKind::Decode`](crate::JobErrorKind::Decode) and
    /// [`JobErrorKind::Extract`](crate::JobErrorKind::Extract)), and jobs a
    /// claim failed because their stored JSON could not be read, which no
    /// handler can run.
    ///
    /// Not every exhausted job: an attempt the [`Sweeper`]
    /// recovers never reports a handler error, so when it was the last one the
    /// row finishes `aborted` with `error = "swept"` and is counted below
    /// instead. Alert on both, or a worker killed mid-attempt on its final try
    /// leaves this gauge flat.
    pub failed: i64,
    /// Retained jobs aborted before completion — by
    /// [`Queue::abort_job`], and by the [`Sweeper`] recovering an attempt that had no attempts
    /// left to retry with.
    pub aborted: i64,
    /// When the oldest job that is ready to run now became ready, or `None`
    /// when nothing is ready. That is its due time, or when it was last put
    /// back in the queue if that was later: a job retried, requeued at a
    /// shutdown or recovered by the [`Sweeper`] without a delay keeps its
    /// original due time, and with it its place in line, but has been waiting
    /// only since it was put back. Its age is the queue's backlog latency: the
    /// counts above cannot tell a busy queue from a stalled one, and this
    /// can — alert on it growing, not on `queued` alone.
    #[sqlx(try_from = "crate::database::OptionalTimestamp")]
    pub oldest_ready_at: Option<jiff::Timestamp>,
}

/// Counters accumulated by this queue handle since start.
///
/// Read-only, and `#[non_exhaustive]` so a new counter can be reported without
/// a breaking release.
#[derive(Debug, Clone, Default, PartialEq, Eq, serde::Serialize)]
#[non_exhaustive]
pub struct QueueStats {
    /// Jobs finished successfully.
    pub complete: u64,
    /// Jobs that reported an error on their last allowed attempt or one that is
    /// never retried, and jobs a claim failed because their stored JSON could
    /// not be read.
    /// Exhausting the attempts by way of the [`Sweeper`] counts
    /// under [`QueueStats::aborted`] instead — see [`QueueCounts::failed`].
    pub failed: u64,
    /// Attempts whose job went back to the queue: those that failed with
    /// attempts left, those given back at a shutdown, those a custom consumer
    /// dropped unfinished, and those the [`Sweeper`] recovered. Jobs run again
    /// with [`Queue::retry_job`] count as well.
    pub retried: u64,
    /// Jobs aborted, including attempts the [`Sweeper`]
    /// recovered with no attempts left.
    pub aborted: u64,
}

/// The counters behind every [`QueueStats`] snapshot, shared by queue handles
/// and workers so the fields and their assembly exist exactly once.
#[derive(Default)]
pub(crate) struct QueueCounters {
    complete: AtomicU64,
    failed: AtomicU64,
    retried: AtomicU64,
    aborted: AtomicU64,
}

impl QueueCounters {
    pub(crate) fn record_complete(&self) {
        self.complete.fetch_add(1, Ordering::Relaxed);
    }

    pub(crate) fn record_failed(&self) {
        self.failed.fetch_add(1, Ordering::Relaxed);
    }

    pub(crate) fn record_retry(&self) {
        self.retried.fetch_add(1, Ordering::Relaxed);
    }

    pub(crate) fn record_abort(&self) {
        self.aborted.fetch_add(1, Ordering::Relaxed);
    }

    /// Counts an attempt that left its row in `status`.
    pub(crate) fn record_outcome(&self, status: JobStatus) {
        match status {
            JobStatus::Queued => self.record_retry(),
            JobStatus::Complete => self.record_complete(),
            JobStatus::Failed => self.record_failed(),
            _ => self.record_abort(),
        }
    }

    pub(crate) fn snapshot(&self) -> QueueStats {
        QueueStats {
            complete: self.complete.load(Ordering::Relaxed),
            failed: self.failed.load(Ordering::Relaxed),
            retried: self.retried.load(Ordering::Relaxed),
            aborted: self.aborted.load(Ordering::Relaxed),
        }
    }
}

/// A job-finished notification from this queue's completion channel.
#[derive(Debug, Clone, Copy, Deserialize)]
pub(crate) struct QueueDoneEvent {
    pub(crate) id: Uuid,
    pub(crate) status: JobStatus,
}

fn parse_done_event(payload: &str) -> Result<QueueDoneEvent, serde_json::Error> {
    if let Some(rest) = payload.strip_prefix(r#"{"id":""#)
        && let Some((id_str, rest)) = rest.split_once(r#"","status":""#)
        && let Some(status_str) = rest.strip_suffix(r#""}"#)
        && let Ok(id) = Uuid::try_parse(id_str)
        && let Ok(status) = status_str.parse::<JobStatus>()
    {
        return Ok(QueueDoneEvent { id, status });
    }
    serde_json::from_str(payload)
}

/// Waiters registered for a single job id: inline for the common single-waiter
/// case to avoid a nested map allocation, upgrading to a map when multiple
/// callers wait on the same deduplicated job so removal stays O(1).
enum DoneWaiters {
    One(u64, mpsc::Sender<QueueDoneEvent>),
    Many(HashMap<u64, mpsc::Sender<QueueDoneEvent>>),
}

impl DoneWaiters {
    fn insert(&mut self, key: u64, sender: mpsc::Sender<QueueDoneEvent>) {
        match self {
            Self::Many(map) => {
                map.insert(key, sender);
            }
            Self::One(existing_key, existing_sender) => {
                let mut map = HashMap::with_capacity(2);
                map.insert(*existing_key, existing_sender.clone());
                map.insert(key, sender);
                *self = Self::Many(map);
            }
        }
    }

    fn remove(&mut self, key: u64) -> bool {
        match self {
            Self::One(existing_key, _) => *existing_key == key,
            Self::Many(map) => {
                map.remove(&key);
                map.is_empty()
            }
        }
    }

    fn notify(&self, event: QueueDoneEvent) {
        match self {
            Self::One(_, sender) => {
                let _ = sender.try_send(event);
            }
            Self::Many(map) => {
                for sender in map.values() {
                    let _ = sender.try_send(event);
                }
            }
        }
    }
}

/// Completion waiters, keyed by the job id each one is waiting for.
///
/// A broadcast channel stood here, and it made every waiter pay for every other
/// waiter's job: each completion woke all of them, and the shared 256-event
/// buffer meant that past a few hundred concurrent waiters essentially every one
/// lost its event to `Lagged` and fell back to polling. Measured on a 12-core
/// host, resolution latency (the gap between the row's `completed_at` and the
/// waiter returning) went 6 ms at 10 waiters, 46 ms at 100, 262 ms at 500 and
/// 1815 ms at 3000 — for a feature whose contract is "results arrive promptly".
/// Raising the buffer moved the cliff without removing it, because the cost was
/// the fan-out itself: O(waiters x completions).
///
/// Keyed delivery makes a completion cost one map lookup and wakes only the
/// waiters that asked for that id. Index by registration as well, so dropping N waiters on the same
/// deduplicated job costs O(N) in total under the shared mutex.
type QueueDoneWaiters = std::sync::Mutex<HashMap<Uuid, DoneWaiters>>;

/// One PostgreSQL listener fanned out to every subscriber on this queue handle.
pub(crate) struct QueueNotifyListener {
    wakeup: broadcast::Sender<()>,
    done: Arc<QueueDoneWaiters>,
    next_done_key: AtomicU64,
    connected: Arc<AtomicBool>,
    health: watch::Sender<Option<String>>,
    /// Whether `task` runs, until its [`ListenerExit`] says otherwise.
    running: Arc<AtomicBool>,
    task: std::sync::Mutex<Option<AbortOnDropHandle<()>>>,
}

/// Reports that a listener's task has ended. While the queue is in use, only the end of the runtime it was started on
/// does that, and the subscribers may well be on another one. They were left to polling for good, under a healthy
/// report.
struct ListenerExit {
    connected: Arc<AtomicBool>,
    running: Arc<AtomicBool>,
    health: watch::Sender<Option<String>>,
}

impl Drop for ListenerExit {
    fn drop(&mut self) {
        self.connected.store(false, Ordering::Release);
        self.health.send_modify(|health| {
            *health = Some("notification listener stopped with the runtime it ran on".to_string());
            // Before the watch is unlocked again, so that the health of a listener started from here on comes after.
            self.running.store(false, Ordering::Release);
        });
    }
}

/// One waiter's registration in [`QueueNotifyListener`]'s completion map.
///
/// Deregisters on drop, so a wait that returns, times out, or is cancelled
/// leaves nothing behind — the map holds exactly the waiters currently waiting.
/// The key distinguishes registrations that share a job id, which is what lets
/// a drop remove precisely its own.
pub(crate) struct QueueDoneSubscription {
    waiters: Arc<QueueDoneWaiters>,
    id: Uuid,
    key: u64,
    receiver: mpsc::Receiver<QueueDoneEvent>,
}

impl QueueDoneSubscription {
    /// The next completion for this subscription's job id. It never ends: this subscription keeps the waiter map alive,
    /// and only its own drop removes its sender from the map, so the channel cannot close. A listener task that dies
    /// leaves it pending, and the waiter's polling fallback carries the wait.
    pub(crate) async fn recv(&mut self) -> QueueDoneEvent {
        match self.receiver.recv().await {
            Some(event) => event,
            None => std::future::pending().await,
        }
    }

    /// A completion already delivered, without waiting for one.
    pub(crate) fn try_recv(&mut self) -> Option<QueueDoneEvent> {
        self.receiver.try_recv().ok()
    }
}

impl Drop for QueueDoneSubscription {
    fn drop(&mut self) {
        let mut waiters = self.waiters.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
        if let std::collections::hash_map::Entry::Occupied(mut entry) = waiters.entry(self.id)
            && entry.get_mut().remove(self.key)
        {
            entry.remove();
        }
    }
}

/// Reconnect delay bounds for the notification listener. The delay starts low
/// so a momentary blip (a terminated backend, a restart) is healed almost
/// immediately, doubles on every failed attempt so a long outage settles at
/// one connection attempt — and one warn — per cap interval instead of two per
/// second, and resets once a subscription is re-established. The cap costs
/// only push latency: while the listener is down, worker wakeups are carried
/// by `poll_interval` and result waits by [`crate::JobHandle::wait`]'s polling
/// fallback, both of which cover a gap of any length.
///
/// These bounds govern the loop, not the observed cadence, and for the outages
/// that matter most they are not what an operator will measure. sqlx retries
/// a refused connection *inside* `acquire` — `ConnectionRefused`,
/// `53300 too_many_connections` and `57P03 cannot_connect_now` are all treated
/// as transient — so a server that is down, saturated or still starting up
/// spends the pool's 30-second `acquire_timeout` before this loop sees a single
/// failure. Measured against a stopped server, successive warnings arrived
/// ~30s apart rather than at this 5s cap. The delays below dominate only for
/// errors sqlx surfaces immediately, such as a revoked `CONNECT`. Recovery is
/// correspondingly quicker than a strict backoff would give: sqlx's inner retry
/// picks the server up within a second or two of it answering again.
const LISTENER_RECONNECT_INITIAL_DELAY: Duration = Duration::from_millis(500);
const LISTENER_RECONNECT_MAX_DELAY: Duration = Duration::from_secs(5);

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct ListenerReconnect {
    pub(crate) initial: Duration,
    pub(crate) max: Duration,
}

impl Default for ListenerReconnect {
    fn default() -> Self {
        Self { initial: LISTENER_RECONNECT_INITIAL_DELAY, max: LISTENER_RECONNECT_MAX_DELAY }
    }
}

/// How the notification listener proves that a session with nothing to say is still there.
///
/// A `LISTEN` session that receives nothing sends nothing, and sqlx sets no TCP keepalive, so a connection a NAT or
/// load balancer silently dropped for idleness — about six minutes behind an AWS NLB — read as a quiet channel for as
/// long as the process ran: every wakeup and completion event lost, workers and waits carried by their polling
/// fallbacks, and [`QueueNotifyListener::subscribe_health`] still reporting a healthy subscription. After `idle`
/// without a message the listener runs a trivial statement on the session, which also keeps a middlebox's idle timer
/// from expiring, and a session that does not answer it within `timeout` is replaced.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct ListenerProbe {
    pub(crate) idle: Duration,
    pub(crate) timeout: Duration,
}

impl Default for ListenerProbe {
    fn default() -> Self {
        Self { idle: Duration::from_secs(60), timeout: Duration::from_secs(10) }
    }
}

/// A listener's pool, kept outside the query pool. SQLx's asynchronous UNLISTEN cleanup can retain a silent socket,
/// so allow one replacement while cleanup finishes. Reuse this pool across attempts to bound those retained sockets;
/// if both slots are stuck, polling covers notifications until a slot becomes available again.
fn listener_pool(options: &sqlx::postgres::PgConnectOptions) -> PgPool {
    PgPoolOptions::new().max_connections(2).connect_lazy_with(options.clone())
}

async fn connect_notify_listener(
    pool: &PgPool,
    queries: &PgPool,
    notify_channel: &str,
    done_channel: &str,
    timeout: Duration,
) -> Result<PgListener, sqlx::Error> {
    // An application that rotates its credentials gives them to the pool it knows.
    pool.set_connect_options((*queries.connect_options()).clone());
    let mut listener = PgListener::connect_with(pool).await?;
    // Pool acquisition has its own deadline, but LISTEN runs after it. A connection lost during subscription must
    // reach the reconnect loop too, instead of waiting forever before the idle-session probe can start.
    tokio::time::timeout(timeout, listener.listen_all([notify_channel, done_channel])).await.map_err(|_| {
        sqlx::Error::Io(std::io::Error::new(
            std::io::ErrorKind::TimedOut,
            "notification listener subscription timed out",
        ))
    })??;
    listener.eager_reconnect(false);
    Ok(listener)
}

impl QueueNotifyListener {
    pub(crate) fn new() -> Self {
        Self {
            wakeup: broadcast::Sender::new(16),
            done: Arc::default(),
            next_done_key: AtomicU64::new(0),
            connected: Arc::default(),
            health: watch::Sender::new(None),
            running: Arc::default(),
            task: std::sync::Mutex::new(None),
        }
    }

    /// Starts the listener on the current runtime, unless it runs already. [`Database::notify_listener`] asks for that
    /// each time the listener is needed, so one that ended with its runtime comes back.
    ///
    /// Never fails: a listener that cannot connect yet starts disconnected and
    /// heals through the same reconnect loop that covers a listener lost later.
    /// Starting it any other way would make a momentary refusal — the dedicated
    /// LISTEN connection lives outside the query pool, so it can be refused
    /// while the pool is perfectly usable — permanent for this queue handle.
    pub(crate) fn ensure_running(&self, database: &Database) {
        if self.running.load(Ordering::Acquire) {
            return;
        }
        let mut task = self.task.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
        if self.running.swap(true, Ordering::AcqRel) {
            return;
        }
        // Made before the task, whose runtime may drop it without ever polling it.
        let exit = ListenerExit {
            connected: Arc::clone(&self.connected),
            running: Arc::clone(&self.running),
            health: self.health.clone(),
        };
        // LISTEN is held for this queue handle's lifetime. Keep it outside the
        // query pool so independently constructed queues cannot reserve every
        // slot of a shared pool. Lazy so construction cannot fail on a refused
        // connection.
        let queries = database.pool().clone();
        let pool = listener_pool(&queries.connect_options());
        let probe = database.listener_probe();
        let reconnect = database.listener_reconnect();
        let notify_channel = database.notify_channel().to_string();
        let done_channel = database.done_channel().to_string();

        let queue_name = database.name().to_string();
        let wakeup_tx = self.wakeup.clone();
        let done_tx = Arc::clone(&self.done);
        let connected_flag = Arc::clone(&self.connected);
        let health_tx = self.health.clone();
        *task = Some(AbortOnDropHandle::new(tokio::spawn(async move {
            let _exit = exit;
            let connect = || connect_notify_listener(&pool, &queries, &notify_channel, &done_channel, probe.timeout);
            // `None` sends the loop straight to its reconnect arm, so the
            // first subscription and every later one share one code path.
            let mut listener = match connect().await {
                Ok(listener) => {
                    connected_flag.store(true, Ordering::Release);
                    // Says so only of a listener that was started again.
                    health_tx.send_if_modified(|error| error.take().is_some());
                    // As after a reconnect: a job enqueued before the subscription notified nobody, so a fetcher that
                    // polled just before it would leave the job until its next poll.
                    let _ = wakeup_tx.send(());
                    Some(listener)
                }
                Err(error) => {
                    health_tx.send_replace(Some(error.to_string()));
                    tracing::warn!(
                        queue = %queue_name, %error,
                        "notification listener unavailable at start; retrying in the background"
                    );
                    None
                }
            };
            let mut reconnect_delay = reconnect.initial;
            loop {
                // Every lost session ends up here for a fresh subscription, one that merely disconnected included.
                // Polling covers the notifications lost while it is rebuilt.
                let Some(active_listener) = listener.as_mut() else {
                    tokio::time::sleep(reconnect_delay).await;
                    match connect().await {
                        Ok(reconnected) => {
                            reconnect_delay = reconnect.initial;
                            listener = Some(reconnected);
                            connected_flag.store(true, Ordering::Release);
                            health_tx.send_replace(None);
                            let _ = wakeup_tx.send(());
                        }
                        Err(error) => {
                            reconnect_delay = (reconnect_delay * 2).min(reconnect.max);
                            health_tx.send_replace(Some(error.to_string()));
                            tracing::warn!(
                                queue = %queue_name,
                                %error,
                                "notification listener reconnect failed"
                            );
                        }
                    }
                    continue;
                };
                // Bounded by the probe interval; sqlx's reads are cancel-safe, so a wait cut short loses nothing.
                let Ok(received) = tokio::time::timeout(probe.idle, active_listener.try_recv()).await else {
                    let probed =
                        tokio::time::timeout(probe.timeout, sqlx::query("SELECT 1").execute(&mut *active_listener))
                            .await;
                    let error = match probed {
                        // Alive. Notifications that arrived meanwhile are buffered for the next `try_recv`.
                        Ok(Ok(_)) => continue,
                        Ok(Err(error)) => error.to_string(),
                        Err(_) => "notification listener stopped answering".to_string(),
                    };
                    connected_flag.store(false, Ordering::Release);
                    health_tx.send_replace(Some(error.clone()));
                    listener.take();
                    // UNLISTEN cleanup may keep the silent socket. The pool has one spare slot for replacement;
                    // further failures wait for capacity instead of accumulating connections in fresh pools.
                    tracing::warn!(
                        queue = %queue_name,
                        %error,
                        "notification listener stopped answering; reconnecting"
                    );
                    continue;
                };
                match received {
                    Ok(Some(notification)) => {
                        if notification.channel() == done_channel {
                            match parse_done_event(notification.payload()) {
                                Ok(event) => {
                                    // Only the waiters on this id, and never
                                    // blocking on a slow one: the capacity-1
                                    // channel already holds a completion for
                                    // that waiter, and a second event for one
                                    // job says nothing new. `try_send` is
                                    // non-blocking and never re-enters this map.
                                    if let Some(registrations) =
                                        done_tx.lock().unwrap_or_else(|poisoned| poisoned.into_inner()).get(&event.id)
                                    {
                                        registrations.notify(event);
                                    }
                                }
                                Err(error) => tracing::warn!(
                                    queue = %queue_name,
                                    %error,
                                    "malformed done notification"
                                ),
                            }
                        } else {
                            // Only the enqueue channel wakes fetchers. A completion never makes a row claimable, so
                            // waking on one had every idle worker on the queue run a claim to find nothing, per awaited
                            // completion.
                            let _ = wakeup_tx.send(());
                        }
                    }
                    Ok(None) => {
                        connected_flag.store(false, Ordering::Release);
                        health_tx.send_replace(Some("notification listener disconnected".to_string()));
                        listener.take();
                        tracing::warn!(
                            queue = %queue_name,
                            "notification listener disconnected"
                        );
                    }
                    Err(error) => {
                        connected_flag.store(false, Ordering::Release);
                        health_tx.send_replace(Some(error.to_string()));
                        listener.take();
                        tracing::warn!(queue = %queue_name, %error, "notification listener error");
                    }
                }
            }
        })));
    }

    pub(crate) fn is_connected(&self) -> bool {
        self.connected.load(Ordering::Acquire)
    }

    pub(crate) fn subscribe_wakeup(&self) -> broadcast::Receiver<()> {
        self.wakeup.subscribe()
    }

    /// Registers interest in one job's completion. Callers must register before
    /// their first status read, so a finish landing in between cannot be missed.
    pub(crate) fn subscribe_done(&self, id: Uuid) -> QueueDoneSubscription {
        let (sender, receiver) = mpsc::channel(1);
        let key = self.next_done_key.fetch_add(1, Ordering::Relaxed);
        let mut waiters = self.done.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
        match waiters.entry(id) {
            std::collections::hash_map::Entry::Vacant(slot) => {
                slot.insert(DoneWaiters::One(key, sender));
            }
            std::collections::hash_map::Entry::Occupied(mut slot) => {
                slot.get_mut().insert(key, sender);
            }
        }
        drop(waiters);
        QueueDoneSubscription { waiters: Arc::clone(&self.done), id, key, receiver }
    }

    pub(crate) fn subscribe_health(&self) -> watch::Receiver<Option<String>> {
        self.health.subscribe()
    }
}

/// A handle to one named queue in the fixed `pgqueue` Postgres schema.
///
/// Cheap to clone (internally an `Arc`); clones share the connection pool and
/// stat counters. Obtain one with [`Queue::connect`] or [`Queue::builder`].
///
/// Connections must reach PostgreSQL directly or through a proxy in session
/// pooling mode. PGQueue uses a dedicated `LISTEN` session for wakeups and a
/// session-scoped advisory lock for sweeper leadership. PgBouncer transaction
/// and statement pooling do not preserve those guarantees and are unsupported.
///
/// A call fails once the database has sent nothing for a minute, or for an hour
/// in the case of [`Queue::purge_queued_jobs`]. [`Queue::enqueue_batch`] allows
/// another second for each dedupe key, and for every 256 KiB it sends.
/// [`Queue::connect`] allows a minute more than its
/// [`QueueBuilder::migration_lock_timeout`], and sets no limit on a migration.
/// [`Queue::enqueue_in`] and [`Queue::enqueue_batch_in`] run on your connection
/// and have no limit. For a shorter limit, put `tokio::time::timeout` around the
/// call.
///
/// Two kinds of calls can go on for longer. One that needs a lock another
/// transaction holds waits until it gets the lock, or until a timeout of the
/// session's own, such as `lock_timeout`, runs out. One that waits for a job to
/// finish, such as [`Queue::enqueue_and_wait`] or
/// [`JobHandle::wait`](crate::JobHandle::wait), keeps asking until its own
/// timeout.
#[derive(Clone)]
pub struct Queue {
    database: Arc<Database>,
}

/// Low-level consumer bound to one worker identity.
///
/// Most applications should use [`crate::Worker`]. This capability-oriented
/// API exists for custom consumers that need to run the queue protocol
/// themselves without passing forgeable row snapshots back to [`Queue`]. A
/// custom consumer must call [`Consumer::heartbeat`] before dequeueing and keep
/// that lease alive while attempts run. Without a live lease, an attempt becomes
/// sweepable a sweep grace past the lease's expiry — a timeout, however long,
/// buys no slack against that, since the two recovery triggers are independent.
///
/// The identity is one *incarnation*, not a stable name — see
/// [`Queue::consumer`] for the lifecycle rule and what reusing an id across
/// restarts does to crash recovery.
///
/// Aborts and timeouts are the consumer's own to observe: nothing here runs
/// the [`crate::Worker`]'s abort-polling loop, so a user abort or a sweeper
/// recovery that lands mid-attempt surfaces as a *refused transition* when the
/// attempt is finalized. The protocol is: [`Attempt::retry`] a failed attempt
/// (a sweeper recovery request becomes that retry); when `retry` answers
/// `false` or the attempt is not retryable, [`Attempt::finish`]; when a finish
/// as complete or failed answers `false`, acknowledge the abort by finishing
/// as aborted. A long-running handler that should *react* to aborts before it
/// ends must poll [`Queue::fetch_job`] itself — the row's `aborting` status,
/// `attempts` and `worker_id` are exactly what the worker's own poll reads.
///
/// Nothing here cancels an attempt at its timeout either, but the sweeper still
/// applies the timeout under a live lease. An attempt held past the job's
/// `timeout_ms` plus the sweep grace is marked `aborting`, which a later finish
/// still accepts. Once a further sweep grace has passed, a final attempt with
/// no dedupe key is finished as aborted, after which the consumer's finish
/// answers `false` and its result is lost; any other stays `aborting`, holding
/// its dedupe key, until the consumer settles it. Give a job that a consumer
/// may hold for long a timeout to match, or none (`timeout_ms = 0`).
#[derive(Clone)]
pub struct Consumer {
    queue: Queue,
    worker_id: Uuid,
}

/// One dequeued attempt owned by a [`Consumer`].
///
/// An attempt settles once [`Attempt::finish`] or [`Attempt::retry`] answers
/// `Ok(true)`, or once a finish as aborted is refused and no earlier call was
/// left unanswered. Dropping one that never settled hands it to a background recovery
/// task rather than abandoning it: the consumer's own task may have panicked
/// or been cancelled while its heartbeat loop runs on, and a heartbeat is
/// precisely the assertion that every claimed attempt is still being worked,
/// so nothing else would ever reclaim an untimed one, nor a timed one beyond
/// what the sweeper does at its timeout (see [`Consumer`]). The recovery requeues
/// the attempt (spending it, with the job's own retry delay) or, when no
/// attempts remain or an abort landed meanwhile, finishes it aborted; every
/// transition is guarded, so a row that already moved on is left alone. It runs
/// on the Tokio runtime the attempt is dropped in. If there is none, or it ends
/// first, the recovery moves on to the one the attempt was dequeued in, and then
/// to the one the queue was connected in.
/// Settling explicitly remains the contract — the drop path is the net under
/// it, not a way to finish work.
/// Tracks statuses an attempt's unanswered transitions may have left on its row.
#[derive(Default)]
struct AttemptDoubt {
    unanswered: std::collections::HashSet<JobStatus>,
    in_flight: usize,
}

#[must_use = "an unsettled attempt is requeued by a background recovery task when dropped"]
pub struct Attempt {
    queue: Queue,
    row: JobRow,
    runtime: Option<tokio::runtime::Handle>,
    settled: std::sync::atomic::AtomicBool,
    /// Statuses that unanswered transitions may have left the row in, plus in-flight transition count.
    doubt: std::sync::Mutex<AttemptDoubt>,
}

/// Puts `status` back in doubt when a transition to it ends without an answer (e.g. dropped mid-flight).
struct UnansweredTransition<'a> {
    attempt: &'a Attempt,
    status: JobStatus,
    finished: bool,
}

impl Drop for UnansweredTransition<'_> {
    fn drop(&mut self) {
        if !self.finished {
            let mut doubt = self.attempt.doubt();
            doubt.in_flight -= 1;
            doubt.unanswered.insert(self.status);
        }
    }
}

impl Consumer {
    /// The worker identity written onto dequeued attempts and heartbeats.
    pub fn worker_id(&self) -> Uuid {
        self.worker_id
    }

    /// Dequeues up to `limit` due jobs and returns guarded attempt capabilities.
    ///
    /// A live, accepting lease is required: call [`Consumer::heartbeat`] first
    /// and refresh it until every returned attempt has been finished or
    /// retried. Without one this claims nothing and returns an empty vector,
    /// because the sweeper would otherwise treat the claim as abandoned and
    /// hand the job to another consumer while it is still running.
    ///
    /// Claims are taken with `FOR UPDATE SKIP LOCKED`, so concurrent consumers
    /// never wait on each other: a dequeue either claims rows or reports none.
    /// Table locks can still block the claim. Dequeue limits each lock wait to
    /// two seconds or the session's shorter timeout and returns a database error on timeout.
    pub async fn dequeue(&self, limit: i64) -> Result<Vec<Attempt>, Error> {
        let runtime = tokio::runtime::Handle::try_current().ok();
        Ok(self
            .queue
            .database
            .dequeue_consumer(limit, self.worker_id)
            .await?
            .into_iter()
            .map(|row| Attempt {
                queue: self.queue.clone(),
                row,
                runtime: runtime.clone(),
                settled: std::sync::atomic::AtomicBool::new(false),
                doubt: std::sync::Mutex::new(AttemptDoubt::default()),
            })
            .collect())
    }

    /// Upserts this consumer's worker lease and introspection metadata. Custom
    /// consumers must refresh it before `ttl` elapses while attempts are live.
    ///
    /// Renewing the lease asserts that every attempt claimed under this
    /// `worker_id` is still running in this process. That assertion is the
    /// whole reason recovery leaves a live lease's attempts alone, so it must
    /// be true: heartbeat an id only while this incarnation owns its claims —
    /// never a predecessor's id (see [`Queue::consumer`]).
    ///
    /// `ttl` must be greater than zero. A zero one writes a lease that has
    /// already expired by the time any later transaction reads it, and
    /// [`Consumer::dequeue`] requires a live lease — so every subsequent claim
    /// would come back empty, indistinguishable from an empty queue.
    ///
    /// `stats` and `metadata` must not nest containers more than 127 levels or
    /// serialize beyond 1 MiB. `serde_json` stops deserializing at 128, so a
    /// deeper document could not be read back.
    ///
    /// Neither may contain a NUL, which `jsonb` cannot store at all. Both are
    /// refused as [`Error::Config`], because a heartbeat loop is expected to
    /// retry a transient error and neither of these ever becomes storable: it
    /// would spin without renewing the lease until the sweeper reclaimed every
    /// attempt the caller has claimed.
    pub async fn heartbeat(&self, stats: Value, metadata: Option<Value>, ttl: Duration) -> Result<(), Error> {
        crate::job::validate_nonzero_duration("worker lease TTL", ttl)?;
        self.queue
            .database
            .write_worker_info(self.worker_id, stats, metadata, ttl, crate::database::LeaseIntake::Reopen)
            .await
    }
}

impl Attempt {
    /// The immutable job row snapshot returned by dequeue.
    pub fn job(&self) -> &JobRow {
        &self.row
    }

    fn doubt(&self) -> std::sync::MutexGuard<'_, AttemptDoubt> {
        self.doubt.lock().unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    /// Makes one try at a transition to `status`, and tells it whether an earlier one went unanswered, so that it can
    /// recognize its own outcome (see [`Database::recorded_before`]). Claims any pending doubt for `status` up front so
    /// concurrent retries cannot both recognize the same recorded outcome.
    async fn transition(
        &self,
        status: JobStatus,
        settle_on_refusal: bool,
        attempt: impl AsyncFnOnce(FinalizeMode) -> Result<bool, Error>,
    ) -> Result<bool, Error> {
        let in_doubt = {
            let mut doubt = self.doubt();
            doubt.in_flight += 1;
            doubt.unanswered.remove(&status)
        };
        let mut transition = UnansweredTransition { attempt: self, status, finished: false };
        let outcome = attempt(FinalizeMode::Consumer { in_doubt }).await;
        let mut doubt = self.doubt();
        transition.finished = true;
        doubt.in_flight -= 1;
        match &outcome {
            Ok(true) => {
                doubt.unanswered.clear();
                self.settled.store(true, std::sync::atomic::Ordering::Release);
            }
            Ok(false) => {
                // A refused abort settles the attempt only when no other transition is in doubt or still in flight.
                if settle_on_refusal && doubt.unanswered.is_empty() && doubt.in_flight == 0 {
                    self.settled.store(true, std::sync::atomic::Ordering::Release);
                }
            }
            Err(error) => {
                if in_doubt || leaves_in_doubt(error) {
                    doubt.unanswered.insert(status);
                }
            }
        }
        outcome
    }

    /// Moves this attempt to a terminal state if it still owns the row.
    ///
    /// The capability is borrowed so callers can retry after a transient
    /// infrastructure error or apply a fallback after a refused transition.
    /// A try that failed, or was dropped, before the database answered may
    /// have been recorded. The same call then answers `true`.
    pub async fn finish(&self, status: JobStatus, result: Option<Value>, error: Option<&str>) -> Result<bool, Error> {
        let database = &self.queue.database;
        // A refused abort settles it too when no earlier transition is in doubt or in flight: finishing as aborted
        // accepts every row this attempt still owns, so the refusal means the row has moved on.
        self.transition(status, status == JobStatus::Aborted, async |mode| {
            database.finish(&self.row, status, result.as_ref(), error, mode).await
        })
        .await
    }

    /// Requeues this failed attempt if it still owns the row and may retry.
    ///
    /// An attempt the sweeper marked for stuck-job recovery mid-flight is
    /// requeued the same way — the recovery request becomes this retry, with
    /// this error — so a consumer needs no separate transition for it. A
    /// *user* abort is never resurrected: `retry` refuses it, and the
    /// acknowledgment is [`Attempt::finish`] as aborted.
    ///
    /// The capability is borrowed so callers can retry after a transient
    /// infrastructure error, as with [`Attempt::finish`], finish an exhausted
    /// final attempt as failed, or acknowledge an abort that landed mid-attempt
    /// by finishing as aborted.
    pub async fn retry(&self, error: &str) -> Result<bool, Error> {
        let database = &self.queue.database;
        self.transition(JobStatus::Queued, false, async |mode| database.retry(&self.row, error, mode).await).await
    }
}

impl Drop for Attempt {
    fn drop(&mut self) {
        // Only a transition this capability *made* settles it, or a refused
        // abort with no earlier transition in doubt, which only a row that
        // moved on refuses. Any other refused one —
        // `Ok(false)` — deliberately does not: the refusal may mean the row is
        // an abort awaiting acknowledgment or an exhausted final attempt, and
        // if the caller drops instead of following the documented protocol,
        // the recovery task resolves it — its transitions carry the same
        // guards every write here does, so a row that genuinely moved on to
        // another attempt or a terminal state is a no-op.
        if !self.settled.load(std::sync::atomic::Ordering::Acquire) {
            let in_doubt = self.doubt().unanswered.iter().copied().collect();
            self.queue.database.spawn_dropped_attempt_recovery(&self.row, in_doubt, self.runtime.clone());
        }
    }
}

impl std::fmt::Debug for Consumer {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Consumer").field("queue", &self.queue.name()).field("worker_id", &self.worker_id).finish()
    }
}

impl std::fmt::Debug for Attempt {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Attempt")
            .field("id", &self.row.id)
            .field("attempts", &self.row.attempts)
            .field("worker_id", &self.row.worker_id)
            .finish_non_exhaustive()
    }
}

/// Configures and connects a [`Queue`].
#[must_use = "a QueueBuilder does nothing until connected"]
pub struct QueueBuilder {
    url: String,
    pool: Option<PgPool>,
    name: String,
    max_connections: u32,
    min_connections: u32,
    priorities: (i16, i16),
    sweep_grace: Duration,
    sweep_batch_size: u32,
    migration_lock_timeout: Duration,
    schema_owner: Option<String>,
    notify_throttle: Option<Duration>,
}

impl QueueBuilder {
    /// Queue name; jobs are namespaced within the `pgqueue` schema. Names must be
    /// non-empty, at most 255 bytes, contain no control characters, and not be
    /// the dot segments `.` or `..`.
    /// Default `"default"`.
    pub fn name(mut self, name: impl Into<String>) -> Self {
        self.name = name.into();
        self
    }

    /// Use an existing pool instead of connecting from the URL. A lazily
    /// started notification listener opens one additional connection, plus one
    /// replacement if cleanup stalls, without occupying a slot in this pool.
    /// Each worker also opens one connection for the lease it
    /// renews and, if this pool fails it while it shuts down, up to two to give
    /// back its unfinished jobs (see [`QueueBuilder::connections`]). All of them
    /// are opened from the pool's connect options, without its `after_connect`
    /// hook. So the role in those options needs the privileges itself: where the
    /// hook grants them, as with `SET ROLE`, a worker does both through this pool
    /// instead.
    ///
    /// Size the pool as [`QueueBuilder::connections`] advises. It must connect
    /// directly to PostgreSQL or through a session-mode proxy. Transaction and
    /// statement pooling are unsupported because the listener and sweeper
    /// leadership lock depend on PostgreSQL session state.
    /// PgBouncer also refuses a startup parameter that sqlx sends by default, so
    /// build such a pool from options with `extra_float_digits(None)`, as a
    /// queue connected from a URL does.
    ///
    /// A failover can leave idle connections that never answer again. sqlx tests
    /// an idle connection before handing it out, but waits for the answer until
    /// the pool's `acquire_timeout` (30 seconds by default) runs out. The queue
    /// gives up on such a connection after a second and opens another. For your
    /// own queries on the pool to do the same, build it with
    /// `test_before_acquire(false)` and a `before_acquire` hook that pings the
    /// connection under a timeout and returns `Ok(false)` if it runs out.
    /// Without that hook, `test_before_acquire(false)` leaves the connections
    /// untested, and a call on one that never answers fails after a minute.
    ///
    /// If you give up on a query of your own, as at a timeout, its connection
    /// keeps its place in the pool until the server has answered. sqlx sets no
    /// limit to that wait, so after a failover the queue can be left without a
    /// connection until the operating system gives up on the silent ones, often a
    /// quarter of an hour later. An `after_release` hook that pings the connection
    /// under a timeout, and returns `Ok(false)` if it runs out, frees the place
    /// sooner. Do not make that timeout too short, because the server goes on with
    /// a query whose connection is closed. In the pool that the queue makes
    /// itself, it is a minute.
    pub fn pool(mut self, pool: PgPool) -> Self {
        self.pool = Some(pool);
        self
    }

    /// Pool sizing (ignored when [`QueueBuilder::pool`] is used). Defaults:
    /// 2..=10. Connections outside this pool count against the server's own
    /// `max_connections` too, so a process running one worker normally peaks at
    /// `max + 4`: a lazily started notification listener and one replacement
    /// while a silent listener's cleanup finishes; while this process
    /// holds sweep leadership, the connection carrying the session-scoped
    /// advisory lock, which is taken from the pool and then detached, freeing
    /// the pool slot but not the server's; and, per worker, the connection it
    /// renews its liveness lease on, kept apart so that neither a saturated pool
    /// nor a pooled connection gone dead while idle can hold a heartbeat until
    /// the lease lapses. A worker refused that one renews through the pool.
    /// If the pool's connections fail a worker while it shuts down, as after a
    /// failover, it opens up to two more to give back its unfinished jobs.
    ///
    /// Give a worker a `max` of at least two. With one, a statement that gets no
    /// answer holds up everything else the worker does for up to a minute. And
    /// leave room between `min` and `max`: after an outage, sqlx can take five
    /// minutes to give up on each connection it was opening to keep `min` of
    /// them, and until then these count toward `max`.
    ///
    /// Sizing this past what the server will grant fails late and opaquely.
    /// PostgreSQL answers a refused connection with `53300 too_many_connections`,
    /// which sqlx classifies as transient and retries for the pool's whole
    /// 30-second acquire timeout before giving up — so exhausting a role's
    /// `CONNECTION LIMIT` (or the server's `max_connections`) makes
    /// [`QueueBuilder::connect`] block for that long and then return
    /// `Error::Db(sqlx::Error::PoolTimedOut)`, which names neither the role nor
    /// the limit. Size `max + 3` per process, plus three per worker, against the
    /// limit rather than diagnosing it from that error.
    pub fn connections(mut self, min: u32, max: u32) -> Self {
        self.min_connections = min;
        self.max_connections = max;
        self
    }

    /// Restrict dequeues from this handle to a priority range (inclusive).
    /// Default: all priorities.
    pub fn priorities(mut self, low: i16, high: i16) -> Self {
        self.priorities = (low, high);
        self
    }

    /// How long the sweeper waits past each recovery trigger before declaring
    /// an attempt stuck, giving its worker a window to finalize normally.
    /// Default 5s.
    ///
    /// It applies to both triggers: past a job's `timeout`, and past the expiry
    /// of the `pgqueue.workers` lease that covers the attempt. The second is
    /// what absorbs a heartbeat that stalled without the worker dying, so raise
    /// this on deployments where a lock wait, a database outage or a GC pause can
    /// outlast a worker's lease TTL — three
    /// [`WorkerTimers::worker_info`](crate::WorkerTimers::worker_info)
    /// intervals — otherwise a still-running attempt is cancelled and re-run.
    /// Expired worker leases are purged only once they have been expired for
    /// *twice* this long, and that purge is what answers the owner-gone
    /// question below.
    ///
    /// It sizes the cooperative abort window too. The sweeper marks a stuck
    /// attempt `aborting` and then leaves its owner one more grace to notice and
    /// end the attempt itself before taking the row away; only an owner whose
    /// lease row is *gone* — purged after twice this long, or never written — is
    /// treated as gone rather than merely stalled. So this is the single knob
    /// for how much unresponsiveness a still-running attempt survives.
    ///
    /// Must be non-zero: zero leaves no cushion at all, so connecting rejects it.
    pub fn sweep_grace(mut self, grace: Duration) -> Self {
        self.sweep_grace = grace;
        self
    }

    /// Maximum rows handled by one bounded sweeper operation. Default 500.
    pub fn sweep_batch_size(mut self, size: u32) -> Self {
        self.sweep_batch_size = size;
        self
    }

    /// Rate-limits the wakeup notifications this handle's enqueues emit to
    /// one per `window`. Default: none, every due enqueue notifies.
    ///
    /// Every `NOTIFY` is a cluster-wide serialization point: PostgreSQL
    /// commits notifying transactions one at a time, holding one lock through
    /// each commit's WAL flush, so a fleet of producers enqueueing at speed
    /// degrades to one durable commit at a time however many connections it
    /// has. A throttle caps how many of those commits this process asks for.
    ///
    /// What it costs is wakeup latency, not delivery: a job enqueued inside a
    /// window after a worker went idle is claimed at that worker's next
    /// [`WorkerBuilder::poll_interval`](crate::WorkerBuilder::poll_interval)
    /// rather than at once. Workers that are busy are unaffected, because a
    /// fetcher with work re-polls on its own. So this suits bulk producers,
    /// and [`Queue::enqueue_batch`] — one notification per batch — usually
    /// suits them better still. The throttle is per handle: it counts this
    /// process's enqueues, not the queue's, reserves the window's one slot
    /// while an enqueue is in flight so concurrent callers agree on a single
    /// notifying commit, and releases the slot when a deduplicated or failed
    /// enqueue finishes without inserting. An enqueue inside your own
    /// transaction ([`Queue::enqueue_in`], [`Queue::enqueue_batch_in`]) spends
    /// the slot when it inserts, but its notification goes out only when that
    /// transaction commits. If it rolls back or commits late, this handle's
    /// other enqueues in the window have already gone without one, and their
    /// jobs wait for a poll as above. A throttled handle also decides on
    /// its own clock whether a scheduled row is due, so a row due within a
    /// clock skew of now may wake nobody; without a throttle that decision is
    /// the server's. Zero disables it.
    pub fn notify_throttle(mut self, window: Duration) -> Self {
        self.notify_throttle = Some(window);
        self
    }

    /// The total time schema initialization may spend waiting for PostgreSQL
    /// locks. Default 30 seconds. Connecting with a current migration history
    /// does not take the migrator's advisory lock. The previous session setting
    /// is restored before a caller-supplied pool connection is returned.
    ///
    /// A migration that alters an existing table needs it exclusively, if only
    /// for a moment, and while that request waits PostgreSQL holds every other
    /// session's use of the table behind it — claims, enqueues and finishes of
    /// any worker still running. So pending migrations are applied in attempts
    /// that each wait a limited time for any one lock before giving way and
    /// trying again: a long transaction on the table, such as a `pg_dump` or an
    /// open caller transaction, delays the rest of the fleet by an attempt at a
    /// time rather than for this whole budget. If the table never comes free
    /// within it, connecting fails with [`Error::Migration`]; apply the migration,
    /// for example with `pgqueue-migrate`, outside whatever holds the table.
    ///
    /// An attempt waits half a second longer than the server's
    /// `deadlock_timeout`, and at least a second: 1.5 seconds at PostgreSQL's
    /// default. A routine autovacuum of the table holds it too, and PostgreSQL
    /// cancels one in a waiting migration's favor only from the deadlock check
    /// it runs `deadlock_timeout` into the wait, so a shorter attempt would wait
    /// out the autovacuum instead of displacing it. An anti-wraparound
    /// autovacuum is never cancelled. A server configured with a long
    /// `deadlock_timeout` stalls the fleet for correspondingly longer per attempt.
    pub fn migration_lock_timeout(mut self, timeout: Duration) -> Self {
        self.migration_lock_timeout = timeout;
        self
    }

    /// Trusts `role` to own the `pgqueue` schema. Default: none.
    ///
    /// Whoever owns the schema can run code with the rights of every role that
    /// uses the queue, and any role that can create schemas in the database can
    /// create this one first. So connecting fails with [`Error::Config`] unless
    /// the schema belongs to the role that connects, the database's owner, or a
    /// superuser. If another role migrates the schema for your application, name
    /// that role here. `pgqueue-migrate` reads it from `PGQUEUE_SCHEMA_OWNER`,
    /// which it needs only when it connects as a member of the owner.
    pub fn schema_owner(mut self, role: impl Into<String>) -> Self {
        self.schema_owner = Some(role.into());
        self
    }

    /// Connects, verifies the server is PostgreSQL 18+, and applies missing
    /// PGQueue migrations.
    ///
    /// A current migration history is checked without DDL or the migrator's
    /// advisory lock, which only needs `SELECT` on `pgqueue.migrations`. Applying
    /// a migration needs the role that owns the `pgqueue` schema and its tables,
    /// or a member of it: `CREATE` on that schema, or `CREATE` on the database
    /// while it does not exist yet, plus ownership of what the migrations alter.
    /// A migration a role without it cannot apply fails rather than being
    /// recorded half done. A deployment with a restricted application role can
    /// run the published `pgqueue-migrate` command before starting the
    /// application, with the schema owner's connection URL in `DATABASE_URL`.
    /// Migration history does not detect or repair tables, indexes, or other
    /// objects changed manually after a migration ran.
    ///
    /// A schema that belongs to a role the queue does not trust is refused; see
    /// [`QueueBuilder::schema_owner`].
    ///
    /// # Durability
    ///
    /// At-least-once delivery is a property of the *database*, not of this
    /// crate: it holds exactly as far as PostgreSQL's commit durability does.
    /// Under `synchronous_commit = off` a commit is acknowledged before its WAL
    /// record reaches disk, so a crash loses jobs this queue already reported as
    /// enqueued — measured at 3,263 acknowledged commits lost to one
    /// `SIGKILL` — and `fsync = off` extends that to arbitrary corruption. Both
    /// are legitimate throughput trade-offs and neither is refused here, but a
    /// deployment that wants the delivery guarantee must leave
    /// `synchronous_commit` at `on` (or `remote_apply`/`remote_write`).
    ///
    /// This repository's own `compose.yaml` sets `fsync=off`,
    /// `synchronous_commit=off` and `full_page_writes=off` deliberately, to make
    /// the test suite fast. That database is not durable, and a crash-recovery
    /// test written against it proves nothing unless it overrides the setting
    /// first.
    pub async fn connect(self) -> Result<Queue, Error> {
        Ok(Queue {
            database: Arc::new(
                Database::connect(DatabaseConnectOptions {
                    url: self.url,
                    pool: self.pool,
                    name: self.name,
                    priorities: self.priorities,
                    sweep_grace: self.sweep_grace,
                    sweep_batch_size: self.sweep_batch_size,
                    max_connections: self.max_connections,
                    min_connections: self.min_connections,
                    migration_lock_timeout: self.migration_lock_timeout,
                    schema_owner: self.schema_owner,
                    notify_throttle: self.notify_throttle,
                })
                .await?,
            ),
        })
    }
}

impl Queue {
    /// Connects to queue `default` in the `pgqueue` schema and applies missing
    /// migrations. Use [`Queue::builder`] to customize the queue or pool. The
    /// URL must reach PostgreSQL directly or through a session-mode proxy; see
    /// [`Queue`] for why transaction and statement pooling are unsupported.
    pub async fn connect(url: &str) -> Result<Queue, Error> {
        Queue::builder(url).connect().await
    }

    /// Starts configuring a queue connection.
    pub fn builder(url: &str) -> QueueBuilder {
        QueueBuilder {
            url: url.to_string(),
            pool: None,
            name: "default".to_string(),
            max_connections: 10,
            min_connections: 2,
            priorities: (i16::MIN, i16::MAX),
            sweep_grace: Duration::from_secs(5),
            sweep_batch_size: 500,
            migration_lock_timeout: Duration::from_secs(30),
            schema_owner: None,
            notify_throttle: None,
        }
    }

    /// This queue's name.
    pub fn name(&self) -> &str {
        self.database.name()
    }

    /// The underlying connection pool. Your own queries on it share its
    /// connections with the queue; see [`QueueBuilder::pool`] for what becomes of
    /// one that you give up on.
    pub fn pool(&self) -> &PgPool {
        self.database.pool()
    }

    /// Creates a low-level consumer bound to `worker_id`.
    ///
    /// `worker_id` names one *incarnation* of a consumer, not a stable service
    /// identity: mint a fresh one — `Uuid::now_v7()` — for every process start,
    /// exactly as [`Worker`](crate::Worker) mints its own per build, and never
    /// run two consumers under one id. The lease this id heartbeats is what
    /// tells crash recovery its attempts are still running, and the lease knows
    /// only the id: a restart that reuses its predecessor's id renews the
    /// predecessor's lease too, asserting attempts the new process has no
    /// [`Attempt`] for are alive. Those attempts then never meet the dead-owner
    /// recovery trigger. One with its timeout disabled is stranded `running`,
    /// and a timed one is marked `aborting` past its timeout plus the sweep
    /// grace but, unless it is a final attempt with no dedupe key, stays there,
    /// holding its dedupe key — for as long as the reused id keeps heartbeating.
    pub fn consumer(&self, worker_id: Uuid) -> Consumer {
        Consumer { queue: self.clone(), worker_id }
    }

    pub(crate) fn database(&self) -> &Database {
        &self.database
    }

    /// A shared handle for the few callers that must outlive this `Queue`
    /// borrow; everything on a request or dequeue path wants [`Self::database`].
    pub(crate) fn database_handle(&self) -> Arc<Database> {
        Arc::clone(&self.database)
    }

    /// The lazily-started notification listener for this queue handle. The first
    /// caller opens one LISTEN connection outside the query pool; enqueue-only
    /// processes never pay for it.
    pub(crate) fn notify_listener(&self) -> &QueueNotifyListener {
        self.database.notify_listener()
    }

    /// Enqueues an untyped job. Only this crate's own integration tests reach
    /// this: the supported API is the typed `#[pgqueue::job]` path, so every
    /// job name is a compile-time constant — which is what lets a worker
    /// register every name enqueued on its queue. Tests use it to drive the
    /// enqueue SQL with configurations the macro would otherwise have to
    /// produce one generated type at a time.
    ///
    /// A dedupe-key collision returns the existing live job's id.
    #[cfg(feature = "_test")]
    pub async fn enqueue_raw(&self, job: JobRequest) -> Result<EnqueueResult<Uuid>, Error> {
        raw_enqueue_result(self.database.enqueue_raw_delayed_result(job, None).await?)
    }

    /// Enqueues an untyped job inside a caller-owned transaction. Test-only,
    /// as [`Queue::enqueue_raw`] is.
    ///
    /// The row and notification become visible only when the caller commits.
    /// Dedupe-key advisory locks remain held until that commit — except inside
    /// a savepoint, where `ROLLBACK TO SAVEPOINT` releases the lock together
    /// with the row it guarded, so the lock still covers exactly the decision
    /// it was taken for.
    ///
    /// Publish keyed jobs at PostgreSQL's default `READ COMMITTED` isolation. At `REPEATABLE READ` or `SERIALIZABLE`,
    /// this call sees the key as it was when the transaction took its snapshot. It fails with `40001` if another
    /// transaction has published the key since, and the whole transaction then has to be retried. And if the job that
    /// held the key has finished since, that job still counts as live: the call returns
    /// [`EnqueueResult::Deduplicated`], and nothing is published.
    #[cfg(feature = "_test")]
    pub async fn enqueue_raw_in(
        &self,
        transaction: &mut sqlx::PgTransaction<'_>,
        job: JobRequest,
    ) -> Result<EnqueueResult<Uuid>, Error> {
        raw_enqueue_result(self.database.enqueue_raw_delayed_in_result(transaction, job, None).await?)
    }

    /// Requests an abort. Queued jobs finish as `aborted` immediately; running
    /// jobs move to `aborting` and are canceled by their worker's abort loop.
    /// A job the sweeper has already marked for stuck-job recovery is claimed
    /// the same way: the pending recovery retry becomes this abort, so the job
    /// finishes `aborted` instead of running again.
    /// Queued jobs with delete-immediately retention remain observable until
    /// the next sweep so result waiters can resolve the aborted result.
    /// Returns `false` if the job wasn't queued or running (it is terminal,
    /// missing, or an abort is already pending).
    ///
    /// After an `Err`, the abort may have been requested all the same, since
    /// the database's answer can be lost with its connection. The same call
    /// then returns `false`, and [`Queue::fetch_job`] shows the job's status.
    pub async fn abort_job(&self, job_id: Uuid, reason: &str) -> Result<bool, Error> {
        self.database.abort(job_id, reason).await
    }

    /// Deletes up to `limit` queued jobs from this queue, oldest due first,
    /// and returns how many were deleted. `name` narrows the purge to one job
    /// name. Loop until it returns zero to empty the queue.
    ///
    /// An operator's tool for the enqueue that should not have happened — a
    /// bad deploy's fan-out, a runaway producer — rather than part of any
    /// normal flow: purged jobs simply vanish, with no terminal row, no
    /// completion notification, and no attempt spent. A caller waiting on one
    /// observes it as a missing job. Scheduled jobs are queued jobs and are
    /// purged too; running attempts are never touched, and a row a claim is
    /// locking at that instant is skipped rather than waited for.
    ///
    /// The database has an hour to answer. For a shorter limit, put
    /// `tokio::time::timeout` around the call: a purge that is dropped before
    /// it commits deletes nothing.
    pub async fn purge_queued_jobs(&self, name: Option<&str>, limit: u32) -> Result<u64, Error> {
        validate_name_filter(name)?;
        self.database.purge_queued_jobs(name, limit).await
    }

    /// Creates a fresh occurrence of a terminal job with one more attempt.
    /// The terminal row keeps its status and result, so existing handles keep
    /// observing them; only its `retried_at` is stamped, which refuses a second
    /// retry. A terminal occurrence can be retried once; returns `false`
    /// if it is not terminal, was already retried, or its dedupe key already
    /// belongs to a live occurrence.
    ///
    /// After an `Err`, the fresh occurrence may exist all the same, since the
    /// database's answer can be lost with its connection. The same call then
    /// returns `false`, and the terminal row's [`JobRow::retried_at`] is set.
    ///
    /// A cron occurrence is retried *without* the schedule's dedupe key — carrying it would
    /// collide with the schedule loop's next occurrence and refuse the retry — so the rerun is a
    /// keyless one-off outside the cron non-overlap guarantee: it can run beside a live scheduled
    /// occurrence, and the schedule's own cadence is unaffected.
    ///
    /// ```no_run
    /// # use pgqueue::{Error, Queue};
    /// # use uuid::Uuid;
    /// # async fn retry(queue: &Queue, id: Uuid) -> Result<(), Error> {
    /// let enqueued = queue.retry_job(id, "manual retry").await?;
    /// assert!(enqueued);
    /// # Ok(())
    /// # }
    /// ```
    pub async fn retry_job(&self, id: Uuid, reason: &str) -> Result<bool, Error> {
        Ok(self.retry_job_occurrence(id, reason).await?.is_some())
    }

    /// Creates a fresh occurrence of a terminal job and returns its new ID.
    ///
    /// Unlike [`Queue::retry_job`], this exposes the new occurrence's ID, so
    /// callers can fetch it with [`Queue::fetch_job`] or abort it with
    /// [`Queue::abort_job`]. Returns `None` under the same conditions that
    /// make `retry_job` return `false`, after a lost answer included. The new
    /// occurrence is then among [`Queue::jobs_page`]'s.
    ///
    /// The rerun cannot be waited on, though: [`JobHandle::wait`] needs a
    /// [`JobHandle`], which only the enqueue methods create, and handles held
    /// for the original job keep observing its terminal row. To learn how the
    /// rerun ends, poll `fetch_job` until its status is terminal, as below. A
    /// poll that finds no row cannot tell why: the rerun keeps the original's
    /// retention, so its finished row may already have been deleted, and a
    /// queued one may have been removed by [`Queue::purge_queued_jobs`].
    ///
    /// ```no_run
    /// # use std::time::Duration;
    /// # use pgqueue::{Error, JobRow, Queue};
    /// # use uuid::Uuid;
    /// /// Reruns a terminal job and returns the rerun's final row; `None` if the
    /// /// job could not be retried or the rerun's row is gone.
    /// async fn rerun(queue: &Queue, id: Uuid) -> Result<Option<JobRow>, Error> {
    ///     let Some(retry_id) = queue.retry_job_occurrence(id, "manual retry").await? else {
    ///         return Ok(None);
    ///     };
    ///     while let Some(retry) = queue.fetch_job(retry_id).await? {
    ///         if retry.status.is_terminal() {
    ///             return Ok(Some(retry));
    ///         }
    ///         tokio::time::sleep(Duration::from_secs(1)).await;
    ///     }
    ///     Ok(None)
    /// }
    /// ```
    ///
    /// [`JobHandle`]: crate::JobHandle
    /// [`JobHandle::wait`]: crate::JobHandle::wait
    pub async fn retry_job_occurrence(&self, id: Uuid, reason: &str) -> Result<Option<Uuid>, Error> {
        self.database.retry_job_occurrence(id, reason).await
    }

    /// Lists this queue's cron schedules by name, with when each last succeeded and when its next success is due.
    ///
    /// Poll this to notice a cron that has stopped succeeding, whether its runs fail, are skipped or are never
    /// scheduled:
    ///
    /// ```no_run
    /// # async fn check(queue: &pgqueue::Queue) -> Result<(), pgqueue::Error> {
    /// let grace = std::time::Duration::from_secs(30 * 60);
    /// for cron in queue.cron_schedules().await? {
    ///     if jiff::Timestamp::now() > cron.next_success_due_at + grace {
    ///         println!("{} is overdue; it last succeeded at {:?}", cron.name, cron.last_success_at);
    ///     }
    /// }
    /// # Ok(())
    /// # }
    /// ```
    ///
    /// A success is due when its run is scheduled to start, so allow for the time the job waits, runs and retries
    /// before calling it overdue.
    ///
    /// A cron taken out of the code stays listed, and becomes overdue, until [`Queue::remove_cron_schedule`] is
    /// called with its key. The connected role needs `SELECT` on `pgqueue.cron_schedules`. An expression this version
    /// cannot read, which only a direct SQL write can store, fails the call with [`Error::Config`] naming its key.
    pub async fn cron_schedules(&self) -> Result<Vec<CronScheduleInfo>, Error> {
        self.database.cron_schedules().await
    }

    /// Removes one durable cron schedule from this queue.
    ///
    /// Existing jobs and occurrence history are left alone. A running worker
    /// that still registers the same key will recreate the schedule during its
    /// next reconciliation pass, so remove the registration from the deployed
    /// worker before calling this method. Returns `false` if the queue has no
    /// schedule with that key.
    ///
    /// After an `Err`, the schedule may be gone all the same, since the
    /// database's answer can be lost with its connection. The same call then
    /// returns `false`.
    pub async fn remove_cron_schedule(&self, dedupe_key: &str) -> Result<bool, Error> {
        validate_dedupe_key(dedupe_key)?;
        self.database.remove_cron_schedule(dedupe_key).await
    }

    /// Fetches one job by its job ID.
    pub async fn fetch_job(&self, job_id: Uuid) -> Result<Option<JobRow>, Error> {
        self.database.job(job_id).await
    }

    /// Lists jobs for this queue, newest first, with optional filters.
    ///
    /// Filtered pages merge indexed results for both plain jobs and cron occurrences. Only rows on the
    /// requested page are fetched with their full payloads and results.
    pub async fn jobs_page(&self, filter: JobFilter) -> Result<Vec<JobRow>, Error> {
        let limit = filter.limit()?;
        validate_name_filter(filter.name.as_deref())?;
        // The same floor `JobRequest::validate` and the dashboard's cursors
        // hold: `Timestamp` reaches ISO year -9999, below what `timestamptz`
        // can represent, and a deserialized cursor carrying such an instant
        // came back as `Error::Db(22008)` instead of naming the bad input.
        if filter.before.is_some_and(|cursor| cursor.enqueued_at < crate::job::MIN_TIMESTAMPTZ) {
            return Err(Error::Config("job page cursor is below PostgreSQL's supported timestamp range".into()));
        }
        let before = filter.before;
        self.database.jobs_page(filter.status.map(JobStatus::as_str), filter.name.as_deref(), limit, before).await
    }

    /// Current queued/running/scheduled and retained failure counts.
    ///
    /// Each counter is index-served, so the cost tracks the rows actually
    /// counted — live, failed and aborted jobs — rather than the queue's total
    /// retained history. Retained `complete` rows are never read.
    ///
    /// The `pg_monitor` role can read every column this reads, so a metrics
    /// exporter connecting as it needs no custom grant, provided the schema's
    /// owner applied the migrations. It cannot read the documents applications
    /// store: payloads, results, errors, metadata and dedupe keys.
    pub async fn counts(&self) -> Result<QueueCounts, Error> {
        self.database.counts().await
    }

    /// Lists workers with unexpired leases, oldest first.
    ///
    /// Each worker's `stats` and `metadata` documents are returned whole, but
    /// each document is capped at 1 MiB when written and each page contains at
    /// most 100 workers. Build the next cursor from the last returned worker.
    pub async fn workers_page(&self, filter: WorkerFilter) -> Result<Vec<WorkerInfo>, Error> {
        let limit = filter.limit()?;
        if filter.after.is_some_and(|cursor| cursor.started_at < MIN_TIMESTAMPTZ) {
            return Err(Error::Config("worker page cursor is below PostgreSQL's supported timestamp range".into()));
        }
        self.database.workers_page(limit, filter.after).await
    }

    /// Counters accumulated by this handle since creation.
    pub fn stats(&self) -> QueueStats {
        self.database.stats()
    }

    /// Creates a sweeper for this queue. At most one sweeper per queue is
    /// running across all processes (advisory-lock leadership); the rest no-op.
    /// A sweeper keeps leadership from the pass that took it until it is
    /// released or dropped, so release one kept for occasional manual passes:
    /// held, it limits the whole queue to its own cadence.
    pub fn sweeper(&self) -> Sweeper {
        self.database.sweeper()
    }
}

/// The boundary every caller-supplied job name filter gets, the same one every
/// other caller-supplied string gets: PostgreSQL `text` cannot hold a NUL, so
/// left to reach the query it came back as `Error::Db(22021)` — a
/// transient-looking answer to a permanently invalid filter — where
/// `Error::Config` says what is actually wrong.
fn validate_name_filter(name: Option<&str>) -> Result<(), Error> {
    if name.is_some_and(|name| name.contains('\0')) {
        return Err(Error::Config("job name filter must not contain NUL".into()));
    }
    Ok(())
}

#[cfg(feature = "_test")]
fn raw_enqueue_result(result: DatabaseEnqueueResult) -> Result<EnqueueResult<Uuid>, Error> {
    match result {
        DatabaseEnqueueResult::Inserted(id) => Ok(EnqueueResult::Enqueued(id)),
        DatabaseEnqueueResult::Deduplicated { id, .. } => Ok(EnqueueResult::Deduplicated(id)),
    }
}

impl std::fmt::Debug for Queue {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Queue").field("name", &self.database.name()).finish_non_exhaustive()
    }
}

#[cfg(test)]
mod listener_tests {
    use super::*;

    #[tokio::test]
    async fn test_dropping_waiters_preserves_other_registrations_for_the_same_job() {
        let listener = QueueNotifyListener::new();
        let id = Uuid::now_v7();
        let mut keep = listener.subscribe_done(id);
        let others = (0..1024).map(|_| listener.subscribe_done(id)).collect::<Vec<_>>();
        drop(others);
        {
            let waiters = listener.done.lock().unwrap();
            match &waiters[&id] {
                DoneWaiters::Many(map) => {
                    assert_eq!(map.len(), 1);
                    map[&keep.key].try_send(QueueDoneEvent { id, status: JobStatus::Complete }).unwrap();
                }
                DoneWaiters::One(key, sender) => {
                    assert_eq!(*key, keep.key);
                    sender.try_send(QueueDoneEvent { id, status: JobStatus::Complete }).unwrap();
                }
            }
        }
        assert_eq!(keep.try_recv().unwrap().id, id);
        drop(keep);
        assert!(listener.done.lock().unwrap().is_empty());

        // Pin production reconnect defaults since integration tests shorten them.
        assert_eq!(
            ListenerReconnect::default(),
            ListenerReconnect { initial: Duration::from_millis(500), max: Duration::from_secs(5) }
        );
    }
}
