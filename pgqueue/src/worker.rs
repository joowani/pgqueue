//! The worker: dequeues jobs and runs their handlers with panic containment
//! and timeout enforcement, polls for aborts, fires cron jobs, sweeps the
//! queue, heartbeats worker info, and shuts down gracefully.

use std::borrow::Cow;
use std::collections::{HashMap, HashSet, VecDeque};
use std::ops::ControlFlow;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, OnceLock};
use std::task::Poll;
use std::time::Duration;

use jiff::Timestamp;
use rand::seq::SliceRandom;
use serde_json::Value;
use tokio::sync::{broadcast, mpsc, oneshot, watch};
use tokio::task::{JoinHandle, JoinSet};
use tokio_util::sync::CancellationToken;
use tracing::Instrument;
use uuid::Uuid;

#[cfg(feature = "dashboard")]
use crate::dashboard::{
    DashboardRuntime, DashboardServer, DashboardServerConfig, bind_dashboard, wait_for_dashboard_exit,
};
use crate::database::{
    Database, DatabaseAbortClaim, DatabaseCronAuthority, DatabaseCronScheduleResult, DatabaseFinishBatchItem,
    DatabaseRefund, FinalizeMode, LeaseConnection, LeaseIntake, WriteDeadline, leaves_in_doubt,
};
use crate::job::{
    CronDefinition, CronOptions, JobBuilder, JobContext, JobCronEntry, JobDefinition, JobError, JobErrorKind, JobRow,
    JobStateMap, JobStatus, JobType, TypeErasedJobHandler, validate_duration, validate_json_document,
    validate_nonzero_duration,
};
use crate::queue::{Queue, QueueCounters};
use crate::sweeper::SweepOperations;
use crate::{Error, trace};

const WORKER_INFO_TTL_MULTIPLIER: u32 = 3;
const HARD_SHUTDOWN_TIMEOUT: Duration = Duration::from_secs(5);
const SHUTDOWN_STEP_TIMEOUT: Duration = Duration::from_secs(1);
// The sweep loop of a worker that is stopped finishes its pass and releases its leadership. With no job to wait for, it
// has only the timer step's `SHUTDOWN_STEP_TIMEOUT` for both. A fifth of that goes to the pass, so the release's bounds
// have to fit in the rest; see `sweeper::RELEASE_UNLOCK_TIMEOUT`.
const _: () = assert!(
    crate::sweeper::RELEASE_UNLOCK_TIMEOUT.as_millis() + crate::sweeper::RELEASE_CLOSE_TIMEOUT.as_millis()
        < SHUTDOWN_STEP_TIMEOUT.as_millis() * 4 / 5
);
/// The pause before a failed dequeue, a failed finalization or a burst's failed cron pass is tried again.
const RETRY_INTERVAL: Duration = Duration::from_secs(1);
/// How long a burst with nothing else to do waits for its claims on a lost connection to be returned to the queue,
/// before it fails with [`LOST_CLAIMS_ERROR`]. Twice what the server allows such a transaction to sit idle. A worker
/// that stops waits for them too, but only for [`HARD_SHUTDOWN_TIMEOUT`].
const LOST_CLAIMS_TIMEOUT: Duration = Duration::from_secs(60);
const LOST_CLAIMS_ERROR: &str = "jobs claimed on a lost connection could not be returned to the queue";

/// Test-only overrides for the worker's shutdown bounds and `RETRY_INTERVAL`.
#[cfg(feature = "_test")]
#[derive(Debug, Clone, Copy)]
pub struct WorkerShutdownTimeouts {
    pub hard_shutdown: Duration,
    pub force_finalize: Duration,
    pub shutdown_write: Duration,
    pub shutdown_step: Duration,
    pub retry_interval: Duration,
}

#[cfg(feature = "_test")]
impl Default for WorkerShutdownTimeouts {
    fn default() -> Self {
        Self {
            hard_shutdown: HARD_SHUTDOWN_TIMEOUT,
            force_finalize: FORCE_SHUTDOWN_FINALIZE_TIMEOUT,
            shutdown_write: SHUTDOWN_WRITE_TIMEOUT,
            shutdown_step: SHUTDOWN_STEP_TIMEOUT,
            retry_interval: RETRY_INTERVAL,
        }
    }
}
/// How long an aborted attempt is given to unwind before the worker finalizes
/// it anyway. A cooperative handler stops at its next `.await`, so this only
/// bounds handlers that block their runtime thread.
const ATTEMPT_ABORT_JOIN_GRACE: Duration = Duration::from_secs(1);
/// How long all finalization tries together may run once `force_shutdown` has fired, both
/// for a force-stopped attempt entering `finalize` and for a try already in
/// flight when `shutdown_grace` expires. Fits alongside
/// [`ATTEMPT_ABORT_JOIN_GRACE`] inside [`HARD_SHUTDOWN_TIMEOUT`] so
/// `drain_processors` does not abort processors behind a locked job row while
/// leaving room for high-concurrency forced finalizations sharing a smaller
/// pool.
const FORCE_SHUTDOWN_FINALIZE_TIMEOUT: Duration = Duration::from_millis(3500);
const _: () = assert!(
    ATTEMPT_ABORT_JOIN_GRACE.as_millis() + FORCE_SHUTDOWN_FINALIZE_TIMEOUT.as_millis()
        < HARD_SHUTDOWN_TIMEOUT.as_millis()
);
/// How long one of a shutdown's writes may take: a refund shared by many attempts, a buffered row requeued or finished
/// on its own, or the last try [`finalize`] keeps time for in the force window. Under [`HARD_SHUTDOWN_TIMEOUT`], so
/// that a locked buffered row goes to the back before `retire_fetcher` aborts the drain. What goes through
/// [`with_db_deadline_or_stop`] has this long as well once the worker is stopped.
const SHUTDOWN_WRITE_TIMEOUT: Duration = Duration::from_secs(2);
const _: () = assert!(SHUTDOWN_WRITE_TIMEOUT.as_millis() < FORCE_SHUTDOWN_FINALIZE_TIMEOUT.as_millis());
/// The most rows a shutdown requeues in one statement, small enough that each fits [`SHUTDOWN_WRITE_TIMEOUT`] on a
/// slow database.
const SHUTDOWN_REQUEUE_BATCH: usize = 500;
const DEFAULT_ABORT_GRACE: Duration = Duration::from_secs(1);
const MAX_SWEEP_DRAIN_TIME: Duration = Duration::from_secs(1);
/// Secondary bound on one drain, for when passes are fast enough that the wall
/// clock alone would let a tick issue an unbounded number of round trips.
///
/// [`MAX_SWEEP_DRAIN_TIME`] is the bound that should normally bind: a pass that
/// deletes a full `sweep_batch_size` takes single-digit milliseconds, so a
/// second of drain is tens to low hundreds of passes. This ceiling sat at 16,
/// which bound first by an order of magnitude and capped retention at roughly
/// `16 * sweep_batch_size` rows per `sweep` tick — 133 rows/second cluster-wide
/// at the defaults, because sweep leadership is held by one process per queue.
/// A queue retiring jobs faster than that grew its table without bound.
const MAX_SWEEP_DRAIN_PASSES: usize = 256;
/// Consecutive drains that may end with work still pending before the sweeper
/// reports unhealthy. A single behind tick is ordinary after a burst; a run of
/// them means retention is not keeping up with the queue, which is otherwise
/// visible only as a table that keeps growing.
const MAX_SWEEP_BEHIND_TICKS: u32 = 3;
/// Consecutive scheduling passes that must find a lock held that the same cron needs before scheduler health degrades
/// and a deferred occurrence is logged as a warning. One or two are ordinary. A peer holds the lock while it publishes
/// the occurrence, and where commits are slow, that can be rolled back and tried again by another peer.
const MAX_CRON_CONTENDED_TICKS: u32 = 3;
const CRON_PASS_DEADLINE_EXCEEDED: &str = "cron scheduling pass exceeded its deadline";
const DEQUEUE_RETRY_INITIAL_MAX_MS: u64 = 3;
const DEQUEUE_RETRY_MAX_MS: u64 = 100;
/// The most processors one worker may be configured to run. See the check in
/// [`WorkerBuilder::build`] for why a ceiling exists at all.
const MAX_WORKER_CONCURRENCY: usize = 65_536;

/// How long one worker database operation may stay in flight before it is
/// abandoned and reported as failed.
///
/// What this defends against is not a slow query but a connection that will
/// never answer: a failover can leave an *already acquired* pooled connection
/// black-holed, which the pool's `acquire_timeout` does not cover (the
/// connection is out of the pool already) and no statement timeout ends (these
/// queries set none), so the send waits on the OS TCP keepalive — hours on a
/// default Linux. Unbounded, one such connection wedged the loop that awaited
/// it — dequeue, heartbeat, abort poll, finalization, or cron scheduling — for
/// that whole time, while health kept reporting the loop's last success and,
/// for a wedged dequeue, the claim's `FOR UPDATE` row locks pinned up to a
/// batch of due jobs that every other worker then skipped.
///
/// The bound sits well past sqlx's default 30s `acquire_timeout` for the same reason the dashboard's round bound does:
/// a saturated pool spends that long before the query even starts, and a merely queued operation must not be read as a
/// wedged one. Expiry is reported like any other failed operation. A deadline alone can still leave the pool waiting
/// for a reply because SQLx pings a connection before returning it to the pool. Guarded worker operations close
/// cancelled connections and set a server-side lock timeout so a backend waiting on a table or row also gives up.
/// Retries use the remaining operation deadline or a shorter lock timeout.
const WORKER_DB_OPERATION_TIMEOUT: Duration = Duration::from_secs(60);

/// Runs one worker database operation under [`WORKER_DB_OPERATION_TIMEOUT`].
async fn with_db_deadline<T>(operation: impl Future<Output = Result<T, Error>>) -> Result<T, Error> {
    with_db_deadline_at(tokio::time::Instant::now() + WORKER_DB_OPERATION_TIMEOUT, operation).await
}

/// [`with_db_deadline`] against a deadline the caller already holds.
async fn with_db_deadline_at<T>(
    deadline: tokio::time::Instant,
    operation: impl Future<Output = Result<T, Error>>,
) -> Result<T, Error> {
    match tokio::time::timeout_at(deadline, operation).await {
        Ok(result) => result,
        Err(_) => Err(Error::WorkerTask(DB_OPERATION_DEADLINE_EXCEEDED)),
    }
}

/// [`with_db_deadline`] for an operation that can hold a connection of the pool when the worker is stopped. Once
/// `stop_intake` is cancelled, it has [`WorkerInner::shutdown_write_timeout`] left: unanswered for a minute, it could
/// keep the last outcomes from getting a connection until the worker was gone.
async fn with_db_deadline_or_stop<T>(
    inner: &WorkerInner,
    stop_intake: &CancellationToken,
    operation: impl Future<Output = Result<T, Error>>,
) -> Result<T, Error> {
    finish_under_way(stop_intake.cancelled(), inner.shutdown_write_timeout(), with_db_deadline(operation))
        .await
        .unwrap_or(Err(Error::WorkerTask(DB_OPERATION_DEADLINE_EXCEEDED)))
}

/// What a worker reports for a database operation it abandoned at its deadline — or, for a write run under a
/// [`WriteDeadline`], one whose lock wait the server ended there.
const DB_OPERATION_DEADLINE_EXCEEDED: &str = "worker database operation exceeded its deadline";

/// The least time a periodic heartbeat is given before it is abandoned and retried; see [`heartbeat_deadline`].
const HEARTBEAT_DEADLINE_FLOOR: Duration = Duration::from_secs(5);

/// How long one periodic lease heartbeat may stay in flight, opening the connection it writes on included: one
/// heartbeat interval, within [`HEARTBEAT_DEADLINE_FLOOR`]..=[`WORKER_DB_OPERATION_TIMEOUT`].
///
/// [`WORKER_DB_OPERATION_TIMEOUT`] alone is the wrong bound here, because it outlasts the lease the write renews: the
/// lease is three intervals — 30s at the defaults — so a heartbeat parked on a connection that will never answer let
/// the lease lapse half-way through its 60s deadline. A worker that was alive and still running its attempts then
/// claimed nothing, and once the lapse outlasted the sweep grace the sweeper marked those attempts stuck and this
/// worker's own abort loop cancelled them as swept — a `max_attempts = 1` job finished `aborted` for one stalled write.
/// Bounded by the interval, a stalled heartbeat — issued an interval after the last renewal — is abandoned with an
/// interval of the lease still to run, and the ticker, already overdue, retries at once: on a freshly opened
/// connection, or — for a wait on the lease row's lock, which the server ends at the same deadline — once the lock is
/// gone.
///
/// The heartbeat can keep to that bound because it renews on a connection of its own, outside the queue's pool (see
/// `Database::renew_worker_lease`). In the pool an acquire waits its turn under the 30s `acquire_timeout`, so a
/// deadline counted from before the pool handed a connection over abandoned heartbeats that were merely queued, and
/// the pool is fair, so each retry went to the back of the queue again and no heartbeat landed. A connection of its own
/// that goes dead — how a failover, a partition or a NAT entry dropped for idleness usually leaves one — costs a
/// heartbeat its deadline, and the retry opens another. Only a heartbeat that cannot open one goes through the pool,
/// where it waits its turn as before.
///
/// The floor keeps a short interval — tests run them in milliseconds — from abandoning writes that are merely slow:
/// below it a lease is shorter than an ordinary latency spike, and abandoning would turn a late heartbeat into a
/// failed one without buying a retry that could still land in time.
fn heartbeat_deadline(interval: Duration) -> Duration {
    interval.clamp(HEARTBEAT_DEADLINE_FLOOR, WORKER_DB_OPERATION_TIMEOUT)
}

fn worker_info_ttl(timer: Duration) -> Duration {
    timer.saturating_mul(WORKER_INFO_TTL_MULTIPLIER)
}

/// A live worker row whose heartbeat has not expired.
///
/// Read-only, and `#[non_exhaustive]` so a column added to `pgqueue.workers`
/// can be surfaced here without a breaking release.
#[derive(Debug, Clone, serde::Serialize, sqlx::FromRow)]
#[non_exhaustive]
pub struct WorkerInfo {
    /// Worker identifier.
    pub id: Uuid,
    /// Queue processed by the worker.
    pub queue: String,
    /// Worker-local completion counters and uptime.
    pub stats: Value,
    /// Optional user metadata.
    pub metadata: Option<Value>,
    /// When this worker run began.
    #[sqlx(try_from = "jiff_sqlx::Timestamp")]
    pub started_at: Timestamp,
    /// Most recent heartbeat.
    #[sqlx(try_from = "jiff_sqlx::Timestamp")]
    pub heartbeat_at: Timestamp,
    /// When the worker is considered dead unless refreshed.
    #[sqlx(try_from = "jiff_sqlx::Timestamp")]
    pub expires_at: Timestamp,
}

/// Filter for [`Queue::workers_page`].
#[derive(Debug, Clone, Default)]
pub struct WorkerFilter {
    /// Page size (default 25, maximum 100).
    pub limit: Option<i64>,
    /// Return workers after this oldest-first cursor.
    pub after: Option<WorkerCursor>,
}

impl WorkerFilter {
    pub(crate) fn limit(&self) -> Result<i64, Error> {
        let limit = self.limit.unwrap_or(25);
        if !(1..=100).contains(&limit) {
            return Err(Error::Config("worker page limit must be between 1 and 100".into()));
        }
        Ok(limit)
    }
}

/// Stable cursor for oldest-first live-worker pagination.
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct WorkerCursor {
    /// Start timestamp of the last worker in the previous page.
    pub started_at: Timestamp,
    /// Worker id used to make timestamp ordering deterministic.
    pub id: Uuid,
}

impl From<&WorkerInfo> for WorkerCursor {
    fn from(worker: &WorkerInfo) -> Self {
        Self { started_at: worker.started_at, id: worker.id }
    }
}

/// Background subsystem represented in [`WorkerHealth`].
///
/// Read-only, and `#[non_exhaustive]` for the same reason as
/// [`WorkerHealthFailure`], which reports one of these: a worker that grows
/// another background loop must not need a breaking release to say so.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, serde::Serialize)]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum WorkerComponent {
    /// PostgreSQL notification listener.
    Notification,
    /// Job dequeue/fetch loop.
    Dequeue,
    /// Dispatching claimed jobs to registered handlers.
    ///
    /// A failure means this worker claimed a job name it does not register.
    /// The job is safely requeued with an attempt refund, but this worker stays
    /// degraded because its immutable handler registry cannot recover without
    /// a restart or replacement. This keeps rolling deployments safe while
    /// making a permanently mismatched fleet visible to health observers.
    Dispatch,
    /// Recording an attempt's outcome — the other half of the processing path,
    /// and the one that can fail while every other loop stays green.
    ///
    /// A finalization that cannot reach the database is retried for as long as
    /// the attempt lives (a [burst](crate::WorkerBuilder::burst) gives up once
    /// its failures have lasted its dequeue timeout, and fails the run), which
    /// pins the processor slot running it. Once every
    /// slot is pinned that way no processor ever goes idle, so the fetch loop is
    /// never asked for work and [`WorkerComponent::Dequeue`] — the component
    /// that would otherwise have reported the outage — never issues a statement
    /// to fail. The claim compounds it: candidates are taken
    /// `FOR UPDATE ... SKIP LOCKED` while a finish takes a plain `FOR UPDATE`,
    /// so anything holding row locks on part of `pgqueue.jobs` blocks finishes
    /// while dequeues step politely over it.
    ///
    /// Without this component such a worker was stalled outright — every slot
    /// held, claimable work untouched — while [`WorkerHealthStatus::Ready`] and
    /// the dashboard's `/health` (a `SELECT`, which a full disk still answers)
    /// both reported it fine.
    Finalize,
    /// Abort polling loop.
    Abort,
    /// Durable cron scheduler.
    Scheduler,
    /// Cleanup and stuck-job recovery.
    Sweeper,
    /// Worker lease and statistics heartbeat.
    WorkerInfo,
}

/// One currently failing worker subsystem.
///
/// Read-only, and `#[non_exhaustive]`: reporting more about a failure must not
/// need a breaking release.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize)]
#[non_exhaustive]
pub struct WorkerHealthFailure {
    /// Failing subsystem.
    pub component: WorkerComponent,
    /// Most recent error message.
    pub message: String,
    /// When this failure episode began.
    pub since: Timestamp,
}

/// Aggregate worker lifecycle state.
///
/// Read-only, and `#[non_exhaustive]` for the same reason as
/// [`WorkerHealthSnapshot`], which carries it: a new lifecycle state must not
/// need a breaking release.
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize)]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum WorkerHealthStatus {
    /// Built but not yet accepting work.
    Starting,
    /// Running with no known background failures.
    Ready,
    /// Running with one or more failing background subsystems.
    Degraded,
    /// The worker run has ended.
    Stopped,
}

/// Point-in-time worker health.
///
/// Read-only, and `#[non_exhaustive]` for the same reason as
/// [`WorkerHealthFailure`].
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize)]
#[non_exhaustive]
pub struct WorkerHealthSnapshot {
    /// Aggregate lifecycle state.
    pub status: WorkerHealthStatus,
    /// Active component failures, in [`WorkerComponent`] declaration order —
    /// which groups them by subsystem, not alphabetically.
    pub failures: Vec<WorkerHealthFailure>,
}

/// Cloneable observer for a worker's local health state.
#[derive(Clone)]
pub struct WorkerHealth {
    receiver: watch::Receiver<WorkerHealthSnapshot>,
    closed: bool,
}

impl WorkerHealth {
    /// Returns the latest health snapshot without waiting.
    pub fn snapshot(&self) -> WorkerHealthSnapshot {
        self.receiver.borrow().clone()
    }

    /// Waits for a health change and returns the new snapshot.
    ///
    /// Stop waiting after observing [`WorkerHealthStatus::Stopped`]; sender
    /// closure returns the final snapshot once, and later calls remain pending.
    pub async fn changed(&mut self) -> WorkerHealthSnapshot {
        if self.closed {
            std::future::pending::<()>().await;
        }
        if self.receiver.changed().await.is_err() {
            self.closed = true;
        }
        // Marked seen as it is read: `changed` marks the version it woke for, and an update landing between that and a
        // plain `borrow` was returned here and then again by the next call, as a change that never happened.
        let snapshot = self.receiver.borrow_and_update().clone();
        // A run that publishes `Stopped` and *then* drops its sender offers two
        // wakeups for one ending: the value update, and the closure behind it.
        // Keying the end on the closure alone therefore handed `Stopped` to the
        // caller twice, so a shutdown observer that runs terminal handling on it
        // ran that handling twice. The status is the end of the stream whichever
        // wakeup carried it.
        if snapshot.status == WorkerHealthStatus::Stopped {
            self.closed = true;
        }
        snapshot
    }
}

impl std::fmt::Debug for WorkerHealth {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_tuple("WorkerHealth").field(&self.snapshot()).finish()
    }
}

struct WorkerHealthReporter {
    sender: watch::Sender<WorkerHealthSnapshot>,
    failures: Mutex<HashMap<WorkerComponent, WorkerHealthFailure>>,
    running: AtomicBool,
    stopped: AtomicBool,
}

impl WorkerHealthReporter {
    fn new() -> Self {
        let (sender, _) =
            watch::channel(WorkerHealthSnapshot { status: WorkerHealthStatus::Starting, failures: Vec::new() });
        Self {
            sender,
            failures: Mutex::new(HashMap::new()),
            running: AtomicBool::new(false),
            stopped: AtomicBool::new(false),
        }
    }

    fn subscribe(&self) -> WorkerHealth {
        WorkerHealth { receiver: self.sender.subscribe(), closed: false }
    }

    fn ready(&self) {
        self.running.store(true, Ordering::Release);
        self.publish();
    }

    fn failed(&self, component: WorkerComponent, error: &impl std::fmt::Display) {
        let mut failures = self.lock_failures();
        let message = error.to_string();
        failures
            .entry(component)
            .and_modify(|failure| failure.message.clone_from(&message))
            .or_insert_with(|| WorkerHealthFailure { component, message, since: Timestamp::now() });
        self.publish_locked(&failures);
    }

    fn recovered(&self, component: WorkerComponent) {
        // Called after every successful dequeue, so the overwhelmingly common
        // case is "nothing was failing". Republishing an identical snapshot
        // would take the watch lock per dequeue to discover nothing changed.
        let mut failures = self.lock_failures();
        if failures.remove(&component).is_some() {
            self.publish_locked(&failures);
        }
    }

    /// Whether `component` is currently failing. The fetch loop reads this to
    /// tell a lease that *cannot be maintained* — every heartbeat failing, so
    /// waiting cannot help — from one that was closed under a worker whose
    /// heartbeats still land, which is a coordination state to wait out.
    fn is_failing(&self, component: WorkerComponent) -> bool {
        self.lock_failures().contains_key(&component)
    }

    fn stopped(&self) {
        self.stopped.store(true, Ordering::Release);
        self.publish();
    }

    fn publish(&self) {
        self.publish_locked(&self.lock_failures());
    }

    /// Acquires the failures map, recovering it if a panic poisoned the lock.
    /// Everything done under this lock is a plain map operation, so a panic
    /// cannot leave the map in a broken state and the poisoned data is still
    /// valid. Any other fallback points the wrong way: substituting an empty
    /// map would publish a `Ready` snapshot from the failure path itself, and
    /// skipping would freeze health at a possibly stale `Ready` and let
    /// `stopped` go unpublished.
    fn lock_failures(&self) -> std::sync::MutexGuard<'_, HashMap<WorkerComponent, WorkerHealthFailure>> {
        self.failures.lock().unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    /// Publishes the snapshot implied by `failures`, which the caller holds the
    /// lock on.
    ///
    /// Mutating the map and sending have to happen under one acquisition. Two
    /// components reporting concurrently could otherwise mutate in one order
    /// and send in the other, leaving the watch permanently contradicting the
    /// map — and nothing repairs that, because `recovered` short-circuits once
    /// the component is gone from the map, so a phantom `Degraded` would
    /// outlive every later recovery. No `await` happens under the lock.
    fn publish_locked(&self, failures: &HashMap<WorkerComponent, WorkerHealthFailure>) {
        let mut failures = failures.values().cloned().collect::<Vec<_>>();
        failures.sort_by_key(|failure| failure.component);
        let status = if self.stopped.load(Ordering::Acquire) {
            WorkerHealthStatus::Stopped
        } else if !failures.is_empty() {
            WorkerHealthStatus::Degraded
        } else if self.running.load(Ordering::Acquire) {
            WorkerHealthStatus::Ready
        } else {
            WorkerHealthStatus::Starting
        };
        let next = WorkerHealthSnapshot { status, failures };
        self.sender.send_if_modified(|current| {
            if *current == next {
                return false;
            }
            *current = next;
            true
        });
    }
}

#[cfg(test)]
mod worker_health_reporter_tests {
    use std::sync::{Arc, Barrier};

    use super::*;

    /// Two components reporting concurrently must never leave the published
    /// snapshot disagreeing with the failure map. Nothing repairs such a
    /// disagreement: `recovered` short-circuits once the component is gone from
    /// the map, so a phantom `Degraded` would outlive every later recovery and
    /// keep a healthy worker out of a load balancer for the rest of its run.
    #[test]
    fn test_worker_health_snapshot_agrees_with_the_failure_map_under_concurrent_reports() {
        const ROUNDS: usize = 5_000;
        let reporter = Arc::new(WorkerHealthReporter::new());
        reporter.ready();
        // Three parties: both reporting threads and the observer between
        // rounds, so every round is checked while nothing else is running.
        let round_start = Arc::new(Barrier::new(3));
        let round_end = Arc::new(Barrier::new(3));
        let threads = [WorkerComponent::Dequeue, WorkerComponent::Sweeper].map(|component| {
            let reporter = Arc::clone(&reporter);
            let round_start = Arc::clone(&round_start);
            let round_end = Arc::clone(&round_end);
            std::thread::spawn(move || {
                for _ in 0..ROUNDS {
                    round_start.wait();
                    reporter.failed(component, &"transient");
                    reporter.recovered(component);
                    round_end.wait();
                }
            })
        });
        for round in 0..ROUNDS {
            round_start.wait();
            round_end.wait();
            let failures = reporter.failures.lock().unwrap();
            assert!(failures.is_empty(), "both components recovered");
            drop(failures);
            assert_eq!(
                reporter.sender.borrow().clone(),
                WorkerHealthSnapshot { status: WorkerHealthStatus::Ready, failures: Vec::new() },
                "round {round} published a snapshot the failure map does not hold"
            );
        }
        for thread in threads {
            thread.join().unwrap();
        }
    }

    /// A panic under the failures lock must not invert health: reporting a
    /// failure while the lock is poisoned has to publish `Degraded`, never an
    /// empty-failures (`Ready`) snapshot on the failure path itself, and a
    /// later publish must not drop the recorded failures either.
    #[test]
    fn test_worker_health_reports_failures_after_lock_poisoning() {
        let reporter = Arc::new(WorkerHealthReporter::new());
        reporter.ready();
        reporter.failed(WorkerComponent::Sweeper, &"sweep failed");
        assert_eq!(reporter.sender.borrow().status, WorkerHealthStatus::Degraded);
        let poisoner = Arc::clone(&reporter);
        std::thread::spawn(move || {
            let _failures = poisoner.failures.lock().unwrap();
            panic!("poison the failures lock");
        })
        .join()
        .unwrap_err();
        assert!(reporter.failures.is_poisoned());
        reporter.failed(WorkerComponent::Dequeue, &"dequeue failed");
        let snapshot = reporter.sender.borrow().clone();
        assert_eq!(snapshot.status, WorkerHealthStatus::Degraded);
        assert_eq!(
            snapshot.failures.iter().map(|failure| failure.component).collect::<Vec<_>>(),
            [WorkerComponent::Dequeue, WorkerComponent::Sweeper]
        );
        reporter.stopped();
        let snapshot = reporter.sender.borrow().clone();
        assert_eq!(snapshot.status, WorkerHealthStatus::Stopped);
        assert_eq!(snapshot.failures.len(), 2);
    }
}

/// Intervals for the worker's periodic loops.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WorkerTimers {
    /// How often in-flight jobs are checked for abort requests. Default 1s.
    pub abort: Duration,
    /// How often cron jobs are (re-)scheduled. Default 1s.
    ///
    /// Never slower than a quarter of the shortest misfire grace among the worker's crons (see
    /// [`CronMisfirePolicy`](crate::CronMisfirePolicy)), down to a tenth of a second, which the worker polls at
    /// instead, and says so in a warning at startup: an occurrence is published only if its grace, counted from the
    /// occurrence, has not run out when a pass reaches it, so a slower timer found every occurrence of a minutely cron
    /// already stale and skipped it, period after period.
    pub schedule: Duration,
    /// How often the sweeper purges expired rows and recovers stuck jobs.
    /// Default 60s. When a sweep fills its configured batch, the worker drains
    /// more batches — up to 256 passes, and for at most one second (or this
    /// interval, if shorter) — repeating only the operations that filled their
    /// batch, so a large backlog cannot monopolize the pool the worker dequeues
    /// and finalizes with.
    ///
    /// This also bounds how long an attempt whose owner may still be *alive*
    /// stays unavailable: the sweeper asks it to abort in one pass and recovers
    /// it at the first pass after that mark has aged one
    /// [`QueueBuilder::sweep_grace`](crate::QueueBuilder::sweep_grace) — the
    /// next interval, ordinarily, and no sooner than the grace even when a
    /// full batch makes the drain repeat passes back to back. An attempt whose
    /// owner is already past the abort window is marked and recovered in the
    /// same pass; `sweep_grace` documents what "past" means, and why a merely
    /// lapsed lease is not it.
    pub sweep: Duration,
    /// How often this worker renews its liveness lease in `pgqueue.workers`.
    /// The same write publishes the statistics
    /// [`Queue::workers_page`](crate::Queue::workers_page) and the dashboard
    /// show. Default 10s.
    ///
    /// Each renewal keeps the lease live for three intervals (30s at the
    /// default), and the lease is what the queue reads this worker's liveness
    /// from: the worker claims jobs only while it is live, and the sweeper
    /// recovers the attempts of a worker that stopped renewing it — a crashed
    /// one — only once it has expired and
    /// [`QueueBuilder::sweep_grace`](crate::QueueBuilder::sweep_grace) has
    /// passed on top. That covers attempts without a timeout, retryable ones,
    /// and any holding a dedupe key, a cron's `cron:{name}` included, whose
    /// occurrences are skipped in the meantime. So a crash holds them for about
    /// three intervals plus that grace and the [`WorkerTimers::sweep`] pass
    /// that acts on it. Raising this delays that recovery; lowering it shortens
    /// the lease, so a stall — a lock wait, a database outage, a pause — longer than
    /// three intervals plus the grace gets a still-running worker's attempts
    /// cancelled and run again.
    pub worker_info: Duration,
}

impl Default for WorkerTimers {
    fn default() -> Self {
        Self {
            abort: Duration::from_secs(1),
            schedule: Duration::from_secs(1),
            sweep: Duration::from_secs(60),
            worker_info: Duration::from_secs(10),
        }
    }
}

fn validate_runtime_duration(name: &str, duration: Duration, require_nonzero: bool) -> Result<(), Error> {
    if require_nonzero {
        validate_nonzero_duration(name, duration)?;
    } else {
        validate_duration(name, duration)?;
    }
    if tokio::time::Instant::now().checked_add(duration).is_none() {
        return Err(Error::Config(format!("{name} is too large for the runtime clock")));
    }
    Ok(())
}

/// Configures a [`Worker`]. Created by [`Worker::builder`].
#[must_use = "a WorkerBuilder does nothing until built or run"]
pub struct WorkerBuilder {
    queue: Queue,
    handlers: HashMap<&'static str, TypeErasedJobHandler>,
    state: JobStateMap,
    concurrency: usize,
    timers: WorkerTimers,
    crons: Vec<(String, crate::job::JobRequest, CronOptions)>,
    burst: bool,
    max_burst_jobs: Option<usize>,
    dequeue_timeout: Option<Duration>,
    poll_interval: Duration,
    abort_grace: Duration,
    shutdown_grace: Duration,
    metadata: Option<Value>,
    #[cfg(feature = "dashboard")]
    dashboard: Option<DashboardServer>,
    /// [`WORKER_DB_OPERATION_TIMEOUT`] unless a test shortened it; see [`WorkerInner::finalize_deadline`].
    finalize_deadline: Duration,
    /// [`LOST_CLAIMS_TIMEOUT`] unless a test shortened it.
    lost_claims_timeout: Duration,
    /// [`WORKER_DB_OPERATION_TIMEOUT`] unless a test shortened it; see [`WorkerInner::cron_pass_timeout`].
    cron_pass_timeout: Duration,
    #[cfg(feature = "_test")]
    shutdown_timeouts: WorkerShutdownTimeouts,
    error: Option<Error>,
}

impl WorkerBuilder {
    /// Shortens how long one try at recording an attempt's outcome may stay in flight, so a test can drive a
    /// finalization through several abandoned tries without waiting out the shipped one-minute bound. Not a public
    /// knob, for the reason [`WORKER_DB_OPERATION_TIMEOUT`] gives: a deadline short enough to catch a merely queued
    /// write reads as an outage.
    #[cfg(feature = "_test")]
    pub(crate) fn with_finalize_deadline(mut self, deadline: Duration) -> Self {
        self.finalize_deadline = deadline;
        self
    }

    /// Shortens [`LOST_CLAIMS_TIMEOUT`], so a test need not wait a minute for a burst to give up on its claims.
    #[cfg(feature = "_test")]
    pub(crate) fn with_lost_claims_timeout(mut self, timeout: Duration) -> Self {
        self.lost_claims_timeout = timeout;
        self
    }

    /// Shortens how long a cron scheduling pass may take, so a test need not wait a minute for one to end.
    #[cfg(feature = "_test")]
    pub(crate) fn with_cron_pass_timeout(mut self, timeout: Duration) -> Self {
        self.cron_pass_timeout = timeout;
        self
    }

    /// Overrides the worker's shutdown bounds and retry interval for tests.
    #[cfg(feature = "_test")]
    pub(crate) fn with_shutdown_timeouts(mut self, timeouts: WorkerShutdownTimeouts) -> Self {
        self.shutdown_timeouts = timeouts;
        self
    }

    /// Adds a generated handler to the registry unless its exact Rust type is
    /// already present. A shared database name on two distinct types remains a
    /// configuration error: rows are dispatched by that name, so silently
    /// choosing either handler would decode some payloads with the wrong type.
    fn ensure_handler<J: JobType>(&mut self) {
        let handler = J::erased();
        let name = handler.name();
        match self.handlers.get(name) {
            Some(existing) if existing.type_id() == handler.type_id() => {}
            Some(_) if self.error.is_none() => {
                self.error = Some(Error::Config(format!("job name {name:?} is used by multiple job types")));
            }
            Some(_) => {}
            None => {
                self.handlers.insert(name, handler);
            }
        }
    }

    /// Registers a handler defined with `#[pgqueue::job]`.
    ///
    /// A worker must register every job name enqueued on its queue: workers
    /// claim without filtering by name, so a queue is the unit of worker
    /// capability, and a fleet where some workers run some job types is
    /// expressed as one queue per worker shape. A claimed job with no handler
    /// is not lost — the worker requeues it with an attempt refund and a short
    /// delay, which is what makes a rolling deploy safe: jobs of a new type
    /// enqueued before the old workers restart bounce until a new worker picks
    /// them up. The old worker reports [`WorkerComponent::Dispatch`] as failed
    /// after its first bounce, but keeps processing job names it does handle.
    pub fn register_job<J: JobDefinition>(mut self, _job: J) -> Self {
        self.ensure_handler::<J>();
        self
    }

    /// Registers a handler and its compile-time `#[pgqueue::cron]` schedule.
    ///
    /// The schedule runs with the attribute's revision and the default
    /// missed-occurrence policy. For [`CronMisfirePolicy`](crate::CronMisfirePolicy)
    /// variants beyond that default, register the handler as a plain job and use
    /// [`WorkerBuilder::schedule_cron_with_options`].
    pub fn register_cron<J: CronDefinition>(mut self, _cron: J) -> Self {
        self.ensure_handler::<J>();
        // Cron payloads are always `()` (the #[pgqueue::cron] contract), which
        // serializes to null.
        let mut template = crate::job::JobRequest::new(J::NAME, Value::Null);
        template.config = J::config();
        self.crons.push((
            J::SCHEDULE.to_string(),
            template,
            CronOptions { revision: J::CRON_REVISION, ..CronOptions::default() },
        ));
        self
    }

    /// Schedules a job on a standard five-field cron expression decided at
    /// runtime and evaluated in UTC:
    /// `.schedule_cron(&expr_from_config, cleanup::job(()))`.
    ///
    /// The handler is registered by this call. When the schedule is known at
    /// compile time, prefer `#[pgqueue::cron("...")]` and
    /// [`WorkerBuilder::register_cron`]. This shorthand uses revision 0 and the
    /// default skip policy; use [`WorkerBuilder::schedule_cron_with_options`]
    /// before changing a persisted definition.
    ///
    /// Cron jobs are deduplicated on
    /// `cron:{job name}` (or the builder's explicit `dedupe_key`), so a
    /// schedule has at most one live job row across current workers — not
    /// merely one per occurrence. Occurrences never overlap and never queue
    /// behind each other: one that comes due while an earlier occurrence is
    /// still live (queued, running, aborting, or waiting out a retry delay) is
    /// skipped with a warning, and the schedule resumes at the next occurrence
    /// after the holder finishes. Job execution remains at least once. The exceptions are those of
    /// [`macro@crate::cron`]: a manual [`crate::Queue::retry_job`] of a terminal occurrence, which
    /// produces a keyless one-off outside the schedule, and a handler that keeps running after its
    /// attempt ended — one that blocks its thread past its timeout, outlives a shutdown, or whose
    /// worker's lease stalled — either of which can run beside the next occurrence.
    ///
    /// The cron expression owns every occurrence's run time, so a builder
    /// carrying [`JobBuilder::delay`] or [`JobBuilder::at`] makes `build()`
    /// fail instead of silently ignoring the override.
    ///
    /// # Schedule rows are durable
    ///
    /// Registering a cron writes a row to `pgqueue.cron_schedules` keyed by its
    /// dedupe key. The sweeper never removes schedules, so a cron deleted from
    /// code stays in [`crate::Queue::cron_schedules`], where it becomes overdue,
    /// until [`crate::Queue::remove_cron_schedule`] removes it. Stop every worker
    /// that still registers the key first, or its next reconciliation pass
    /// recreates the row.
    pub fn schedule_cron<J: JobDefinition>(self, expr: &str, job: JobBuilder<J>) -> Self {
        self.schedule_cron_with_options(expr, job, CronOptions::default())
    }

    /// Schedules a config-driven cron job with an explicit durable revision
    /// and misfire policy. Increase the revision whenever the expression or
    /// job template changes. A template-only revision preserves the durable
    /// cursor; changing the expression starts at its next UTC occurrence.
    ///
    /// Reusing a revision for a different definition is a deploy mistake, but
    /// it never stops the worker: the durable definition wins, this cron is
    /// disabled on this worker, and [`Worker::health`] reports
    /// [`WorkerComponent::Scheduler`] as failed while ordinary jobs keep
    /// flowing. Watch health (or the dashboard) to catch it.
    pub fn schedule_cron_with_options<J: JobDefinition>(
        mut self,
        expr: &str,
        job: JobBuilder<J>,
        options: CronOptions,
    ) -> Self {
        self.ensure_handler::<J>();
        match job.into_cron_template() {
            Ok(template) => self.crons.push((expr.to_string(), template, options)),
            Err(error) if self.error.is_none() => self.error = Some(error),
            Err(_) => {}
        }
        self
    }

    /// Shares a value with handlers via the [`crate::JobState`] extractor.
    pub fn state<T: Clone + Send + Sync + 'static>(mut self, value: T) -> Self {
        self.state.insert(value);
        self
    }

    /// Maximum jobs processed concurrently. Default 10. Zero and anything above
    /// 65,536 are rejected by [`WorkerBuilder::build`] — a worker that would
    /// process nothing is a configuration mistake to report, not one to round up
    /// to 1 behind the caller's back, and every other out-of-range value here is
    /// reported. The upper bound is there because each unit is a spawned task
    /// the worker allocates before it is ready, and it also multiplies how many
    /// payloads one dequeue buffers.
    pub fn concurrency(mut self, concurrency: usize) -> Self {
        self.concurrency = concurrency;
        self
    }

    /// Overrides the periodic loop intervals.
    pub fn timers(mut self, timers: WorkerTimers) -> Self {
        self.timers = timers;
        self
    }

    /// Burst mode: drain currently due work and return instead of running
    /// forever. Future scheduled work, including delayed retries, is left due
    /// for a later worker run, as is a due row another transaction has held a
    /// row lock on for a whole [`WorkerBuilder::dequeue_timeout`].
    /// Requires [`WorkerBuilder::dequeue_timeout`].
    ///
    /// A burst also *ends* on a database it cannot reach, rather than retrying
    /// forever: dequeues that keep failing for a whole
    /// [`WorkerBuilder::dequeue_timeout`] make [`Worker::run_until`] return the
    /// failing [`Error`] instead of `Ok(())`. A queue nobody could read is not
    /// an empty one, and this is the distinction a cron or CI invocation exits
    /// on. The same budget bounds the burst's other ways of silently doing
    /// nothing: registered crons whose reconciliation or publication keeps
    /// failing, a worker lease this worker cannot write — with no live
    /// accepting lease nothing is ever claimable, so waiting longer could only
    /// hang — and an attempt outcome that cannot be recorded, which is left
    /// `running` for recovery. Each fails the run rather than reporting a
    /// drain.
    ///
    /// Three waits can outlast the budget before they fail the run. If another
    /// transaction holds the schedule or the dedupe key of a cron locked, the
    /// burst publishes its other crons, and then waits for a minute, or for the
    /// budget if that is longer. Jobs this worker claimed on a connection that
    /// was lost before the claim was acknowledged have to return to the queue
    /// first, and once there is nothing else to do, the burst waits up to a
    /// minute for them. And if the database stops answering without closing its
    /// connections, the run fails a minute or two after the budget has run out.
    ///
    /// Two lease states are deliberately *not* failures: a cron
    /// superseded by a higher revision is skipped exactly as the continuous
    /// scheduler skips it, and a lease closed by an outside actor while this
    /// worker's heartbeats still land is waited out, because whoever closed
    /// intake can reopen it.
    pub fn burst(mut self, burst: bool) -> Self {
        self.burst = burst;
        self
    }

    /// In burst mode, stop after processing this many jobs even if the queue
    /// isn't drained. Must be greater than zero and requires
    /// [`WorkerBuilder::burst`]; `build()` rejects it otherwise.
    pub fn max_burst_jobs(mut self, max: usize) -> Self {
        self.max_burst_jobs = Some(max);
        self
    }

    /// How long an idle processor waits for work before declaring the queue
    /// drained (burst mode only).
    ///
    /// It bounds the wait for work that is due but *unclaimable* too. The claim
    /// takes candidate rows `FOR UPDATE ... SKIP LOCKED` while the availability
    /// probe beside it does not, so a `queued`, due row that an unrelated open
    /// transaction holds a row lock on — an operator's `SELECT ... FOR UPDATE`,
    /// an uncommitted `UPDATE`, a session simply left idle in a transaction —
    /// reports work no claim can take. A burst worker retries such a row for
    /// this long and then leaves it queued for a later run, so a session like
    /// that delays [`Worker::run_until`] rather than hanging it. That clock
    /// starts at the first fetch that could not take the row and runs alongside
    /// the idle clock above, both of which must elapse, so a burst returns
    /// within roughly twice this after its last claimable job.
    ///
    /// It bounds a run of *failed* dequeues the same way, and for the same
    /// reason: a fetch that never reached the database leaves burst demand
    /// outstanding, so nothing could conclude a drain and `run_until` never
    /// returned at all. Past this long of consecutive failures the burst ends —
    /// as `Err`, not as a drain, so an unreachable database and an empty queue
    /// stay distinguishable to the caller.
    pub fn dequeue_timeout(mut self, timeout: Duration) -> Self {
        self.dequeue_timeout = Some(timeout);
        self
    }

    /// How often an idle worker polls for work. Default 1s.
    ///
    /// Notifications wake a worker for work that is due when it is published, but nothing announces work that
    /// *becomes* due later: a delayed or scheduled job, a retry waiting out its delay, a job a worker without its
    /// handler handed back. An idle worker finds those only when it polls, so they can start up to this late.
    pub fn poll_interval(mut self, interval: Duration) -> Self {
        self.poll_interval = interval;
        self
    }

    /// How long a handler may react to a user abort before its task is forcibly
    /// stopped. Default 1s. Sweeper cancellations, attempt timeouts, and a job
    /// row deleted under a running attempt remain immediate: the row that
    /// granted the attempt its dedupe exclusivity is already gone or has been
    /// handed to another attempt.
    pub fn abort_grace(mut self, grace: Duration) -> Self {
        self.abort_grace = grace;
        self
    }

    /// How long in-flight handlers may finish, and their outcomes be recorded,
    /// after shutdown cancels their cooperative token. Transient failures
    /// writing an outcome are retried inside this window too, so a handler that
    /// succeeded during the drain is not lost to one database blip. When the
    /// grace period expires, the tasks are forcibly stopped and their attempts
    /// are requeued with the attempt refunded — `max_attempts` is raised rather
    /// than `attempts` lowered, so the pair a job displays drifts upward across
    /// restarts that catch it mid-flight (see
    /// [`JobRow::max_attempts`](crate::JobRow)). Default 30s.
    ///
    /// A handler that stops cooperatively may return a [`JobError`] classified
    /// as [`JobErrorKind::Aborted`] to requeue the unfinished attempt with the
    /// same refund. Every other returned error is recorded as the handler's
    /// outcome, even when it happens during this grace period.
    ///
    /// It also bounds shutdown's first durable act — closing this worker's
    /// lease to new work — except that this one step is never given less than
    /// one second, so a zero or very short grace still records the close.
    ///
    /// Shutdown outlasts the grace: the forced stops and their refunded
    /// requeues happen after it, and the steps that follow each have a bound
    /// of their own, so [`Worker::run_until`] can take up to about this grace
    /// plus 22 seconds to return. Give the process at least that long before it
    /// is killed. Kubernetes' default `terminationGracePeriodSeconds` of 30
    /// equals this default grace, so raise one or lower the other; an attempt
    /// killed before its requeue lands is recovered by the sweeper instead,
    /// without the refund.
    pub fn shutdown_grace(mut self, grace: Duration) -> Self {
        self.shutdown_grace = grace;
        self
    }

    /// Arbitrary metadata shown alongside this worker in the dashboard.
    pub fn metadata(mut self, metadata: Value) -> Self {
        self.metadata = Some(metadata);
        self
    }

    /// Runs a configured dashboard server in this worker's process. Requires the
    /// `dashboard` feature.
    ///
    /// Bind failures and dashboard task panics are worker infrastructure
    /// errors. The server starts and stops with [`Worker::run`] or
    /// [`Worker::run_until`]. A later call replaces the previous dashboard.
    ///
    /// The socket is bound before processing starts so address conflicts fail
    /// fast, but requests are served only once the worker is ready: until then
    /// a connection is accepted by the kernel and waits unanswered. Use the
    /// intentionally unauthenticated `/health` endpoint, with a probe timeout,
    /// rather than a TCP-only readiness check.
    /// Multiple workers in one network namespace must use distinct dashboard
    /// addresses or enable the dashboard on only one worker.
    ///
    /// ```no_run
    /// # #[pgqueue::job]
    /// # async fn cleanup(_: ()) {}
    /// # async fn run(queue: pgqueue::Queue) -> anyhow::Result<()> {
    /// let dashboard = pgqueue::Dashboard::new([queue.clone()])
    ///     .basic_auth("admin", "password")
    ///     .serve_on("localhost", 8080);
    /// pgqueue::Worker::builder(queue)
    ///     .register_job(cleanup)
    ///     .dashboard(dashboard)
    ///     .run()
    ///     .await?;
    /// # Ok(())
    /// # }
    /// ```
    #[cfg(feature = "dashboard")]
    pub fn dashboard(mut self, server: DashboardServer) -> Self {
        self.dashboard = Some(server);
        self
    }

    /// Validates, builds, and runs the worker until `SIGINT` or `SIGTERM` (or
    /// until the queue drains in burst mode).
    ///
    /// Use [`WorkerBuilder::build`] when the worker's id, queue, or health
    /// observer is needed before it starts.
    ///
    /// ```no_run
    /// # #[pgqueue::job]
    /// # async fn cleanup(_: ()) {}
    /// # async fn run(queue: pgqueue::Queue) -> Result<(), pgqueue::Error> {
    /// pgqueue::Worker::builder(queue)
    ///     .register_job(cleanup)
    ///     .run()
    ///     .await?;
    /// # Ok(())
    /// # }
    /// ```
    pub async fn run(self) -> Result<(), Error> {
        self.build()?.run().await
    }

    /// Validates, builds, and runs the worker until `shutdown` is cancelled
    /// (or until the queue drains in burst mode).
    ///
    /// Use [`WorkerBuilder::build`] when the worker's id, queue, or health
    /// observer is needed before it starts.
    pub async fn run_until(self, shutdown: CancellationToken) -> Result<(), Error> {
        self.build()?.run_until(shutdown).await
    }

    /// Validates the configuration and builds the worker.
    pub fn build(self) -> Result<Worker, Error> {
        if let Some(error) = self.error {
            return Err(error);
        }
        if self.handlers.is_empty() {
            return Err(Error::Config("no jobs registered on this worker".into()));
        }
        if self.burst && self.dequeue_timeout.is_none() {
            return Err(Error::Config("burst mode requires WorkerBuilder::dequeue_timeout".into()));
        }
        if let Some(max) = self.max_burst_jobs {
            if !self.burst {
                return Err(Error::Config("max_burst_jobs requires WorkerBuilder::burst(true)".into()));
            }
            if max == 0 {
                return Err(Error::Config("max_burst_jobs must be greater than zero".into()));
            }
        }
        if self.concurrency == 0 {
            return Err(Error::Config("worker concurrency must be greater than zero".into()));
        }
        // Bounded, not merely fitted to the `bigint` the dequeue limit is bound
        // as. `run_until_inner` spawns one processor task per unit before it can
        // report readiness, and a task costs on the order of a few kilobytes:
        // 200,000 processors were measured at 856 MiB of RSS, so `i64::MAX` is
        // an allocation loop that ends at the OOM killer. This builder documents
        // that every out-of-range value is reported rather than silently
        // adjusted, and a concurrency no process can host is out of range
        // however well it fits a column. Being the tighter of the two bounds, it
        // is also the only one: everything that reaches it fits `i64` by
        // construction. The ceiling is far above any real worker — the batch a
        // dequeue claims is the idle-processor count, so concurrency is also
        // the multiplier on how many payloads the intake buffer holds.
        if self.concurrency > MAX_WORKER_CONCURRENCY {
            return Err(Error::Config(format!("worker concurrency must not exceed {MAX_WORKER_CONCURRENCY}")));
        }
        // `pgqueue.workers.metadata` is `jsonb`, which cannot hold `\0`. The
        // lease write reports its failure through health and a log rather than
        // to a caller, so metadata carrying one leaves a worker that starts,
        // holds no lease, and — because dequeueing requires a live accepting
        // lease — processes nothing for as long as it runs. `JobRequest` refuses
        // the same byte on the enqueue side.
        if let Some(metadata) = self.metadata.as_ref() {
            validate_json_document("worker metadata", metadata).map_err(Error::Config)?;
        }
        for (name, duration) in [
            ("abort timer", self.timers.abort),
            ("schedule timer", self.timers.schedule),
            ("sweep timer", self.timers.sweep),
            ("worker info timer", self.timers.worker_info),
            ("poll interval", self.poll_interval),
        ] {
            validate_runtime_duration(name, duration, true)?;
        }
        let worker_info_ttl = worker_info_ttl(self.timers.worker_info);
        validate_duration("worker info TTL", worker_info_ttl)?;
        validate_runtime_duration("abort grace", self.abort_grace, false)?;
        validate_runtime_duration("shutdown grace", self.shutdown_grace, false)?;
        if let Some(timeout) = self.dequeue_timeout {
            validate_runtime_duration("dequeue timeout", timeout, true)?;
        }
        let mut crons = Vec::new();
        let mut cron_keys = HashSet::new();
        for (expr, template, options) in self.crons {
            if !self.handlers.contains_key(template.name.as_str()) {
                return Err(Error::Config(format!("cron job {:?} is not registered on this worker", template.name)));
            }
            let entry = JobCronEntry::with_options(&expr, template, options)?;
            if !cron_keys.insert(entry.dedupe_key.clone()) {
                return Err(Error::Config(format!("cron dedupe key {:?} registered more than once", entry.dedupe_key)));
            }
            // A cron whose priority falls outside the queue's dequeue window
            // publishes an occurrence that can never be claimed — and because
            // that occurrence holds the schedule's dedupe key, every later one
            // is skipped as held. The schedule stops after exactly one
            // occurrence, with nothing on health to say so. The builder already
            // holds both halves, so this is a configuration error to report
            // rather than a runtime state to discover.
            let (low, high) = self.queue.database().priorities();
            let priority = entry.template.config.priority;
            if priority < low || priority > high {
                return Err(Error::Config(format!(
                    "cron {:?} has priority {priority}, outside this queue's dequeue range {low}..={high}; \
                     its occurrences could never be claimed",
                    entry.template.name
                )));
            }
            crons.push(entry);
        }

        let health = WorkerHealthReporter::new();

        #[cfg(feature = "dashboard")]
        let dashboard =
            self.dashboard.map(|dashboard| dashboard.into_server_config(Some(health.subscribe()))).transpose()?;

        let database = self.queue.database_handle();
        let finalizer = WorkerFinalizer::new(self.concurrency.min(4));
        let (refunds, pending_refunds) = mpsc::unbounded_channel();
        Ok(Worker {
            inner: Arc::new(WorkerInner {
                queue: self.queue,
                database,
                handlers: self.handlers,
                state: Arc::new(self.state),
                concurrency: self.concurrency,
                timers: self.timers,
                crons,
                burst: self.burst,
                dequeue_timeout: self.dequeue_timeout,
                poll_interval: self.poll_interval,
                abort_grace: self.abort_grace,
                shutdown_grace: self.shutdown_grace,
                metadata: self.metadata,
                #[cfg(feature = "dashboard")]
                dashboard,
                finalize_deadline: self.finalize_deadline,
                lost_claims_timeout: self.lost_claims_timeout,
                cron_pass_timeout: self.cron_pass_timeout,
                #[cfg(feature = "_test")]
                shutdown_timeouts: self.shutdown_timeouts,
                id: Uuid::now_v7(),
                started: OnceLock::new(),
                shutdown_grace_deadline: OnceLock::new(),
                counters: QueueCounters::default(),
                inflight: Mutex::new(HashMap::new()),
                burst_budget: self.max_burst_jobs.map(AtomicUsize::new),
                intake_open: AtomicBool::new(true),
                unhandled_warned_at: Mutex::new(HashMap::new()),
                finalize_failing: Mutex::new(0),
                finalizer,
                refunds,
                health,
            }),
            pending_refunds,
        })
    }
}

/// A job-processing worker bound to one [`Queue`].
///
/// Run workers on Tokio's multi-thread runtime. Timeouts, heartbeats, and
/// shutdown are enforced by tasks that need a runtime thread of their own when
/// a handler blocks one: on the current-thread runtime a single
/// thread-blocking handler stalls every worker loop — the attempt deadline
/// included — until it yields, and blocking work belongs on
/// `tokio::task::spawn_blocking` either way.
pub struct Worker {
    inner: Arc<WorkerInner>,
    /// The other end of [`WorkerInner::refunds`], for [`send_refunds`].
    pending_refunds: mpsc::UnboundedReceiver<PendingRefund>,
}

struct WorkerInner {
    queue: Queue,
    database: Arc<Database>,
    handlers: HashMap<&'static str, TypeErasedJobHandler>,
    state: Arc<JobStateMap>,
    concurrency: usize,
    timers: WorkerTimers,
    crons: Vec<JobCronEntry>,
    burst: bool,
    dequeue_timeout: Option<Duration>,
    poll_interval: Duration,
    abort_grace: Duration,
    shutdown_grace: Duration,
    metadata: Option<Value>,
    #[cfg(feature = "dashboard")]
    dashboard: Option<DashboardServerConfig>,
    /// How long one try at recording an attempt's outcome may stay in flight: [`WORKER_DB_OPERATION_TIMEOUT`], which
    /// only a test shortens.
    finalize_deadline: Duration,
    /// How long a burst waits for its claims on a lost connection; see [`LOST_CLAIMS_TIMEOUT`].
    lost_claims_timeout: Duration,
    /// How long one cron scheduling pass may take, and for how long a burst waits for a lock that a cron needs:
    /// [`WORKER_DB_OPERATION_TIMEOUT`], which only a test shortens.
    cron_pass_timeout: Duration,
    #[cfg(feature = "_test")]
    shutdown_timeouts: WorkerShutdownTimeouts,
    id: Uuid,
    started: OnceLock<std::time::Instant>,
    /// Set as shutdown begins, so finalization writes started during
    /// `shutdown_grace` bound their server lock wait inside the forced-shutdown
    /// window.
    shutdown_grace_deadline: OnceLock<tokio::time::Instant>,
    counters: QueueCounters,
    /// In-flight attempts, keyed by job id *and* attempt number: recovery can
    /// take a row from a live attempt and this worker can then re-claim it as
    /// the next attempt, so the same id is briefly in flight twice. Keying by
    /// id alone let the newcomer overwrite its predecessor's entry, and the
    /// displaced attempt was never asked about again.
    inflight: Mutex<HashMap<(Uuid, i32), WorkerInflightJob>>,
    /// Remaining burst-mode job budget (only meaningful with max_burst_jobs).
    burst_budget: Option<AtomicUsize>,
    /// Whether this worker still takes new work. Every lease write reads it, so
    /// a lease *created* by a heartbeat — the worker's first, or a replacement
    /// for one the sweeper purged while the worker was stalled — starts in the
    /// state the worker is actually in rather than defaulting to accepting.
    intake_open: AtomicBool,
    /// When this worker last warned about claiming each job name it has no
    /// handler for, so a deploy window bouncing many such jobs warns once per
    /// name per [`UNHANDLED_JOB_WARNING_INTERVAL`] instead of once per
    /// bounce. Bounded in [`warn_unhandled_bounce`].
    unhandled_warned_at: Mutex<HashMap<String, std::time::Instant>>,
    /// Attempts whose finalization is failing right now; see [`FinalizeFailure`].
    finalize_failing: Mutex<usize>,
    /// Coalesces concurrent first-try completions into `pgqueue.finish_batch` calls without adding artificial delay.
    finalizer: WorkerFinalizer,
    refunds: mpsc::UnboundedSender<PendingRefund>,
    health: WorkerHealthReporter,
}

impl WorkerInner {
    fn hard_shutdown_timeout(&self) -> Duration {
        #[cfg(feature = "_test")]
        {
            self.shutdown_timeouts.hard_shutdown
        }
        #[cfg(not(feature = "_test"))]
        {
            HARD_SHUTDOWN_TIMEOUT
        }
    }

    fn force_finalize_timeout(&self) -> Duration {
        #[cfg(feature = "_test")]
        {
            self.shutdown_timeouts.force_finalize
        }
        #[cfg(not(feature = "_test"))]
        {
            FORCE_SHUTDOWN_FINALIZE_TIMEOUT
        }
    }

    fn shutdown_write_timeout(&self) -> Duration {
        #[cfg(feature = "_test")]
        {
            self.shutdown_timeouts.shutdown_write
        }
        #[cfg(not(feature = "_test"))]
        {
            SHUTDOWN_WRITE_TIMEOUT
        }
    }

    fn shutdown_step_timeout(&self) -> Duration {
        #[cfg(feature = "_test")]
        {
            self.shutdown_timeouts.shutdown_step
        }
        #[cfg(not(feature = "_test"))]
        {
            SHUTDOWN_STEP_TIMEOUT
        }
    }

    /// How long a burst waits for a lock that a cron needs before it turns to the next cron: two seconds. This outlasts
    /// the publication of a peer. A lock that is held for longer must not hold back the other crons, and is tried again
    /// after them; see [`schedule_burst_crons`].
    fn burst_cron_lock_wait(&self) -> Duration {
        self.cron_pass_timeout / 30
    }

    fn retry_interval(&self) -> Duration {
        #[cfg(feature = "_test")]
        {
            self.shutdown_timeouts.retry_interval
        }
        #[cfg(not(feature = "_test"))]
        {
            RETRY_INTERVAL
        }
    }
}

const MAX_FINISH_BATCH_SIZE: usize = 64;
const MAX_FINISH_BATCH_BYTES: usize = 4 * 1024 * 1024;
/// How long an in-flight batch flusher may run before waiting jobs spawn an additional flusher (up
/// to `max_flushers`). Healthy batches finish in milliseconds, keeping steady-state traffic
/// coalesced onto one flusher while preventing a stalled connection from blocking other finishes.
/// A full batch already waiting does not wait this long: one flusher sends one batch per round trip,
/// so finishes arriving faster than that would only queue behind it.
const FINISH_BATCH_STALL_ESCALATION: Duration = Duration::from_millis(100);

struct WorkerFinalizer {
    state: Mutex<FinalizerState>,
    max_flushers: usize,
}

struct FinalizerState {
    pending: VecDeque<PendingFinish>,
    active_flushers: usize,
    last_batch_started: Option<tokio::time::Instant>,
    closing: bool,
    next_flusher_id: u64,
    flushers: HashMap<u64, JoinHandle<()>>,
}

struct PendingFinish {
    item: DatabaseFinishBatchItem,
    bytes: usize,
    reply: oneshot::Sender<BatchFinishOutcome>,
}

enum BatchFinishOutcome {
    Finished,
    Fallback,
    Failed(Error),
}

impl WorkerFinalizer {
    fn new(max_flushers: usize) -> Self {
        Self {
            state: Mutex::new(FinalizerState {
                pending: VecDeque::new(),
                active_flushers: 0,
                last_batch_started: None,
                closing: false,
                next_flusher_id: 0,
                flushers: HashMap::new(),
            }),
            max_flushers: max_flushers.max(1),
        }
    }

    fn lock_state(&self) -> std::sync::MutexGuard<'_, FinalizerState> {
        self.state.lock().unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    fn try_spawn_flusher(&self, inner: &Arc<WorkerInner>, state: &mut FinalizerState) {
        if state.closing {
            return;
        }
        let behind = state.pending.len() >= MAX_FINISH_BATCH_SIZE
            || state.last_batch_started.is_some_and(|at| at.elapsed() >= FINISH_BATCH_STALL_ESCALATION);
        if state.active_flushers != 0 && (state.active_flushers >= self.max_flushers || !behind) {
            return;
        }
        let Ok(runtime) = tokio::runtime::Handle::try_current() else {
            state.pending.clear();
            return;
        };
        let id = state.next_flusher_id;
        state.next_flusher_id = state.next_flusher_id.wrapping_add(1);
        state.active_flushers += 1;
        state.last_batch_started = Some(tokio::time::Instant::now());
        let handle = runtime.spawn(run_finish_batch_flusher(Arc::clone(inner), id));
        state.flushers.insert(id, handle);
    }

    /// Marks the finalizer closed, clears queued items, and aborts any active batch flushers,
    /// returning their handles so [`WorkerFinalizer::shutdown`] can await completion while drop
    /// paths can fire-and-forget.
    fn abort_all(&self) -> Vec<JoinHandle<()>> {
        let handles = {
            let mut state = self.lock_state();
            state.closing = true;
            state.pending.clear();
            state.flushers.drain().map(|(_, handle)| handle).collect::<Vec<_>>()
        };
        for handle in &handles {
            handle.abort();
        }
        handles
    }

    /// Stops any detached batch flusher still in flight after processors finish draining so no
    /// task or pooled connection outlives `Worker::run`.
    async fn shutdown(&self) {
        for handle in self.abort_all() {
            let _ = handle.await;
        }
    }
}

struct FlusherGuard {
    inner: Arc<WorkerInner>,
    id: u64,
}

impl Drop for FlusherGuard {
    fn drop(&mut self) {
        let mut state = self.inner.finalizer.lock_state();
        state.flushers.remove(&self.id);
        state.active_flushers = state.active_flushers.saturating_sub(1);
        if state.active_flushers == 0 {
            state.last_batch_started = None;
        }
        if !state.pending.is_empty() {
            self.inner.finalizer.try_spawn_flusher(&self.inner, &mut state);
        }
    }
}

fn serialize_finish_result(result: Option<&Value>) -> Result<Option<Cow<'static, str>>, Error> {
    Ok(match result {
        None => None,
        Some(Value::Null) => Some(Cow::Borrowed("null")),
        Some(Value::Object(map)) if map.is_empty() => Some(Cow::Borrowed("{}")),
        Some(value) => Some(Cow::Owned(serde_json::to_string(value)?)),
    })
}

/// Lets the runtime's other tasks run while they keep raising `count`, a few turns at most, and returns once it stops
/// growing or reaches `target`. A count of zero has nothing to wait for.
async fn yield_while_growing(target: usize, count: impl Fn() -> usize) {
    let mut seen = count();
    for _ in 0..8 {
        if seen == 0 || seen >= target {
            return;
        }
        tokio::task::yield_now().await;
        let now = count();
        if now == seen {
            return;
        }
        seen = now;
    }
}

fn drain_pending_finishes(state: &mut FinalizerState) -> Vec<PendingFinish> {
    let mut batch = Vec::new();
    let mut bytes = 0usize;
    while batch.len() < MAX_FINISH_BATCH_SIZE {
        let Some(item) = state.pending.pop_front() else {
            break;
        };
        if item.reply.is_closed() {
            continue;
        }
        if !batch.is_empty() && bytes.saturating_add(item.bytes) > MAX_FINISH_BATCH_BYTES {
            state.pending.push_front(item);
            break;
        }
        bytes = bytes.saturating_add(item.bytes);
        batch.push(item);
    }
    batch
}

async fn run_finish_batch_flusher(inner: Arc<WorkerInner>, id: u64) {
    let _guard = FlusherGuard { inner: Arc::clone(&inner), id };
    loop {
        // While attempts in flight beside these are completing too, so a wave of them shares one
        // `pgqueue.finish_batch` call.
        let target = lock_inflight(&inner.inflight).len().min(MAX_FINISH_BATCH_SIZE);
        yield_while_growing(target, || inner.finalizer.lock_state().pending.len()).await;
        let batch = {
            let mut state = inner.finalizer.lock_state();
            let batch = drain_pending_finishes(&mut state);
            if !batch.is_empty() {
                state.last_batch_started = Some(tokio::time::Instant::now());
            }
            batch
        };
        if batch.is_empty() {
            return;
        }
        let (items, mut replies): (Vec<_>, Vec<_>) =
            batch.into_iter().map(|finish| (finish.item, finish.reply)).unzip();
        // A batch whose jobs all gave up on it gives up its connection too. `finalize` cuts a try short as the grace
        // runs out, and with the pool's connections all held by batches that would never be answered, the next try had
        // none to run on.
        let abandoned = async {
            for reply in &mut replies {
                reply.closed().await;
            }
        };
        let finished = tokio::select! {
            finished = tokio::time::timeout(inner.finalize_deadline, inner.database.finish_batch(inner.id, &items)) => {
                finished
            }
            () = abandoned => continue,
        };
        match finished {
            Ok(Ok(finished)) => {
                let settled = finished.into_iter().collect::<HashSet<_>>();
                for (item, reply) in items.iter().zip(replies) {
                    let outcome = if settled.contains(&(item.id, item.attempts)) {
                        BatchFinishOutcome::Finished
                    } else {
                        BatchFinishOutcome::Fallback
                    };
                    let _ = reply.send(outcome);
                }
            }
            // A database error that refuses the batch rolls back the entire statement. Falling back to
            // single-row guarded finalization lets healthy siblings commit while the offending row
            // surfaces its exact typed SQLSTATE error.
            Ok(Err(error @ Error::Db(sqlx::Error::Database(_)))) if !leaves_in_doubt(&error) => {
                for reply in replies {
                    let _ = reply.send(BatchFinishOutcome::Fallback);
                }
            }
            Ok(Err(error)) => {
                for reply in replies {
                    // Every job of the batch gets the error, which cannot be cloned.
                    let error = match &error {
                        Error::Db(sqlx::Error::PoolClosed) => sqlx::Error::PoolClosed,
                        Error::Db(sqlx::Error::PoolTimedOut) => sqlx::Error::PoolTimedOut,
                        Error::Db(sqlx::Error::Io(io)) => {
                            sqlx::Error::Io(std::io::Error::new(io.kind(), io.to_string()))
                        }
                        error => sqlx::Error::Io(std::io::Error::other(error.to_string())),
                    };
                    let _ = reply.send(BatchFinishOutcome::Failed(error.into()));
                }
            }
            Err(_) => {
                for reply in replies {
                    let error = Error::WorkerTask(DB_OPERATION_DEADLINE_EXCEEDED);
                    let _ = reply.send(BatchFinishOutcome::Failed(error));
                }
            }
        }
    }
}

async fn finish_worker_validated(
    inner: &Arc<WorkerInner>,
    job: &JobRow,
    status: JobStatus,
    result: Option<&Value>,
    error: Option<&str>,
    bound: FinalizeMode,
) -> Result<bool, Error> {
    if !matches!(bound, FinalizeMode::First { .. } | FinalizeMode::Bounded { batched: true, .. }) {
        return inner.database.finish_validated(job, status, result, error, bound).await;
    }
    // Serialize outside the finalizer mutex so large payloads never block concurrent finishers.
    let result_json = serialize_finish_result(result)?;
    let bytes = result_json.as_deref().map_or(0, str::len).saturating_add(error.map_or(0, str::len));
    let (tx, mut rx) = oneshot::channel();
    let closing = {
        let mut state = inner.finalizer.lock_state();
        if state.closing {
            true
        } else {
            let item = DatabaseFinishBatchItem {
                id: job.id,
                attempts: job.attempts,
                status,
                result_json,
                error: error.map(str::to_owned),
            };
            state.pending.push_back(PendingFinish { item, bytes, reply: tx });
            inner.finalizer.try_spawn_flusher(inner, &mut state);
            false
        }
    };
    if closing {
        return inner.database.finish_validated(job, status, result, error, bound).await;
    }
    let outcome = loop {
        if inner.finalizer.max_flushers <= 1 {
            break rx.await;
        }
        match tokio::time::timeout(FINISH_BATCH_STALL_ESCALATION, &mut rx).await {
            Ok(outcome) => break outcome,
            Err(_) => {
                let at_cap = {
                    let mut state = inner.finalizer.lock_state();
                    if !state.pending.is_empty() {
                        inner.finalizer.try_spawn_flusher(inner, &mut state);
                    }
                    state.closing || state.active_flushers >= inner.finalizer.max_flushers
                };
                if at_cap {
                    break rx.await;
                }
            }
        }
    };
    match outcome {
        Ok(BatchFinishOutcome::Finished) => {
            // Not by the batch, which can outlive the wait for it. The next try then finds the job finished and counts
            // it (see `Database::recorded_before`).
            inner.database.count_outcome(status);
            Ok(true)
        }
        Ok(BatchFinishOutcome::Fallback) | Err(_) => {
            inner.database.finish_validated(job, status, result, error, bound).await
        }
        Ok(BatchFinishOutcome::Failed(error)) => Err(error),
    }
}

/// The refund of an attempt a shutdown ended, on its way to [`send_refunds`].
struct PendingRefund {
    refund: DatabaseRefund,
    /// Whether a batch requeued the attempt. Dropped if nobody knows, because the batch's own reply was lost.
    reply: oneshot::Sender<bool>,
}

/// Sends the refunds [`FinalizeWrites::refund`] asks for, those waiting at one time in one statement. Each in a
/// transaction of its own, hundreds of attempts behind a small pool a few milliseconds from PostgreSQL outlasted
/// [`FORCE_SHUTDOWN_FINALIZE_TIMEOUT`], and the sweeper later aborted those left `running` with no attempt to spare.
///
/// A task of the worker's own, so that no attempt that runs out of time takes the others' refunds with it. It ends once
/// `stop` is cancelled, after the batch it is sending.
async fn send_refunds(
    inner: Arc<WorkerInner>,
    mut pending: mpsc::UnboundedReceiver<PendingRefund>,
    stop: CancellationToken,
) {
    let mut own = None;
    let mut batch = Vec::new();
    while stop.run_until_cancelled(pending.recv_many(&mut batch, SHUTDOWN_REQUEUE_BATCH)).await.is_some() {
        // An attempt that gave up waiting asks again in its next try.
        batch.retain(|refund| !refund.reply.is_closed());
        if batch.is_empty() {
            continue;
        }
        let (mut refunds, replies): (Vec<_>, Vec<_>) =
            batch.drain(..).map(|pending| (pending.refund, pending.reply)).unzip();
        let requeued = requeue_together(&inner, &mut refunds, &mut own).await;
        for (refund, reply) in refunds.iter().zip(replies) {
            let requeued = requeued.contains(&(refund.id, refund.attempts));
            if requeued || !refund.in_doubt {
                let _ = reply.send(requeued);
            }
        }
    }
}

/// Sends one batch of refunds and returns the attempts requeued, for the caller to count: none if it failed. A send
/// that lost its reply leaves the refunds in doubt.
///
/// One that failed, most likely with its connection, is sent again on a connection opened for it: the time left would
/// not fit hundreds of refunds sent one at a time, and after a failover, say, every idle connection of the pool may be
/// dead. That connection is left in `own` for the batches that follow. A batch the server refused there goes back to
/// the pool, whose sessions an `after_connect` hook may have given the rights it lacked. So does one that no connection
/// could be opened for: the pool's next connection may work, and is all that sending the refunds one by one would have.
async fn requeue_together(
    inner: &WorkerInner,
    refunds: &mut [DatabaseRefund],
    own: &mut Option<sqlx::PgConnection>,
) -> HashSet<(Uuid, i32)> {
    for open in [false, true, false] {
        // Taken out, so that only a send that worked keeps it.
        let mut connection = own.take();
        if open {
            let connect_timeout = Duration::from_millis(500).min(inner.shutdown_write_timeout());
            connection = inner.database.open_connection(connect_timeout).await.ok();
        }
        let deadline = tokio::time::Instant::now() + inner.shutdown_write_timeout();
        let bound = shutdown_write(inner, deadline, 1, false);
        let requeued = inner.database.requeue_shutdown_batch(refunds, inner.id, bound, connection.as_mut());
        match with_db_deadline_at(deadline, requeued).await {
            Ok(requeued) => {
                *own = connection;
                return requeued;
            }
            Err(error) => {
                for refund in &mut *refunds {
                    refund.in_doubt |= leaves_in_doubt(&error);
                }
                tracing::warn!(%error, jobs = refunds.len(), "failed to requeue jobs together during shutdown");
                if open && !matches!(error, Error::Db(sqlx::Error::Database(_))) {
                    break;
                }
            }
        }
    }
    HashSet::new()
}

struct WorkerHealthStopGuard(Arc<WorkerInner>);

impl Drop for WorkerHealthStopGuard {
    fn drop(&mut self) {
        self.0.finalizer.abort_all();
        self.0.health.stopped();
    }
}

impl Worker {
    /// Starts configuring a worker for the given queue.
    pub fn builder(queue: Queue) -> WorkerBuilder {
        WorkerBuilder {
            queue,
            handlers: HashMap::new(),
            state: JobStateMap::default(),
            concurrency: 10,
            timers: WorkerTimers::default(),
            crons: Vec::new(),
            burst: false,
            max_burst_jobs: None,
            dequeue_timeout: None,
            poll_interval: Duration::from_secs(1),
            abort_grace: DEFAULT_ABORT_GRACE,
            shutdown_grace: Duration::from_secs(30),
            metadata: None,
            #[cfg(feature = "dashboard")]
            dashboard: None,
            finalize_deadline: WORKER_DB_OPERATION_TIMEOUT,
            lost_claims_timeout: LOST_CLAIMS_TIMEOUT,
            cron_pass_timeout: WORKER_DB_OPERATION_TIMEOUT,
            #[cfg(feature = "_test")]
            shutdown_timeouts: WorkerShutdownTimeouts::default(),
            error: None,
        }
    }

    /// This worker's id (UUIDv7, minted at build time).
    pub fn id(&self) -> Uuid {
        self.inner.id
    }

    /// The queue this worker processes.
    pub fn queue(&self) -> &Queue {
        &self.inner.queue
    }

    /// Returns a cloneable observer that remains usable while `run` consumes
    /// the worker.
    pub fn health(&self) -> WorkerHealth {
        self.inner.health.subscribe()
    }

    /// Runs until `SIGINT`/`SIGTERM` (or the queue drains, in burst mode),
    /// then shuts down gracefully.
    pub async fn run(self) -> Result<(), Error> {
        let token = CancellationToken::new();
        let run = self.run_until(token.clone());
        tokio::pin!(run);
        tokio::select! {
            result = &mut run => result,
            _ = wait_for_shutdown_signal() => {
                token.cancel();
                run.await
            }
        }
    }

    /// Runs until `shutdown` is cancelled (or the queue drains, in burst
    /// mode). The embeddable, test-friendly entry point.
    ///
    /// Dropping this future starts the same graceful shutdown in a background
    /// task, so worker infrastructure and in-flight jobs are not abandoned.
    pub async fn run_until(self, shutdown: CancellationToken) -> Result<(), Error> {
        let dropped = CancellationToken::new();
        let drop_guard = dropped.clone().drop_guard();
        let result = tokio::spawn(self.run_until_inner(shutdown, dropped)).await?;
        drop_guard.disarm();
        result
    }

    async fn run_until_inner(self, shutdown: CancellationToken, dropped: CancellationToken) -> Result<(), Error> {
        let inner = self.inner;
        let _health_stop = WorkerHealthStopGuard(inner.clone());
        #[cfg(feature = "dashboard")]
        let bound_dashboard = match before_shutdown(&shutdown, &dropped, bind_dashboard(inner.dashboard.as_ref())).await
        {
            Some(bound) => bound?,
            None => return Ok(()),
        };
        inner.started.get_or_init(std::time::Instant::now);

        tracing::info!(
            worker.id = %inner.id, queue = %inner.queue.name(),
            concurrency = inner.concurrency, burst = inner.burst, "worker starting"
        );
        let mut cron_state = CronSchedulingState::default();
        let period = if inner.burst {
            inner.timers.schedule
        } else {
            schedule_interval(inner.timers.schedule, &inner.crons, Timestamp::now())
        };
        if !inner.crons.is_empty() {
            // A burst exists to have bounded runtime, so its startup reconciliation gets the same `dequeue_timeout`
            // budget its other stalls get: each wedged operation is otherwise entitled to a whole
            // `WORKER_DB_OPERATION_TIMEOUT`, per cron, before the budget the caller configured in milliseconds is even
            // consulted.
            //
            // Every cron therefore starts out unreconciled, and reconciliation takes each one it settles off the list,
            // so an entry the budget cuts off stays queued for the retries the burst scheduler runs under its own
            // budget, and fails the run if they cannot settle it. Left off the list, it was scheduled as though
            // settled, against a stored row it had never upgraded: a pending revision bump read as a definition
            // conflict and disabled the cron, while `run_until` still returned `Ok`.
            cron_state.unreconciled.extend(inner.crons.iter().map(|entry| entry.dedupe_key.clone()));
            let reconcile = async {
                let reconcile = reconcile_all_crons(&inner, &mut cron_state, period);
                match inner.burst.then_some(inner.dequeue_timeout).flatten() {
                    Some(budget) => {
                        let _ = tokio::time::timeout(budget, reconcile).await;
                    }
                    None => reconcile.await,
                }
            };
            if before_shutdown(&shutdown, &dropped, reconcile).await.is_none() {
                return Ok(());
            }
        }
        let mut cron_holder_warned = HashSet::new();
        if inner.burst && !inner.crons.is_empty() {
            let stopping = cron_state.stopping.clone();
            let stop = async {
                wait_for_shutdown_or_drop(&shutdown, &dropped).await;
                stopping.cancel();
            };
            let scheduling = schedule_burst_crons(&inner, &mut cron_holder_warned, &mut cron_state);
            match finish_under_way(stop, inner.shutdown_step_timeout(), scheduling).await {
                _ if stopping.is_cancelled() => return Ok(()),
                // A burst is a cron or CI invocation that exits on this result,
                // and nothing here has written a lease yet, so the failure is
                // the whole answer: a due occurrence that could not be
                // published must not become an exit code of zero.
                Some(Err(error)) => return Err(error),
                _ => {}
            }
        }
        // Held to a heartbeat's deadline, like every renewal after it: one that fails is retried at once, by the
        // heartbeat loop's first tick, and a write stalled on a connection that went silent only held up everything
        // after it.
        let interval = inner.timers.worker_info;
        let startup = write_worker_info_within(&inner, worker_info_ttl(interval), heartbeat_deadline(interval));
        if before_shutdown(&shutdown, &dropped, startup).await.is_none() {
            // The one startup step where "cancelled" does not mean "did not
            // happen": the future is client-side but the INSERT is server-side,
            // so losing the race mid-statement still leaves a committed, live,
            // accepting lease behind. Retire it rather than advertising a
            // worker that is already gone for a full TTL.
            retire_startup_lease(&inner).await;
            return Ok(());
        }

        // The lease is durable from here on. `WorkerShutdown` retires it during
        // an ordinary shutdown, but it does not exist yet, so every early
        // return below has to retire it or this worker keeps advertising itself
        // as live and accepting until the lease TTL expires.
        let listener = inner.database.notify_listener();
        let wakeup = listener.subscribe_wakeup();
        let notification_health = listener.subscribe_health();
        let stop_intake = CancellationToken::new();
        let cooperative_shutdown = CancellationToken::new();
        let force_shutdown = CancellationToken::new();
        let intake = Arc::new(WorkerIntake::new(inner.burst));
        let (fetcher_exit_tx, mut fetcher_exit) = tokio::sync::oneshot::channel();
        if shutdown.is_cancelled() || dropped.is_cancelled() {
            retire_startup_lease(&inner).await;
            return Ok(());
        }
        let fetch_inner = inner.clone();
        let fetch_intake = intake.clone();
        let fetch_stop = stop_intake.clone();
        let mut fetcher = Some(tokio::spawn(async move {
            let outcome = fetch_loop(fetch_inner, fetch_intake, fetch_stop, wakeup).await;
            let _ = fetcher_exit_tx.send(outcome);
        }));
        let stop_refunds = CancellationToken::new();
        let refunds = tokio_util::task::AbortOnDropHandle::new(tokio::spawn(send_refunds(
            inner.clone(),
            self.pending_refunds,
            stop_refunds.clone(),
        )));
        let mut processors = JoinSet::new();
        for _ in 0..inner.concurrency {
            processors.spawn(processor_loop(
                inner.clone(),
                intake.clone(),
                stop_intake.clone(),
                cooperative_shutdown.clone(),
                force_shutdown.clone(),
            ));
        }

        let timer_token = CancellationToken::new();
        let mut timer_tasks = JoinSet::new();
        let timer_inner = inner.clone();
        let notification_token = timer_token.clone();
        timer_tasks.spawn(async move {
            notification_health_loop(timer_inner, notification_token, notification_health).await;
            "notification health loop"
        });
        let timer_inner = inner.clone();
        let abort_stop_intake = stop_intake.clone();
        let abort_token = timer_token.clone();
        timer_tasks.spawn(async move {
            abort_loop(timer_inner, abort_stop_intake, abort_token).await;
            "abort loop"
        });
        let timer_inner = inner.clone();
        // A worker that is stopped leaves the sweeping to others, and the pool to the outcomes of its last jobs.
        let sweep_token = stop_intake.clone();
        timer_tasks.spawn(async move {
            sweep_loop(timer_inner, sweep_token).await;
            "sweep loop"
        });
        let timer_inner = inner.clone();
        let worker_info_token = timer_token.clone();
        timer_tasks.spawn(async move {
            worker_info_loop(timer_inner, worker_info_token).await;
            "worker info loop"
        });
        if !inner.burst && !inner.crons.is_empty() {
            let timer_inner = inner.clone();
            let schedule_token = timer_token.clone();
            cron_state.stop_intake = stop_intake.clone();
            timer_tasks.spawn(async move {
                schedule_loop(timer_inner, schedule_token, cron_holder_warned, cron_state, period).await;
                "schedule loop"
            });
        }
        inner.health.ready();

        #[cfg(feature = "dashboard")]
        let mut dashboard = bound_dashboard.map(DashboardRuntime::start);

        // Wait for a shutdown request, (burst) for every processor to drain,
        // or for a configured dashboard server to fail.
        let mut fetcher_stopped = false;
        // Scoped so the dashboard borrow ends before shutdown stops the server.
        let mut run_error = {
            #[cfg(feature = "dashboard")]
            let dashboard_exit = wait_for_dashboard_exit(&mut dashboard);
            #[cfg(not(feature = "dashboard"))]
            let dashboard_exit = std::future::pending::<Error>();
            tokio::pin!(dashboard_exit);
            let burst_exit = async {
                wait_for_processors(&mut processors, inner.burst).await?;
                // A burst that spent its `max_burst_jobs` may leave jobs queued, but not `running`. The process often
                // ends with it, and a claim still being recovered then cost its job an attempt that never ran, for most
                // jobs the only one.
                let recovered = inner.database.wait_for_recovered_claims(inner.id);
                tokio::time::timeout(inner.lost_claims_timeout, recovered)
                    .await
                    .map_err(|_| Error::WorkerTask(LOST_CLAIMS_ERROR))
            };

            tokio::select! {
            _ = wait_for_shutdown_or_drop(&shutdown, &dropped) => {
                tracing::info!(worker.id = %inner.id, "shutdown requested");
                None
            }
            result = burst_exit => {
                match result {
                    Ok(()) => {
                        tracing::info!(worker.id = %inner.id, "burst complete: queue drained");
                        None
                    }
                    Err(error) => Some(error),
                }
            }
            outcome = &mut fetcher_exit => {
                fetcher_stopped = true;
                // The fetcher only ever names a reason for a burst it ended,
                // see `fetch_loop`; every other exit leaves this `None` and the
                // join below supplies the error.
                outcome.ok().flatten()
            }
            error = wait_for_background_exit(&mut timer_tasks) => {
                Some(error)
            }
                error = &mut dashboard_exit => {
                    tracing::error!(worker.id = %inner.id, %error, "dashboard server failed");
                    Some(error)
                }
            }
        };

        if fetcher_stopped {
            // `fetcher` is `Some` from its spawn above and this is the only
            // `take` before `WorkerShutdown` is built, so the handle is always
            // here to join.
            let joined = match fetcher.take() {
                Some(fetcher) => unexpected_task_exit("fetch loop", fetcher.await),
                None => unreachable!("the fetch loop handle is taken exactly once"),
            };
            // A fetcher that reported *why* it stopped keeps that reason:
            // `unexpected_task_exit` can only say the loop is gone, and "the
            // dequeue failed for a whole `dequeue_timeout`" is the answer a
            // burst caller needs.
            let error = run_error.unwrap_or(joined);
            tracing::error!(worker.id = %inner.id, %error, "worker infrastructure failed");
            run_error = Some(error);
        } else if let Some(error) = run_error.as_ref() {
            tracing::error!(worker.id = %inner.id, %error, "worker infrastructure failed");
        }

        WorkerShutdown {
            intake,
            stop_intake,
            cooperative_shutdown,
            force_shutdown,
            timer_token,
            fetcher,
            processors,
            stop_refunds,
            refunds,
            timer_tasks,
        }
        .run(&inner, &mut run_error)
        .await;

        #[cfg(feature = "dashboard")]
        if let Some(dashboard) = dashboard.as_mut()
            && let Err(error) = dashboard.finish_shutdown().await
        {
            run_error = run_error.or(Some(error));
        }

        tracing::info!(worker.id = %inner.id, "worker stopped");
        match run_error {
            Some(error) => Err(error),
            None => Ok(()),
        }
    }
}

impl std::fmt::Debug for Worker {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Worker")
            .field("id", &self.inner.id)
            .field("queue", &self.inner.queue.name())
            .field("concurrency", &self.inner.concurrency)
            .finish_non_exhaustive()
    }
}

/// The tasks and cancellation tokens the shutdown sequence owns.
///
/// Kept apart from `run_until_inner` so the shutdown phases — close intake,
/// drain processors, stop the finalizer, finish the refunds, stop timers,
/// retire the fetcher, and recover lost claims — can be read and changed
/// without reasoning about startup's early returns.
struct WorkerShutdown {
    intake: Arc<WorkerIntake>,
    stop_intake: CancellationToken,
    cooperative_shutdown: CancellationToken,
    force_shutdown: CancellationToken,
    timer_token: CancellationToken,
    fetcher: Option<JoinHandle<()>>,
    processors: JoinSet<Result<(), Error>>,
    stop_refunds: CancellationToken,
    refunds: tokio_util::task::AbortOnDropHandle<()>,
    timer_tasks: JoinSet<&'static str>,
}

impl WorkerShutdown {
    async fn run(mut self, inner: &Arc<WorkerInner>, run_error: &mut Option<Error>) {
        // Graceful shutdown: stop taking work, signal cooperative cancellation,
        // then force-stop any attempts that outlive the grace period.
        let grace_deadline = tokio::time::Instant::now() + inner.shutdown_grace;
        let _ = inner.shutdown_grace_deadline.set(grace_deadline);
        self.close_intake(inner, grace_deadline).await;

        // A fetcher may be between a committed dequeue and returning its rows
        // to Rust, so keep it alive while processors still own attempts. Its
        // caretaker heartbeats the lease while it drains committed rows. Once
        // processors are done, the outer timeout gives that drain the hard
        // shutdown bound before aborting it and letting the lease expire.
        let release_fetcher_lease = CancellationToken::new();
        let fetcher_abort = self.fetcher.as_ref().map(JoinHandle::abort_handle);
        let fetcher_caretaker = tokio::spawn(finish_fetcher_shutdown(
            inner.clone(),
            self.intake.clone(),
            self.fetcher.take(),
            release_fetcher_lease.clone(),
        ));

        // Closing the intake can outlast a short grace, and the processors get their hard bound from when they are
        // stopped.
        let refunds_deadline = grace_deadline.max(tokio::time::Instant::now()) + inner.hard_shutdown_timeout();
        self.drain_processors(inner, grace_deadline, run_error).await;
        inner.finalizer.shutdown().await;
        self.finish_refunds(refunds_deadline).await;
        self.stop_timers(inner, run_error).await;

        // No processor, refund or timer can mutate a job after this point. The
        // caretaker expires the lease once its fetch/drain side is also done.
        release_fetcher_lease.cancel();
        retire_fetcher(inner, fetcher_caretaker, fetcher_abort, run_error).await;

        // The process often ends with the worker, and with it the recovery of jobs claimed on a connection that was
        // lost. Left `running`, they cost an attempt that never ran, for most jobs the only one.
        let recovered = inner.database.wait_for_recovered_claims(inner.id);
        if tokio::time::timeout(inner.hard_shutdown_timeout(), recovered).await.is_err() {
            tracing::warn!(worker.id = %inner.id, "{LOST_CLAIMS_ERROR}");
            if run_error.is_none() {
                *run_error = Some(Error::WorkerTask(LOST_CLAIMS_ERROR));
            }
        }
    }

    /// Refuses new work locally and durably.
    async fn close_intake(&self, inner: &Arc<WorkerInner>, grace_deadline: tokio::time::Instant) {
        // Before the durable close, so a heartbeat that recreates a purged
        // lease during the drain recreates it closed rather than advertising
        // this worker as taking work again.
        inner.intake_open.store(false, Ordering::Release);
        self.intake.begin_shutdown();
        self.stop_intake.cancel();
        self.cooperative_shutdown.cancel();
        // The grace is the *handler drain* budget, so on its own it is the wrong
        // bound for this one statement: a zero grace — a valid configuration —
        // has already expired when it is constructed, so the durable close was
        // skipped before it was ever issued. A worker that requeues something
        // hid that (`requeue_shutdown` carries `close_intake`, and the final
        // write expires the lease anyway), but an *idle* worker takes neither
        // path and stopped with `accepting = true` on its lease. Harmless while
        // the expiry write lands — every reader of `accepting` also tests
        // `expires_at > now()` — and precisely not harmless when it does not,
        // which is the database blip the grace exists to survive: the worker
        // then advertises itself live and accepting for a whole lease TTL, and
        // the sweeper treats its abandoned attempts as a live owner's.
        //
        // So give it at least `SHUTDOWN_STEP_TIMEOUT`, which is what
        // `retire_startup_lease` already bounds the identical statement by. A
        // longer grace still wins, and `run_until` stays bounded either way.
        let close_deadline = grace_deadline.max(tokio::time::Instant::now() + inner.shutdown_step_timeout());
        match tokio::time::timeout_at(close_deadline, inner.database.stop_worker_intake(inner.id, close_deadline)).await
        {
            Ok(Ok(())) => {}
            Ok(Err(error)) => {
                tracing::error!(worker.id = %inner.id, %error, "failed to close worker intake");
            }
            Err(_) => {
                tracing::warn!(worker.id = %inner.id, "worker intake close exceeded its shutdown deadline");
            }
        }
    }

    /// Lets attempts finish, then force-stops and finally aborts them.
    async fn drain_processors(
        &mut self,
        inner: &Arc<WorkerInner>,
        grace_deadline: tokio::time::Instant,
        run_error: &mut Option<Error>,
    ) {
        if tokio::time::timeout_at(grace_deadline, join_all(&mut self.processors, run_error, false, Result::err))
            .await
            .is_ok()
        {
            return;
        }
        tracing::warn!(worker.id = %inner.id, "grace period expired; force-stopping in-flight jobs");
        self.force_shutdown.cancel();
        if tokio::time::timeout(
            inner.hard_shutdown_timeout(),
            join_all(&mut self.processors, run_error, false, Result::err),
        )
        .await
        .is_err()
        {
            self.processors.abort_all();
            join_all(&mut self.processors, run_error, true, Result::err).await;
            if run_error.is_none() {
                *run_error = Some(Error::WorkerTask("processor shutdown timed out"));
            }
        }
    }

    /// Lets the batch of refunds being sent land, within the bound on the processors. The attempts behind it may have
    /// run out of time and given up on it, but cut off here, it left their jobs `running`.
    async fn finish_refunds(&mut self, deadline: tokio::time::Instant) {
        self.stop_refunds.cancel();
        if tokio::time::timeout_at(deadline, &mut self.refunds).await.is_err() {
            self.refunds.abort();
            let _ = (&mut self.refunds).await;
        }
    }

    /// Stops the timer loops and waits for them. The sweep loop was already told to stop with the intake.
    async fn stop_timers(&mut self, inner: &Arc<WorkerInner>, run_error: &mut Option<Error>) {
        self.timer_token.cancel();
        if tokio::time::timeout(
            inner.shutdown_step_timeout(),
            join_all(&mut self.timer_tasks, run_error, false, |_| None),
        )
        .await
        .is_err()
        {
            tracing::warn!(worker.id = %inner.id, "timer task shutdown timed out");
            self.timer_tasks.abort_all();
            join_all(&mut self.timer_tasks, run_error, true, |_| None).await;
            if run_error.is_none() {
                *run_error = Some(Error::WorkerTask("timer shutdown timed out"));
            }
        }
    }
}

/// Waits for the fetcher caretaker to drain and release the lease, making sure nothing is left detached that could
/// still touch a job row.
async fn retire_fetcher(
    inner: &Arc<WorkerInner>,
    mut caretaker: JoinHandle<Result<(), Error>>,
    fetcher_abort: Option<tokio::task::AbortHandle>,
    run_error: &mut Option<Error>,
) {
    match tokio::time::timeout(inner.hard_shutdown_timeout(), &mut caretaker).await {
        Ok(Ok(Ok(()))) => {}
        Ok(Ok(Err(error))) => {
            tracing::error!(worker.id = %inner.id, %error, "fetcher shutdown failed");
            *run_error = run_error.take().or(Some(error));
        }
        Ok(Err(error)) => {
            tracing::error!(worker.id = %inner.id, %error, "fetcher caretaker failed");
            *run_error = run_error.take().or(Some(Error::Task(error)));
        }
        Err(_) => {
            // Do not leave a detached fetcher or caretaker capable of
            // mutating jobs or refreshing the lease after return.
            if let Some(fetcher_abort) = fetcher_abort {
                fetcher_abort.abort();
                // The recovery of a claim cut off here begins as the fetcher is dropped.
                while !fetcher_abort.is_finished() {
                    tokio::time::sleep(Duration::from_millis(1)).await;
                }
            }
            caretaker.abort();
            let _ = caretaker.await;
            tracing::warn!(
                worker.id = %inner.id,
                "fetcher cleanup timed out; its worker lease will expire"
            );
            if run_error.is_none() {
                *run_error = Some(Error::WorkerTask("fetcher shutdown timed out"));
            }
        }
    }
}

/// Joins every task in `set`. `exit_error` extracts the error a task that ran to completion returned, if its output
/// carries one.
async fn join_all<T: 'static>(
    set: &mut JoinSet<T>,
    run_error: &mut Option<Error>,
    ignore_cancellation: bool,
    exit_error: fn(T) -> Option<Error>,
) {
    while let Some(result) = set.join_next().await {
        let error = match result {
            Ok(output) => match exit_error(output) {
                Some(error) => error,
                None => continue,
            },
            Err(error) if ignore_cancellation && error.is_cancelled() => continue,
            Err(error) => Error::Task(error),
        };
        tracing::error!(%error, "worker task failed during shutdown");
        if run_error.is_none() {
            *run_error = Some(error);
        }
    }
}

async fn wait_for_processors(set: &mut JoinSet<Result<(), Error>>, burst: bool) -> Result<(), Error> {
    while let Some(result) = set.join_next().await {
        result??;
        if !burst {
            return Err(Error::WorkerTask("processor loop"));
        }
    }
    Ok(())
}

async fn wait_for_background_exit(set: &mut JoinSet<&'static str>) -> Error {
    match set.join_next().await {
        Some(Ok(name)) => Error::WorkerTask(name),
        Some(Err(error)) => Error::Task(error),
        None => Error::WorkerTask("background loops"),
    }
}

fn unexpected_task_exit(name: &'static str, result: Result<(), tokio::task::JoinError>) -> Error {
    match result {
        Ok(()) => Error::WorkerTask(name),
        Err(error) => Error::Task(error),
    }
}

/// Resolves when a component is asked to stop, either by its caller's token or
/// by its owning handle being dropped.
pub(crate) async fn wait_for_shutdown_or_drop(shutdown: &CancellationToken, dropped: &CancellationToken) {
    tokio::select! {
        _ = shutdown.cancelled() => {}
        _ = dropped.cancelled() => {}
    }
}

/// Runs one startup step unless the worker is asked to stop first. `None` means
/// the step did not run to completion and the caller must unwind.
///
/// Startup is a sequence of these, so spelling the race out at each step would
/// repeat it once per step — and dropping either branch by mistake would leave
/// startup unresponsive to `run_until` cancellation or to a dropped handle,
/// which no compiler check catches.
async fn before_shutdown<T>(
    shutdown: &CancellationToken,
    dropped: &CancellationToken,
    step: impl Future<Output = T>,
) -> Option<T> {
    tokio::select! {
        biased;
        _ = wait_for_shutdown_or_drop(shutdown, dropped) => None,
        value = step => Some(value),
    }
}

/// Runs `work` to its end, or for at most `limit` more once `stop` resolves. `None` means that it was cut off.
///
/// Cut off at once, a commit under way left nobody to log what it published or recovered, and alerts wait for those
/// lines. One on a connection that has gone silent still goes unlogged, because a stopping worker has no time to find
/// out what became of it.
async fn finish_under_way<T>(
    stop: impl Future<Output = ()>,
    limit: Duration,
    work: impl Future<Output = T>,
) -> Option<T> {
    let mut work = std::pin::pin!(work);
    tokio::select! {
        biased;
        () = stop => tokio::time::timeout(limit, work).await.ok(),
        value = &mut work => Some(value),
    }
}

/// Undoes the startup heartbeat when the worker stops before its fetcher — and
/// with it [`WorkerShutdown`] — exists. Without this, `Queue::workers_page`, the
/// dashboard worker page, and `has_live_workers` all report a live worker that
/// is already gone, and the dequeue path's `accepting` check still lets it
/// claim jobs, until its lease expires.
///
/// Both steps are bounded like every other shutdown database call: `run_until`
/// awaits this, so a wedged backend would otherwise hang it forever.
async fn retire_startup_lease(inner: &Arc<WorkerInner>) {
    inner.intake_open.store(false, Ordering::Release);
    let step = inner.shutdown_step_timeout();
    let deadline = tokio::time::Instant::now() + step;
    match tokio::time::timeout_at(deadline, inner.database.stop_worker_intake(inner.id, deadline)).await {
        Ok(Ok(())) => {}
        Ok(Err(error)) => {
            tracing::error!(
                worker.id = %inner.id, %error,
                "failed to close worker intake while stopping during startup"
            );
        }
        Err(_) => {
            tracing::warn!(
                worker.id = %inner.id,
                "worker intake close timed out while stopping during startup"
            );
        }
    }
    if tokio::time::timeout(step, write_worker_info_within(inner, Duration::ZERO, step)).await.is_err() {
        tracing::warn!(
            worker.id = %inner.id,
            "worker lease expiry timed out while stopping during startup"
        );
    }
}

pub(crate) async fn wait_for_shutdown_signal() {
    #[cfg(unix)]
    {
        let mut sigterm = match tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate()) {
            Ok(signal) => signal,
            Err(error) => {
                tracing::error!(%error, "failed to install SIGTERM handler");
                let _ = tokio::signal::ctrl_c().await;
                return;
            }
        };
        tokio::select! {
            _ = tokio::signal::ctrl_c() => {}
            _ = sigterm.recv() => {}
        }
    }
    #[cfg(not(unix))]
    {
        let _ = tokio::signal::ctrl_c().await;
    }
}

const UNHANDLED_JOB_WARNING_INTERVAL: Duration = Duration::from_secs(60);

/// Warns that this worker claimed a job it has no handler for, at most once
/// per name per [`UNHANDLED_JOB_WARNING_INTERVAL`]: a rolling deploy bounces
/// every claim of a new job type until this worker restarts, and one warning
/// per bounce would bury the log — while a single worker-wide cooldown let
/// one frequent unknown name consume the allowance and reduce every *other*
/// missing name to `debug`. Bounces inside a name's cooldown drop to `debug`.
/// The map is bounded by wholesale reset rather than eviction: past the cap
/// the worst case is one early repeat warning per interval, which is cheaper
/// than tracking recency.
fn warn_unhandled_bounce(inner: &WorkerInner, job: &JobRow) {
    const WARNED_NAMES_CAP: usize = 1024;
    inner.health.failed(WorkerComponent::Dispatch, &format!("no handler registered for claimed job {:?}", job.name));
    let mut warned_at = inner.unhandled_warned_at.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
    if warned_at.len() >= WARNED_NAMES_CAP && !warned_at.contains_key(job.name.as_str()) {
        warned_at.clear();
    }
    let due = warned_at
        .get(job.name.as_str())
        .is_none_or(|last: &std::time::Instant| last.elapsed() >= UNHANDLED_JOB_WARNING_INTERVAL);
    if due {
        warned_at.insert(job.name.clone(), std::time::Instant::now());
        tracing::warn!(
            job.name = %job.name,
            "no handler registered for a claimed job; requeued with an attempt refund \
             (a worker must register every job name enqueued on its queue)"
        );
    } else {
        tracing::debug!(job.name = %job.name, "unhandled job requeued with an attempt refund");
    }
}

#[derive(Clone)]
struct WorkerInflightJob {
    cooperative: CancellationToken,
    force: CancellationToken,
    finished: CancellationToken,
    abort_reason: Arc<OnceLock<WorkerAbortReason>>,
}

#[derive(Clone)]
enum WorkerAbortReason {
    User(String),
    Swept,
    Missing,
    /// The row is no longer this attempt's: recovery requeued it, or it is
    /// running again one attempt further on.
    Superseded,
}

impl WorkerInflightJob {
    /// Asks an attempt to stop. A user abort gets `grace` to clean up
    /// cooperatively; sweeper recovery, a re-claimed row, and a deleted row do
    /// not, because the row that granted the attempt its dedupe exclusivity is
    /// already gone or has been handed to another attempt.
    ///
    /// The reason is recorded once, so the first one to arrive is the one the
    /// attempt is finished under. An immediate reason still has to force-stop
    /// the handler even when it lost that race, though: a user abort already
    /// under way leaves the attempt running for the whole `grace`, and if the
    /// row is deleted or handed to another attempt in that window — which
    /// `Database::abort_stuck_abandoned_batch` does to an `aborting` row whose
    /// failure retention (`failed_ttl_ms`) is `0` — nothing in the database
    /// guards its writes any more. Returning early there was the difference between the immediacy
    /// this and [`WorkerBuilder::abort_grace`] document and a handler that kept
    /// producing side effects to the end of the grace.
    fn request_abort(&self, reason: WorkerAbortReason, grace: Duration) {
        let immediate =
            matches!(reason, WorkerAbortReason::Swept | WorkerAbortReason::Missing | WorkerAbortReason::Superseded);
        if self.abort_reason.set(reason).is_err() && !immediate {
            return;
        }
        self.cooperative.cancel();
        if immediate || grace.is_zero() {
            self.force.cancel();
            return;
        }

        let force = self.force.clone();
        let finished = self.finished.clone();
        tokio::spawn(async move {
            tokio::select! {
                _ = finished.cancelled() => {}
                _ = tokio::time::sleep(grace) => force.cancel(),
            }
        });
    }
}

/// Acquires the in-flight map, recovering it if a panic poisoned the lock.
/// Everything done under this lock is a plain map operation — insert, remove,
/// key collection, and get-and-clone — so a panic cannot leave the map in a
/// broken state and the poisoned data is still valid. Skipping instead would
/// silently degrade aborts with no health signal: an attempt that fails to
/// register can never be aborted, a finished attempt that fails to deregister
/// leaves a stale claim the abort poll asks the database about forever, and a
/// poll that reads an empty snapshot skips the database entirely while
/// reporting the abort component healthy.
fn lock_inflight(
    inflight: &Mutex<HashMap<(Uuid, i32), WorkerInflightJob>>,
) -> std::sync::MutexGuard<'_, HashMap<(Uuid, i32), WorkerInflightJob>> {
    inflight.lock().unwrap_or_else(|poisoned| poisoned.into_inner())
}

/// Removes the in-flight entry even if processing unwinds.
struct WorkerInflightJobGuard<'a> {
    inflight: &'a Mutex<HashMap<(Uuid, i32), WorkerInflightJob>>,
    /// The `(id, attempts)` key this attempt registered under. A dequeue only
    /// ever hands out `attempts + 1`, so the key names this attempt alone and
    /// removing it can never take a later attempt's entry with it.
    key: (Uuid, i32),
    finished: CancellationToken,
}

impl Drop for WorkerInflightJobGuard<'_> {
    fn drop(&mut self) {
        self.finished.cancel();
        lock_inflight(self.inflight).remove(&self.key);
    }
}

#[cfg(test)]
mod worker_inflight_tests {
    use super::*;

    fn entry() -> WorkerInflightJob {
        WorkerInflightJob {
            cooperative: CancellationToken::new(),
            force: CancellationToken::new(),
            finished: CancellationToken::new(),
            abort_reason: Arc::new(OnceLock::new()),
        }
    }

    /// A panic under the inflight lock must not degrade abort handling: a new
    /// attempt must still register (an unregistered attempt can never be
    /// aborted), the abort poll must still see and look up registered
    /// attempts, and a finished attempt's guard must still deregister it (a
    /// stale entry is a claim every poll asks the database about forever) —
    /// all with no health signal that anything was lost.
    #[test]
    fn test_worker_inflight_registry_survives_lock_poisoning() {
        let inflight = Arc::new(Mutex::new(HashMap::new()));
        let poisoner = Arc::clone(&inflight);
        std::thread::spawn(move || {
            let _map = poisoner.lock().unwrap();
            panic!("poison the inflight lock");
        })
        .join()
        .unwrap_err();
        assert!(inflight.is_poisoned());
        // Registration (`process`'s insert) must still land.
        let key = (Uuid::now_v7(), 1);
        lock_inflight(&inflight).insert(key, entry());
        // The abort poll's claims snapshot and per-claim lookup must still
        // see the attempt.
        assert_eq!(lock_inflight(&inflight).keys().copied().collect::<Vec<_>>(), [key]);
        assert!(lock_inflight(&inflight).get(&key).cloned().is_some());
        // The finished attempt's guard must still deregister it.
        drop(WorkerInflightJobGuard { inflight: &inflight, key, finished: CancellationToken::new() });
        assert!(lock_inflight(&inflight).is_empty(), "a finished attempt must be deregistered even after poisoning");
    }
}

enum WorkerFetch {
    Job(Box<JobRow>),
    Stop,
    Drained,
}

enum WorkerAttemptResult {
    Success(Value),
    Errored(JobError),
    Cancelled,
    /// This worker registers no handler for the claimed job's name — a
    /// contract violation (a worker handles every job name in its queue),
    /// tolerated because a rolling deploy produces it transiently. The
    /// finalization gives the attempt back with a refund and a delay.
    Unhandled,
}

enum WorkerProcessResult {
    Complete,
    Retried(JobError),
    /// The row was requeued, but by somebody else — typically the sweeper,
    /// which recovered the attempt while this worker was still finalizing it
    /// and recorded the retry on its own counter. Reported like a retry,
    /// because that is what happened to the job; not counted as one here,
    /// because this worker did not make the transition.
    RetriedElsewhere(JobError),
    Failed(JobError),
    Aborted(JobError),
    /// The row was finished `aborted`, but by somebody else — the sweeper's
    /// recovery, which took the attempt while this worker was still running
    /// it and counted the abort on its own counter. Reported like an abort,
    /// because that is what happened to the job; not counted as one here, for
    /// the reason [`WorkerProcessResult::RetriedElsewhere`] is not.
    AbortedElsewhere(JobError),
    Requeued,
    /// Claimed with no handler registered; given back with a refund and a
    /// delay. Not a retry: the attempt never ran, and the counter must not
    /// say it did.
    Bounced,
    Unconfirmed,
}

/// In-process handoff between the worker's single fetcher and its processor
/// slots: one batched dequeue per wakeup instead of a thundering herd of
/// per-slot `dequeue(1)` statements, each taking a pooled connection and a
/// round trip of its own to claim one row. The dequeue takes no advisory lock —
/// it is a single statement whose candidates are `FOR UPDATE ... SKIP LOCKED`,
/// so concurrent claims never block each other — which is exactly why the cost
/// being saved here is the per-claim round trip and connection, not lock
/// contention.
struct WorkerIntake {
    buffer: Mutex<VecDeque<JobRow>>,
    /// Wakes idle processors when rows are buffered or a burst fetch ends; see
    /// [`WorkerIntake::publish_claimed`] and [`WorkerIntake::finish_fetch`].
    refilled: tokio::sync::Notify,
    /// Wakes the fetcher when a processor goes idle (new demand).
    demand: tokio::sync::Notify,
    /// Processors currently waiting for work — the fetcher's batch size.
    idle: AtomicUsize,
    /// Demand increases monotonically. A new fetch invalidates the last empty result. A burst processor can
    /// only drain after a valid underfilled fetch begun after its demand — one
    /// that either found nothing due, or spent the whole `dequeue_timeout`
    /// unable to claim what it did find.
    demand_generation: AtomicU64,
    drained_generation: AtomicU64,
    /// Idle timeouts already observed by processors that have not yet taken a row or drained.
    waiting_to_drain: AtomicUsize,
    /// A capped burst can have its entire remaining budget reserved by idle processors.
    /// A handler may publish more work or retry, invalidating an earlier empty fetch.
    completion_generation: AtomicU64,
    /// Whether a dequeue sized by the current demand is in flight, from the
    /// snapshot that sized it until its drain classification is recorded in
    /// [`WorkerIntake::finish_fetch`]. Claimed rows may be buffered earlier via
    /// [`WorkerIntake::publish_claimed`], while this flag stays set until the
    /// post-commit probe completes. Both ends are under the buffer lock, as is
    /// a processor's decision to drain, which waits this out.
    ///
    /// A drain proof covers the demand it was taken for, not a dequeue started
    /// after it. A burst processor whose idle timeout ran out while a newer
    /// dequeue — one that counted it — was still claiming used to drain on an
    /// older proof and leave, and the row that dequeue then claimed went into
    /// the buffer with no idle processor left to take it: `running` under this
    /// worker, outside the in-flight registry the abort loop polls, its handler
    /// not started, until a busy slot happened to free up or the sweeper, past
    /// the row's timeout, aborted it as stuck.
    fetching: AtomicBool,
    /// Set under the buffer lock before shutdown so no buffered row can race
    /// from fetcher cleanup into a processor.
    stopping: AtomicBool,
    /// Whether this is a burst worker's intake: the only kind whose idle
    /// processors ever conclude a drain, and so the only one with a reason to
    /// wake a processor that has no row to take.
    burst: bool,
}

impl WorkerIntake {
    fn new(burst: bool) -> Self {
        Self {
            buffer: Mutex::new(VecDeque::new()),
            refilled: tokio::sync::Notify::new(),
            demand: tokio::sync::Notify::new(),
            idle: AtomicUsize::new(0),
            demand_generation: AtomicU64::new(0),
            drained_generation: AtomicU64::new(0),
            waiting_to_drain: AtomicUsize::new(0),
            completion_generation: AtomicU64::new(0),
            fetching: AtomicBool::new(false),
            stopping: AtomicBool::new(false),
            burst,
        }
    }

    /// Acquires the intake buffer, recovering it if a panic poisoned the lock.
    /// Everything done under this lock is a single non-panicking deque or
    /// atomic operation, so a panic cannot leave the buffer in a broken state
    /// and the poisoned data is still valid. Skipping instead would silently
    /// wedge the worker: rows in the buffer are already claimed in the
    /// database, so a `claim` that stops handing them out strands them until
    /// lease-expiry recovery, and a fetcher that stops seeing demand never
    /// dequeues again — all while health keeps reporting `Ready`.
    fn lock_buffer(&self) -> std::sync::MutexGuard<'_, VecDeque<JobRow>> {
        self.buffer.lock().unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    /// An idle processor's look at the intake: a buffered job to claim, or —
    /// for a burst processor whose idle timeout has elapsed — a drain to
    /// conclude, or `None` to keep waiting. Either answer withdraws this
    /// processor's demand under the same buffer lock the fetcher sizes its
    /// dequeues under, giving it a coherent `(buffered, idle)` snapshot, and
    /// a drain is concluded only while no dequeue is in flight (see
    /// [`WorkerIntake::fetching`]): checked apart from that lock, the decision
    /// could interleave with the snapshot that counted this processor.
    fn claim_or_drain(
        &self,
        generation: u64,
        deadline_elapsed: bool,
        budget: Option<&AtomicUsize>,
    ) -> Option<WorkerFetch> {
        let mut buffer = self.lock_buffer();
        if self.stopping.load(Ordering::Acquire) {
            return None;
        }
        if let Some(job) = buffer.pop_front() {
            self.idle.fetch_sub(1, Ordering::AcqRel);
            return Some(WorkerFetch::Job(Box::new(job)));
        }
        if deadline_elapsed
            && !self.fetching.load(Ordering::Acquire)
            && self.drained_generation.load(Ordering::Acquire)
                >= generation.max(self.completion_generation.load(Ordering::Acquire))
        {
            self.idle.fetch_sub(1, Ordering::AcqRel);
            // A peer finishing its job must see either this idle processor or its returned reservation.
            if let Some(budget) = budget {
                budget.fetch_add(1, Ordering::AcqRel);
            }
            return Some(WorkerFetch::Drained);
        }
        None
    }

    /// Fast path for a processor taking an already-buffered job without registering demand or creating timers.
    fn try_claim_buffered(&self) -> Option<JobRow> {
        let (job, notify_demand) = {
            let mut buffer = self.lock_buffer();
            if self.stopping.load(Ordering::Acquire) {
                return None;
            }
            let job = buffer.pop_front()?;
            let idle = self.idle.load(Ordering::Acquire);
            if self.burst && idle > 0 {
                let generation = self.demand_generation.fetch_add(1, Ordering::AcqRel) + 1;
                self.completion_generation.store(generation, Ordering::Release);
            }
            (job, idle > buffer.len())
        };
        if notify_demand {
            self.demand.notify_one();
        }
        Some(job)
    }

    fn register_demand(&self) -> u64 {
        let _buffer = self.lock_buffer();
        let generation = self.demand_generation.fetch_add(1, Ordering::AcqRel) + 1;
        self.idle.fetch_add(1, Ordering::AcqRel);
        generation
    }

    fn peek_unmet_demand(&self) -> usize {
        let buffer = self.lock_buffer();
        self.idle.load(Ordering::Acquire).saturating_sub(buffer.len())
    }

    /// The fetcher's demand snapshot: unmet demand (idle processors minus
    /// already-buffered rows) and the demand generation it was taken at,
    /// coherent under the buffer lock. Nonzero demand starts a fetch, which
    /// the fetcher ends with [`WorkerIntake::finish_fetch`] whatever the
    /// dequeue it sized does.
    fn begin_fetch(&self) -> (usize, u64) {
        let buffer = self.lock_buffer();
        let generation = self.demand_generation.load(Ordering::Acquire);
        let want = self.idle.load(Ordering::Acquire).saturating_sub(buffer.len());
        // A ready notification can otherwise revoke every drain before another runtime
        // thread observes it. Let expired waiters consume this result first. New demand
        // or a handler completion invalidates it immediately, even without a notification.
        if self.burst
            && self.waiting_to_drain.load(Ordering::Acquire) != 0
            && self.drained_generation.load(Ordering::Acquire) == generation
        {
            return (0, generation);
        }
        if want > 0 {
            self.fetching.store(true, Ordering::Release);
        }
        (want, generation)
    }

    /// Buffers rows claimed by the fetch [`WorkerIntake::begin_fetch`] started,
    /// wakes idle processors to take them, and returns how many rows were
    /// buffered. Runs before any post-commit availability probe so processors
    /// can begin executing immediately while [`WorkerIntake::fetching`] remains
    /// set until [`WorkerIntake::finish_fetch`].
    ///
    /// A continuous worker wakes one idle processor per row, and none for an
    /// empty batch. Every idle processor registers with `refilled` before it
    /// looks at the buffer, so each `notify_one` reaches a processor that has
    /// yet to see these rows, or leaves a permit for the next one to register;
    /// a processor that takes a row some other way hands its unconsumed
    /// notification on as it drops it; and `next_job` re-checks the buffer
    /// every `poll_interval` regardless. Waking every idle processor on every
    /// dequeue instead cost each of them a wakeup, a turn at the buffer's lock
    /// and fresh timers, whatever the dequeue buffered — twice over for an
    /// underfilled one, whose drain proof woke them all again, although only a
    /// burst ever reads a proof — so CPU per job grew with concurrency: 200
    /// no-op jobs a second took 3.4 cores at a concurrency of 1,000, against
    /// 0.09 at 10.
    ///
    /// A burst worker wakes every idle processor so none waits on stale state.
    fn publish_claimed(&self, jobs: Vec<JobRow>) -> usize {
        let fetched = jobs.len();
        if fetched == 0 {
            return 0;
        }
        {
            let mut buffer = self.lock_buffer();
            buffer.extend(jobs);
        }
        if self.burst {
            self.refilled.notify_waiters();
        } else {
            for _ in 0..fetched {
                self.refilled.notify_one();
            }
        }
        fetched
    }

    /// Ends the fetch [`WorkerIntake::begin_fetch`] started: records any drain
    /// proof and clears [`WorkerIntake::fetching`] in the same critical
    /// section, then wakes idle burst processors whose idle timeout may be
    /// waiting on nothing but this fetch ending.
    fn finish_fetch(&self, drained: Option<u64>) {
        {
            let _buffer = self.lock_buffer();
            // Publish the classification before waking any burst processor waiting to drain.
            if self.burst {
                self.drained_generation.store(drained.unwrap_or(0), Ordering::Release);
            }
            self.fetching.store(false, Ordering::Release);
        }
        if self.burst {
            self.refilled.notify_waiters();
        }
    }

    #[cfg(test)]
    fn end_fetch(&self, jobs: Vec<JobRow>, drained: Option<u64>) -> usize {
        let fetched = self.publish_claimed(jobs);
        self.finish_fetch(drained);
        fetched
    }

    fn withdraw_demand(&self) {
        let _buffer = self.lock_buffer();
        self.idle.fetch_sub(1, Ordering::AcqRel);
    }

    fn begin_shutdown(&self) {
        let _buffer = self.lock_buffer();
        self.stopping.store(true, Ordering::Release);
    }
}

#[cfg(test)]
mod worker_intake_tests {
    use crate::job::JobRetryBackoff;

    use super::*;

    fn buffered_job() -> JobRow {
        JobRow {
            id: Uuid::now_v7(),
            dedupe_key: None,
            queue: "default".to_string(),
            name: "buffered".to_string(),
            payload: Value::Null,
            status: JobStatus::Running,
            priority: 0,
            attempts: 1,
            refunds: 0,
            max_attempts: 1,
            timeout_ms: None,
            retry_delay_ms: 0,
            backoff: JobRetryBackoff::None,
            result_ttl_ms: None,
            failed_ttl_ms: None,
            scheduled_at: Timestamp::now(),
            enqueued_at: Timestamp::now(),
            started_at: None,
            touched_at: None,
            completed_at: None,
            expires_at: None,
            result: None,
            error: None,
            meta: Value::Null,
            worker_id: None,
            kind: "job".to_string(),
            cron_expr: None,
            retried_at: None,
        }
    }

    /// A panic under the intake lock must not wedge the worker. Rows in the
    /// buffer are already claimed in the database, so a `claim` that stops
    /// handing them out strands them until lease-expiry recovery, and a fetcher
    /// that stops seeing demand never dequeues again — all while the worker
    /// keeps running and reports itself healthy.
    #[test]
    fn test_worker_intake_keeps_moving_jobs_after_lock_poisoning() {
        let intake = Arc::new(WorkerIntake::new(false));
        // One processor goes idle; the fetcher buffers a row for it.
        let generation = intake.register_demand();
        intake.buffer.lock().unwrap().push_back(buffered_job());
        let poisoner = Arc::clone(&intake);
        std::thread::spawn(move || {
            let _buffer = poisoner.buffer.lock().unwrap();
            panic!("poison the intake lock");
        })
        .join()
        .unwrap_err();
        assert!(intake.buffer.is_poisoned());
        // The processor must still receive the buffered, database-claimed row,
        // and taking it must keep the fetcher's demand snapshot coherent.
        let job = intake.claim_or_drain(generation, false, None);
        assert!(matches!(job, Some(WorkerFetch::Job(_))), "a buffered, database-claimed job must remain claimable");
        assert_eq!(intake.begin_fetch(), (0, generation));
        // The fetcher must keep seeing new demand, not a permanent zero.
        let next_generation = intake.register_demand();
        assert_eq!(next_generation, generation + 1);
        assert_eq!(intake.begin_fetch(), (1, next_generation));
        // The fetcher must still buffer rows it dequeued, and shutdown must
        // still freeze intake so no buffered row can race from fetcher cleanup
        // into a processor.
        assert_eq!(intake.end_fetch(vec![buffered_job()], None), 1);
        intake.begin_shutdown();
        assert!(
            intake.claim_or_drain(next_generation, true, None).is_none(),
            "intake must stop handing out jobs once shutdown began"
        );
        assert_eq!(intake.lock_buffer().len(), 1, "the frozen row stays buffered for the shutdown drain to requeue");
    }

    /// A burst processor's drain proof covers the demand it was taken for, not a dequeue that counted the processor
    /// after it. Concluded while that dequeue was in flight, the drain left its row in the buffer with no idle
    /// processor to take it; it has to wait for the dequeue to land and take the row, and may drain only once one
    /// comes back empty.
    #[test]
    fn test_a_burst_processor_does_not_drain_while_a_fetch_that_counted_it_is_in_flight() {
        let intake = WorkerIntake::new(true);
        let generation = intake.register_demand();
        // An earlier fetch found nothing due, so only the idle timeout stood between this processor and a drain.
        intake.drained_generation.fetch_max(generation, Ordering::AcqRel);

        // A new job is due and the fetcher's next dequeue counts this processor.
        assert_eq!(intake.begin_fetch(), (1, generation));
        assert!(
            intake.claim_or_drain(generation, true, None).is_none(),
            "a processor counted by a dequeue still in flight must wait for it rather than drain"
        );
        assert_eq!(intake.end_fetch(vec![buffered_job()], None), 1);
        assert!(matches!(intake.claim_or_drain(generation, true, None), Some(WorkerFetch::Job(_))));
        assert_eq!(intake.idle.load(Ordering::Acquire), 0);

        // Idle again. Only a new, confirmed empty result can settle this demand.
        let generation = intake.register_demand();
        intake.drained_generation.fetch_max(generation, Ordering::AcqRel);
        assert_eq!(intake.begin_fetch(), (1, generation));
        assert!(intake.claim_or_drain(generation, true, None).is_none());
        assert_eq!(intake.end_fetch(Vec::new(), None), 0);
        // An empty batch can also mean a failed dequeue, a closed lease or locked work.
        assert!(intake.claim_or_drain(generation, true, None).is_none(), "a prior empty fetch is stale");
        intake.end_fetch(Vec::new(), Some(generation));
        assert!(matches!(intake.claim_or_drain(generation, true, None), Some(WorkerFetch::Drained)));
        assert_eq!(intake.idle.load(Ordering::Acquire), 0, "a drained processor withdraws its demand");
        // Without its idle timeout elapsed, nothing ever drains.
        let generation = intake.register_demand();
        intake.drained_generation.fetch_max(generation, Ordering::AcqRel);
        assert!(intake.claim_or_drain(generation, false, None).is_none());
    }

    type Waiter<'a> = std::pin::Pin<Box<tokio::sync::futures::Notified<'a>>>;

    /// `count` idle processors waiting for a refill, each registered with the intake's `Notify` as `next_job` registers
    /// one before it looks at the buffer.
    fn idle_processors(intake: &WorkerIntake, count: usize) -> Vec<Waiter<'_>> {
        let mut waiters: Vec<Waiter<'_>> = (0..count).map(|_| Box::pin(intake.refilled.notified())).collect();
        for waiter in &mut waiters {
            waiter.as_mut().enable();
        }
        waiters
    }

    /// Polls each waiter once, counting the ones a notification has woken.
    fn woken(waiters: &mut [Waiter<'_>]) -> usize {
        let mut context = std::task::Context::from_waker(std::task::Waker::noop());
        waiters.iter_mut().map(|waiter| waiter.as_mut().poll(&mut context)).filter(|poll| poll.is_ready()).count()
    }

    /// A continuous worker's fetch wakes one idle processor per row it buffered, and none for a fetch that buffered
    /// nothing. Every fetch used to wake every idle processor, so each dequeue cost each of them a wakeup, a turn at
    /// the buffer's lock and a fresh timer — twice over for an underfilled batch, whose drain proof woke them all again
    /// although only a burst ever reads one — and a worker's CPU per job grew with its concurrency: 200 no-op jobs a
    /// second cost 3.4 cores at a concurrency of 1,000.
    #[test]
    fn test_a_continuous_fetch_wakes_one_idle_processor_per_row() {
        let intake = WorkerIntake::new(false);
        let mut waiters = idle_processors(&intake, 64);
        assert_eq!(intake.end_fetch(vec![buffered_job()], None), 1);
        assert_eq!(woken(&mut waiters), 1, "one buffered row is work for one idle processor");
        drop(waiters);

        let mut waiters = idle_processors(&intake, 64);
        assert_eq!(intake.end_fetch(Vec::new(), None), 0);
        intake.end_fetch(Vec::new(), Some(intake.register_demand()));
        assert_eq!(
            woken(&mut waiters),
            0,
            "an empty fetch has nothing for an idle processor to take, and no continuous one acts on a drain proof"
        );
        drop(waiters);

        let mut waiters = idle_processors(&intake, 64);
        assert_eq!(intake.end_fetch(vec![buffered_job(), buffered_job(), buffered_job()], None), 3);
        assert_eq!(woken(&mut waiters), 3);
    }

    /// A burst processor whose idle timeout has run out may be waiting on nothing but the fetch that counted it — no
    /// row of its own to be woken for — so on a burst worker every fetch's end, and every drain proof, wakes every idle
    /// processor to re-check.
    #[test]
    fn test_a_burst_fetch_wakes_every_idle_processor_to_recheck_its_drain() {
        let intake = WorkerIntake::new(true);
        let generation = intake.register_demand();
        // An earlier fetch found nothing due; a newer one, which counted this processor, is still in flight.
        intake.end_fetch(Vec::new(), Some(generation));
        assert_eq!(intake.begin_fetch(), (1, generation));
        let mut waiters = idle_processors(&intake, 8);
        assert!(intake.claim_or_drain(generation, true, None).is_none(), "the fetch in flight must be waited out");
        assert_eq!(intake.end_fetch(Vec::new(), None), 0);
        assert_eq!(woken(&mut waiters), 8, "the fetch's end is what a processor waiting to drain waits for");
        assert!(intake.claim_or_drain(generation, true, None).is_none());
        intake.end_fetch(Vec::new(), Some(generation));
        assert!(matches!(intake.claim_or_drain(generation, true, None), Some(WorkerFetch::Drained)));
        drop(waiters);

        let mut waiters = idle_processors(&intake, 8);
        intake.end_fetch(Vec::new(), Some(intake.register_demand()));
        assert_eq!(woken(&mut waiters), 8, "and so is a drain proof");
        // Simulate the fetcher winning the race against the woken processor on another thread.
        intake.waiting_to_drain.store(1, Ordering::Release);
        assert_eq!(intake.begin_fetch().0, 0, "a hint revoked the proof before an expired waiter ran");
        let new_generation = intake.register_demand();
        assert_eq!(intake.begin_fetch(), (2, new_generation), "new demand must be serviced");
    }

    #[derive(Clone, Copy)]
    struct NoopJob;
    impl JobType for NoopJob {
        type Args = ();
        type Output = ();
        const NAME: &'static str = "noop";
        fn config() -> crate::JobConfig {
            crate::JobConfig::default()
        }
        fn erased() -> TypeErasedJobHandler {
            TypeErasedJobHandler::new::<Self>(|_| Box::pin(async { Ok(serde_json::json!(null)) }))
        }
    }
    impl JobDefinition for NoopJob {}

    /// A worker with a due cron for each of `keys`, and what it remembers of having reconciled them.
    async fn with_due_crons(
        pool: &sqlx::PgPool,
        keys: &[String],
        pass_timeout: Duration,
    ) -> (Worker, CronSchedulingState) {
        // Two connections, so that it publishes one cron at a time.
        let own = sqlx::postgres::PgPoolOptions::new()
            .max_connections(2)
            .connect_lazy_with(pool.connect_options().as_ref().clone());
        let queue = Queue::builder("postgres://unused").pool(own).connect().await.unwrap();
        let options = crate::CronOptions { revision: 1, misfire: crate::CronMisfirePolicy::FireOnce };
        let mut worker =
            Worker::builder(queue).with_cron_pass_timeout(pass_timeout).dequeue_timeout(Duration::from_secs(1));
        for key in keys {
            let job = JobBuilder::<NoopJob>::new(()).dedupe_key(key);
            worker = worker.schedule_cron_with_options("0 0 1 1 *", job, options);
        }
        let worker = worker.build().unwrap();
        let mut state =
            CronSchedulingState { unreconciled: keys.iter().cloned().collect(), ..CronSchedulingState::default() };
        reconcile_all_crons(&worker.inner, &mut state, Duration::from_secs(1)).await;
        assert!(state.unreconciled.is_empty());
        sqlx::query("UPDATE pgqueue.cron_schedules SET next_run_at = now()").execute(pool).await.unwrap();
        (worker, state)
    }

    /// Has PostgreSQL run `statements` before each publication.
    async fn before_publications(pool: &sqlx::PgPool, statements: &str) {
        let trigger = format!(
            "CREATE FUNCTION before_publication() RETURNS trigger LANGUAGE plpgsql AS $$
             BEGIN {statements} RETURN NEW; END $$;
             CREATE TRIGGER before_publication BEFORE INSERT ON pgqueue.jobs
             FOR EACH ROW EXECUTE FUNCTION before_publication()"
        );
        sqlx::raw_sql(sqlx::AssertSqlSafe(trigger)).execute(pool).await.unwrap();
    }

    /// Runs the scheduling of a burst that has to give up. Returns why it did, and what it published.
    async fn failed_burst(worker: &Worker, state: &mut CronSchedulingState) -> (&'static str, Vec<String>) {
        let mut warned = HashSet::new();
        let burst = schedule_burst_crons(&worker.inner, &mut warned, state);
        let result = tokio::time::timeout(Duration::from_secs(60), burst).await.expect("the burst did not end");
        let Err(Error::WorkerTask(reason)) = result else { panic!("it published every cron: {result:?}") };
        let published = sqlx::query_scalar::<_, String>("SELECT dedupe_key FROM pgqueue.jobs")
            .fetch_all(worker.inner.database.pool())
            .await;
        (reason, published.unwrap())
    }

    /// Enough locked crons to fill each pass of a burst, and a free one. Returns the transaction that holds the locks.
    async fn with_locked_crons(
        pool: &sqlx::PgPool,
    ) -> (Worker, CronSchedulingState, sqlx::Transaction<'static, sqlx::Postgres>) {
        let keys = (0..40).map(|index| format!("held-{index}")).chain(["free".into()]).collect::<Vec<_>>();
        let (worker, state) = with_due_crons(pool, &keys, Duration::from_secs(3)).await;
        let mut holder = pool.begin().await.unwrap();
        sqlx::query("SELECT 1 FROM pgqueue.cron_schedules WHERE dedupe_key <> 'free' FOR UPDATE")
            .execute(&mut *holder)
            .await
            .unwrap();
        (worker, state, holder)
    }

    /// Locked crons do not keep a burst from one that has to be reconciled first.
    #[sqlx::test(migrations = "./migrations")]
    async fn test_locked_crons_leave_a_burst_time_to_reconcile_another(pool: sqlx::PgPool) {
        let (worker, mut state, _holder) = with_locked_crons(&pool).await;
        // As a connection that was lost during its publication leaves it.
        state.unreconciled.insert("free".into());
        let (reason, published) = failed_burst(&worker, &mut state).await;
        assert!(reason.contains("locks"), "{reason}");
        assert_eq!(state.contended.len(), 40, "a locked cron was never tried");
        assert_eq!(published, ["free"]);
    }

    /// Nor do they use up the `dequeue_timeout` in which a burst repeats a cron that failed. A pass that they fill
    /// takes longer than that.
    #[sqlx::test(migrations = "./migrations")]
    async fn test_a_burst_repeats_a_cron_that_failed_in_a_pass_full_of_locked_ones(pool: sqlx::PgPool) {
        let (worker, mut state, _holder) = with_locked_crons(&pool).await;
        // As earlier passes leave the others, so that this one comes first and their locks are no progress.
        state.contended = (0..40).map(|index| (format!("held-{index}"), 1)).collect();
        state.ever_contended = (0..40).map(|index| (format!("held-{index}"), false)).collect();
        sqlx::query("CREATE SEQUENCE publications").execute(&pool).await.unwrap();
        let refuse_first = "IF nextval('publications') = 1 THEN RAISE EXCEPTION 'refused'; END IF;";
        before_publications(&pool, refuse_first).await;
        let (reason, published) = failed_burst(&worker, &mut state).await;
        assert!(reason.contains("locks"), "{reason}");
        assert_eq!(published, ["free"]);
    }

    /// A cron that fails is reconciled before its next try. That passed for the end of its trouble, so one that always
    /// failed got a new `dequeue_timeout` each time, and the burst never ended.
    #[sqlx::test(migrations = "./migrations")]
    async fn test_a_burst_gives_up_on_a_cron_that_keeps_failing(pool: sqlx::PgPool) {
        let (worker, mut state) = with_due_crons(&pool, &["slow".into()], Duration::from_secs(3)).await;
        // So slowly that no time is left to reconcile it in the same pass.
        before_publications(&pool, "PERFORM pg_sleep(2.6); RAISE EXCEPTION 'refused';").await;
        let (reason, _) = failed_burst(&worker, &mut state).await;
        assert!(reason.contains("failed"), "{reason}");
    }

    /// Nor may it count as progress in a pass in which others fail. Progress lets a burst go on whatever its budget,
    /// and two that failed in turn would have kept it going for good.
    #[sqlx::test(migrations = "./migrations")]
    async fn test_a_failing_pass_makes_no_progress_by_reconciling_a_failed_cron(pool: sqlx::PgPool) {
        let (worker, mut state) = with_due_crons(&pool, &["old".into(), "new".into()], Duration::from_secs(60)).await;
        let through = worker.inner.database.now().await.unwrap();
        let pass = async |state: &mut CronSchedulingState| {
            let mut warned = HashSet::new();
            let outcome = run_cron_pass(&worker.inner, &mut warned, state, Some(through), Duration::from_secs(1)).await;
            assert!(!outcome.unfinished && state.unreconciled.is_empty());
            (outcome.failing, outcome.advance_again)
        };
        before_publications(&pool, "RAISE EXCEPTION 'refused';").await;
        state.unreconciled.insert("old".into());
        assert_eq!(pass(&mut state).await, (true, true), "a cron that was reconciled for the first time has its turn");
        state.unreconciled.insert("old".into());
        state.unpublished = HashSet::from(["old".into()]);
        assert_eq!(pass(&mut state).await, (true, false));

        // One that is published, by whichever worker, is out of trouble.
        assert_eq!(state.unpublished.len(), 2);
        sqlx::query("DROP TRIGGER before_publication ON pgqueue.jobs").execute(&pool).await.unwrap();
        assert_eq!(pass(&mut state).await, (false, true));
        assert!(state.unpublished.is_empty());
        state.unpublished.insert("old".into());
        assert_eq!(pass(&mut state).await, (false, false));
        assert!(state.unpublished.is_empty());
    }

    /// A burst that has recovered from one failure gets the whole `dequeue_timeout` for the next. It used to run from
    /// the start of the burst.
    #[sqlx::test(migrations = "./migrations")]
    async fn test_a_burst_gets_a_new_dequeue_timeout_once_it_has_recovered(pool: sqlx::PgPool) {
        let keys = ["early".into(), "late".into()];
        let (worker, mut state) = with_due_crons(&pool, &keys, Duration::from_secs(60)).await;
        sqlx::raw_sql("CREATE SEQUENCE early; CREATE SEQUENCE late").execute(&pool).await.unwrap();
        // "early" fails at first. A second later it is published, and "late", which was locked so far, fails.
        let trouble = "CASE NEW.dedupe_key || nextval(NEW.dedupe_key::regclass)
                           WHEN 'early1', 'late3' THEN RAISE EXCEPTION 'refused';
                           WHEN 'late1', 'late2' THEN RAISE lock_not_available;
                           ELSE NULL;
                       END CASE;";
        before_publications(&pool, trouble).await;
        schedule_burst_crons(&worker.inner, &mut HashSet::new(), &mut state).await.unwrap();
        let published = sqlx::query_scalar::<_, i64>("SELECT count(*) FROM pgqueue.jobs").fetch_one(&pool).await;
        assert_eq!(published.unwrap(), 2);
    }

    /// So does one whose cron fails, waits for a lock as it is reconciled, and fails again. The wait used to count too.
    #[sqlx::test(migrations = "./migrations")]
    async fn test_a_burst_gets_a_new_dequeue_timeout_after_a_wait_for_a_lock(pool: sqlx::PgPool) {
        let (worker, mut state) = with_due_crons(&pool, &["refused".into()], Duration::from_secs(60)).await;
        before_publications(&pool, "IF nextval('publications') < 3 THEN RAISE EXCEPTION 'refused'; END IF;").await;
        // Two reconciliations find the lock, a second apart.
        let locks = "CREATE SEQUENCE publications; CREATE SEQUENCE reconciliations;
                     CREATE FUNCTION before_reconciliation() RETURNS trigger LANGUAGE plpgsql AS $$
                     BEGIN IF nextval('reconciliations') < 3 THEN RAISE lock_not_available; END IF; RETURN NEW; END $$;
                     CREATE TRIGGER before_reconciliation BEFORE INSERT ON pgqueue.cron_schedules
                     FOR EACH ROW EXECUTE FUNCTION before_reconciliation()";
        sqlx::raw_sql(locks).execute(&pool).await.unwrap();
        schedule_burst_crons(&worker.inner, &mut HashSet::new(), &mut state).await.unwrap();
        let published = sqlx::query_scalar::<_, i64>("SELECT count(*) FROM pgqueue.jobs").fetch_one(&pool).await;
        assert_eq!(published.unwrap(), 1);
    }

    /// However small its budget, a burst that one cron fails still tries another that it has only just reconciled.
    #[sqlx::test(migrations = "./migrations")]
    async fn test_a_failing_burst_still_publishes_a_cron_it_has_just_reconciled(pool: sqlx::PgPool) {
        let keys = ["refused".into(), "reconciled".into()];
        let (mut worker, mut state) = with_due_crons(&pool, &keys, Duration::from_secs(60)).await;
        Arc::get_mut(&mut worker.inner).unwrap().dequeue_timeout = Some(Duration::from_nanos(1));
        // As a start-up that met a lock leaves it.
        state.unreconciled.insert("reconciled".into());
        before_publications(&pool, "IF NEW.dedupe_key = 'refused' THEN RAISE EXCEPTION 'refused'; END IF;").await;
        let (reason, published) = failed_burst(&worker, &mut state).await;
        assert!(reason.contains("failed"), "{reason}");
        assert_eq!(published, ["reconciled"]);
    }

    /// Locks are progress of a pass that leaves crons out, because the next one reaches others. Crons that meet a lock
    /// and fail in turn would offer new ones forever, so only the first that each meets counts, in either step.
    #[sqlx::test(migrations = "./migrations")]
    async fn test_only_the_first_lock_of_a_cron_is_progress_of_a_burst(pool: sqlx::PgPool) {
        const CRONS: usize = 30;
        let keys = (0..CRONS).map(|index| format!("cron-{index}")).collect::<Vec<_>>();
        // The waits for these locks fill more than a pass.
        let (worker, mut state) = with_due_crons(&pool, &keys, Duration::from_millis(1500)).await;
        let mut holder = pool.begin().await.unwrap();
        sqlx::query("SELECT 1 FROM pgqueue.cron_schedules FOR UPDATE").execute(&mut *holder).await.unwrap();
        let through = worker.inner.database.now().await.unwrap();
        let makes_progress = async |state: &mut CronSchedulingState| {
            let mut warned = HashSet::new();
            for _ in 0..10 {
                let met = state.contended.clone();
                let pass = run_cron_pass(&worker.inner, &mut warned, state, Some(through), Duration::from_secs(1));
                let outcome = pass.await;
                assert!(outcome.unfinished);
                // One that a slow machine cut off, or left no time for any cron, says nothing about locks.
                if !outcome.failing && state.contended != met {
                    return outcome.advance_again;
                }
            }
            panic!("no pass met a lock");
        };
        for (step, unreconciled) in [("publishing", Vec::new()), ("reconciling", keys)] {
            state.unreconciled.extend(unreconciled);
            let all = state.ever_contended.len() + CRONS;
            while state.ever_contended.len() < all {
                assert!(makes_progress(&mut state).await, "{step}: the crons left out were not tried at once");
            }
            // As their failures since then leave them.
            state.contended.clear();
            assert!(!makes_progress(&mut state).await, "{step}: locks met before were taken for progress");
        }
    }

    /// A pass can spend nearly all its time on finding out which crons are due. It then tries none of them, which is no
    /// failure of theirs, but a burst that ended there would leave them unpublished and say that all went well.
    #[sqlx::test(migrations = "./migrations")]
    async fn test_a_burst_goes_on_after_a_pass_with_no_time_for_any_cron(pool: sqlx::PgPool) {
        let (worker, mut state) = with_due_crons(&pool, &["late".into()], WORKER_DB_OPERATION_TIMEOUT).await;
        let mut holder = pool.begin().await.unwrap();
        sqlx::query("LOCK TABLE pgqueue.cron_schedules IN ACCESS EXCLUSIVE MODE").execute(&mut *holder).await.unwrap();
        let mut warned = HashSet::new();
        let burst = schedule_burst_crons(&worker.inner, &mut warned, &mut state);
        let use_up_the_pass = async {
            let is_waiting = "SELECT EXISTS (SELECT 1 FROM pg_stat_activity
                              WHERE datname = current_database() AND wait_event_type = 'Lock')";
            while !sqlx::query_scalar::<_, bool>(is_waiting).fetch_one(&pool).await.unwrap() {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
            tokio::time::pause();
            tokio::time::advance(worker.inner.cron_pass_timeout * 9 / 10).await;
            tokio::time::resume();
            holder.rollback().await.unwrap();
        };
        let (scheduled, ()) = tokio::join!(burst, use_up_the_pass);
        scheduled.unwrap();
        let published = sqlx::query_scalar::<_, i64>("SELECT count(*) FROM pgqueue.jobs").fetch_one(&pool).await;
        assert_eq!(published.unwrap(), 1, "the burst ended without its cron");
    }

    /// Told to end, stopped, or late, a pass starts no other cron, and still settles those under way.
    #[sqlx::test(migrations = "./migrations")]
    async fn test_crons_run_several_at_once_in_a_random_order_until_the_pass_ends(pool: sqlx::PgPool) {
        const CRONS: usize = 12;
        let pool = sqlx::postgres::PgPoolOptions::new()
            .max_connections(8)
            .connect_lazy_with(pool.connect_options().as_ref().clone());
        let queue = Queue::builder("postgres://unused").pool(pool).connect().await.unwrap();
        let mut worker = Worker::builder(queue);
        for index in 0..CRONS {
            let job = JobBuilder::<NoopJob>::new(()).dedupe_key(format!("cron-{index}"));
            worker = worker.schedule_cron("0 0 1 1 *", job);
        }
        let worker = worker.build().unwrap();
        let contended = HashMap::from(["cron-0", "cron-1"].map(|key| (key.to_owned(), 1)));
        let pass_ends = std::cell::Cell::new(None);
        let run = async |stopping: &CancellationToken, settle: &dyn Fn() -> ControlFlow<()>| {
            let started = std::cell::RefCell::new(Vec::new());
            let mut settled = 0;
            let start = |entry: &JobCronEntry| {
                started.borrow_mut().push(entry.dedupe_key.clone());
                tokio::task::yield_now()
            };
            let crons = in_turn(worker.inner.crons.iter().collect(), &contended);
            let left = run_crons(&worker.inner, stopping, pass_ends.get(), crons, start, |_, ()| {
                settled += 1;
                settle()
            })
            .await;
            (started.into_inner(), settled, left)
        };

        let stopping = CancellationToken::new();
        let (first, settled, left) = run(&stopping, &|| ControlFlow::Continue(())).await;
        assert_eq!((first.iter().collect::<HashSet<_>>().len(), settled, left), (CRONS, CRONS, 0));
        let (second, ..) = run(&stopping, &|| ControlFlow::Continue(())).await;
        assert_ne!(first, second, "the same crons are always the last");
        for started in [first, second] {
            assert!(started[CRONS - 2..].iter().all(|key| contended.contains_key(key)), "{started:?}");
        }

        let (started, settled, _) = run(&stopping, &|| ControlFlow::Break(())).await;
        assert_eq!((started.len(), settled), (4, 4));

        let last_sixth = worker.inner.cron_pass_timeout / 6;
        pass_ends.set(Some(tokio::time::Instant::now() + last_sixth + Duration::from_millis(200)));
        let wait_out = || {
            std::thread::sleep(Duration::from_millis(300));
            ControlFlow::Continue(())
        };
        let (started, settled, left) = run(&stopping, &wait_out).await;
        assert_eq!((started.len(), settled, left), (4, 4, CRONS - 4));
        pass_ends.set(None);
        let stop = || {
            stopping.cancel();
            ControlFlow::Continue(())
        };
        let (started, settled, left) = run(&stopping, &stop).await;
        assert_eq!((started.len(), settled, left), (4, 4, CRONS - 4));
    }

    #[sqlx::test(migrations = "./migrations")]
    async fn test_worker_intake_and_shutdown_database_paths(pool: sqlx::PgPool) {
        // 1. A burst processor can drain between queued notifications.
        {
            let queue =
                Queue::builder("postgres://unused").pool(pool.clone()).name("burst_drain").connect().await.unwrap();
            let worker = Worker::builder(queue.clone())
                .register_job(NoopJob)
                .burst(true)
                .dequeue_timeout(Duration::from_secs(1))
                .build()
                .unwrap();
            queue.consumer(worker.id()).heartbeat(serde_json::json!({}), None, Duration::from_secs(30)).await.unwrap();
            let intake = Arc::new(WorkerIntake::new(true));
            let generation = intake.register_demand();
            let (hints, wakeup) = broadcast::channel(16);
            // Enqueues outside the priority range can leave hints ready at the end of every empty fetch.
            for _ in 0..16 {
                hints.send(()).unwrap();
            }
            let mut fetcher =
                std::pin::pin!(fetch_loop(worker.inner, intake.clone(), CancellationToken::new(), wakeup));
            for _ in 0..2 {
                let refill = intake.refilled.notified();
                tokio::pin!(refill);
                refill.as_mut().enable();
                tokio::select! {
                    biased;
                    result = &mut fetcher => panic!("fetcher exited early: {result:?}"),
                    _ = &mut refill => assert!(!intake.fetching.load(Ordering::Acquire)),
                }
            }
            assert!(hints.is_empty(), "one follow-up fetch should cover all queued hints, {} left", hints.len());
            assert!(matches!(intake.claim_or_drain(generation, true, None), Some(WorkerFetch::Drained)));
        }

        // 2. A swept last attempt keeps an operator abort that wins before finish.
        {
            let queue = Queue::builder("postgres://unused")
                .pool(pool.clone())
                .name("swept_operator_abort")
                .connect()
                .await
                .unwrap();
            let worker = Worker::builder(queue.clone()).register_job(NoopJob).build().unwrap();
            queue.consumer(worker.id()).heartbeat(serde_json::json!({}), None, Duration::from_secs(30)).await.unwrap();
            queue.enqueue_raw(crate::JobRequest::new("noop", Value::Null)).await.unwrap();
            let claimed = queue.database().dequeue_consumer(1, worker.id()).await.unwrap().remove(0);
            sqlx::query("UPDATE pgqueue.jobs SET status = 'aborting', error = 'swept', result = $2 WHERE id = $1")
                .bind(claimed.id)
                .bind(crate::sweeper::swept_marker())
                .execute(&pool)
                .await
                .unwrap();
            assert!(queue.abort_job(claimed.id, "operator said stop").await.unwrap());
            let mut writes =
                FinalizeWrites { bound: FinalizeMode::First { hurried: false }, unanswered: &mut HashSet::new() };
            try_finalize(
                &worker.inner,
                &claimed,
                &WorkerAttemptResult::Cancelled,
                Some(&WorkerAbortReason::Swept),
                false,
                &mut writes,
            )
            .await
            .unwrap();
            let row = queue.fetch_job(claimed.id).await.unwrap().unwrap();
            assert_eq!(row.status, JobStatus::Aborted);
            assert_eq!(row.error.as_deref(), Some("operator said stop"));
        }

        // 3. A full batch waiting behind a healthy flusher starts another.
        {
            let queue = Queue::builder("postgres://unused")
                .pool(pool.clone())
                .name("full_batch_flusher")
                .connect()
                .await
                .unwrap();
            let worker = Worker::builder(queue).register_job(NoopJob).concurrency(200).build().unwrap();
            let finalizer = &worker.inner.finalizer;
            let mut state = finalizer.lock_state();
            state.active_flushers = 1;
            state.last_batch_started = Some(tokio::time::Instant::now());
            let mut replies = Vec::new();
            for waiting in 1..=MAX_FINISH_BATCH_SIZE {
                let (reply, receiver) = oneshot::channel();
                replies.push(receiver);
                state.pending.push_back(PendingFinish {
                    item: crate::database::DatabaseFinishBatchItem {
                        id: Uuid::now_v7(),
                        attempts: 1,
                        status: JobStatus::Complete,
                        result_json: None,
                        error: None,
                    },
                    bytes: 0,
                    reply,
                });
                finalizer.try_spawn_flusher(&worker.inner, &mut state);
                let expected = if waiting < MAX_FINISH_BATCH_SIZE { 1 } else { 2 };
                assert_eq!(state.active_flushers, expected, "with {waiting} finishes waiting");
            }
            drop(state);
            finalizer.abort_all();
        }

        // 4. finish_fetcher_shutdown drains buffered rows even when the fetcher exited early.
        {
            let queue =
                Queue::builder("postgres://unused").pool(pool).name("fetcher_shutdown_drain").connect().await.unwrap();
            let crate::EnqueueResult::Enqueued(id) =
                queue.enqueue_raw(crate::JobRequest::new("noop", serde_json::json!({}))).await.unwrap()
            else {
                panic!("expected job to be enqueued");
            };
            let worker = Worker::builder(queue.clone()).register_job(NoopJob).build().unwrap();
            let worker_id = worker.id();
            queue.consumer(worker_id).heartbeat(serde_json::json!({}), None, Duration::from_secs(30)).await.unwrap();
            let claimed = queue.database().dequeue_consumer(1, worker_id).await.unwrap().remove(0);

            let intake = Arc::new(WorkerIntake::new(true));
            intake.begin_shutdown();
            intake.lock_buffer().push_back(claimed);
            let release_lease = CancellationToken::new();
            release_lease.cancel();

            tokio::time::timeout(
                Duration::from_secs(5),
                finish_fetcher_shutdown(worker.inner.clone(), intake.clone(), None, release_lease),
            )
            .await
            .expect("finish_fetcher_shutdown hung")
            .unwrap();

            assert!(intake.lock_buffer().is_empty(), "buffered rows must be drained even when fetcher exited early");
            let row = queue.fetch_job(id).await.unwrap().unwrap();
            assert_eq!(row.status, JobStatus::Queued);
            assert_eq!(row.max_attempts, 2, "requeued buffered row must receive an attempt refund");
        }
    }

    /// The integration tests run on one thread, which gathers a wave of finished jobs by itself. On several, returning
    /// too early nearly doubled the batches it took.
    #[tokio::test]
    async fn test_a_wave_is_waited_for_until_it_is_complete_or_stops_growing() {
        for (already, target, expected) in [(0, 64, 0), (1, 64, 4), (1, 2, 2)] {
            let arrived = Arc::new(AtomicUsize::new(already));
            let arriving = Arc::clone(&arrived);
            tokio::spawn(async move {
                for _ in 0..3 {
                    arriving.fetch_add(1, Ordering::SeqCst);
                    tokio::task::yield_now().await;
                }
            });
            super::yield_while_growing(target, || arrived.load(Ordering::SeqCst)).await;
            assert_eq!(arrived.load(Ordering::SeqCst), expected, "{already} of {target}");
        }
    }

    /// Large results are split over several batches, and one larger than the whole allowance still goes out, alone.
    #[test]
    fn test_a_finish_batch_stops_at_its_byte_limit() {
        let limit = super::MAX_FINISH_BATCH_BYTES;
        let finalizer = super::WorkerFinalizer::new(1);
        let mut state = finalizer.lock_state();
        let mut replies = Vec::new();
        for bytes in [limit + 1, limit - 1, 1, 1] {
            let (reply, outcome) = tokio::sync::oneshot::channel();
            replies.push(outcome);
            state.pending.push_back(super::PendingFinish {
                item: crate::database::DatabaseFinishBatchItem {
                    id: uuid::Uuid::now_v7(),
                    attempts: 1,
                    status: crate::JobStatus::Complete,
                    result_json: None,
                    error: None,
                },
                bytes,
                reply,
            });
        }
        let batches: Vec<usize> = std::iter::from_fn(|| Some(super::drain_pending_finishes(&mut state).len()))
            .take_while(|&taken| taken > 0)
            .collect();
        assert_eq!(batches, [1, 2, 1]);
    }
}

/// The worker's single dequeuer: fetches `idle`-sized batches on wakeup hints
/// (with an interval fallback — notifications can be lost across listener
/// reconnects) and hands jobs to processors through the intake buffer.
///
/// Returns the error that ended the loop, if one did. Only a burst worker that
/// spent its whole [`WorkerBuilder::dequeue_timeout`] unable to reach the
/// database, or unable to write the lease its claims need, or that waited
/// [`LOST_CLAIMS_TIMEOUT`] for its lost claims, produces one; every
/// other exit is a shutdown, which is not a failure. Whatever comes back
/// becomes [`Worker::run_until`]'s result, because "the database was
/// unreachable" and "the queue was empty" must not be the same answer to a
/// burst.
async fn fetch_loop(
    inner: Arc<WorkerInner>,
    intake: Arc<WorkerIntake>,
    stop: CancellationToken,
    mut wakeup: broadcast::Receiver<()>,
) -> Option<Error> {
    let mut retry_max_ms = DEQUEUE_RETRY_INITIAL_MAX_MS;
    // Burst only: how long due work this worker can see but cannot claim may
    // keep its demand outstanding before the fetcher reports the drain anyway,
    // and — below — how long dequeues may keep failing outright before the
    // burst gives up. See the `work_available`-but-empty and `Err` arms below.
    // `build` refuses `burst` without a `dequeue_timeout`, so in burst mode this
    // is always `Some`.
    let unclaimable_budget = inner.burst.then_some(inner.dequeue_timeout).flatten();
    // When the current run of `work_available`-but-empty fetches began. Reset
    // wherever `retry_max_ms` is, plus after a failed dequeue: both track "the
    // last time this loop learned something definitive", and a fetch that never
    // reached the database has learned nothing about who holds what.
    let mut unclaimable_since: Option<tokio::time::Instant> = None;
    // When the current run of failed dequeues began, reset by every fetch that
    // reached the database at all.
    let mut failing_since: Option<tokio::time::Instant> = None;
    // When the current run of intake-closed dequeues began *while the lease
    // could not be written*, reset by every fetch that proved the lease open
    // and by a closed-lease fetch that finds the heartbeat landing again. A
    // heartbeat that lands and fails again between two fetches is not seen, so
    // both failures count as one run. Burst only, like the two budgets
    // above: a lease this worker cannot maintain means nothing is ever
    // claimable, and the intake-closed arm cannot conclude a drain, so without
    // a bound `run_until` never returned.
    let mut intake_closed_since: Option<tokio::time::Instant> = None;
    // Burst only: since when this worker has had nothing to do but wait for its claims on a lost connection.
    let mut recovering_since: Option<tokio::time::Instant> = None;
    loop {
        // Fill demand: batch size = processors currently waiting.
        loop {
            if stop.is_cancelled() {
                drain_on_shutdown(&inner, &intake).await;
                return None;
            }
            // A batched finish wakes several processors at once: while they register their demand, so that the next
            // claim takes a full batch rather than fragmenting.
            yield_while_growing(inner.concurrency, || intake.peek_unmet_demand()).await;
            if stop.is_cancelled() {
                drain_on_shutdown(&inner, &intake).await;
                return None;
            }
            let (want, demand_generation) = intake.begin_fetch();
            if want == 0 {
                break;
            }
            // Jobs whose claim the database never acknowledged may be `running` under this worker until its recovery
            // gives them back, and it holds off the claims it takes meanwhile. A claim cut off before its COMMIT keeps
            // its jobs locked until the server ends it, and they pass for jobs another transaction has locked. So
            // nothing a fetch finds, or misses, shows a burst that the queue is drained before then. Read ahead of the
            // dequeue: a recovery that ends right after one is too late for that dequeue to have seen its jobs.
            let mut recovering = inner.burst && inner.database.is_recovering_claims(inner.id);
            // Whether this fetch may give up on locked jobs. Read once: a budget that runs out during the fetch leaves
            // that to the next one, since this one did not ask about the worker's own claim.
            let mut out_of_patience = matches!(
                (unclaimable_budget, unclaimable_since),
                (Some(budget), Some(since)) if since.elapsed() >= budget
            );
            if out_of_patience && !recovering {
                // Unanswered, it is no reason to give up.
                let is_open = inner.database.is_claim_open(inner.id);
                recovering = with_db_deadline_or_stop(&inner, &stop, is_open).await.unwrap_or(true);
                if stop.is_cancelled() {
                    intake.finish_fetch(None);
                    drain_on_shutdown(&inner, &intake).await;
                    return None;
                }
            }
            // What is locked from here on is locked by someone else, for whom the budget starts over.
            if !recovering && recovering_since.take().is_some() {
                unclaimable_since = None;
                out_of_patience = false;
            }
            let mut fetched = 0usize;
            let dequeue = inner.database.dequeue_worker_with_handoff(want as i64, inner.id, |jobs, quarantined| {
                fetched = intake.publish_claimed(jobs);
                // Failed under this worker's id, so they count in its stats as the queue's.
                for _ in 0..quarantined {
                    inner.counters.record_failed();
                }
            });
            let dequeue = with_db_deadline_or_stop(&inner, &stop, dequeue).await;
            // Ended before anything below can await or return, whatever the dequeue did: committed rows have already
            // entered shared state via `handoff`, and a processor waiting on this fetch to decide whether it may drain
            // is released now.
            let drained = dequeue.as_ref().is_ok_and(|batch| {
                batch.intake_open
                    && !recovering
                    && fetched < want
                    && (!batch.work_available || (fetched == 0 && batch.quarantined == 0 && out_of_patience))
            });
            intake.finish_fetch(drained.then_some(demand_generation));
            if dequeue.is_ok() {
                inner.health.recovered(WorkerComponent::Dequeue);
                failing_since = None;
            }
            if dequeue.as_ref().is_ok_and(|batch| fetched > 0 || batch.quarantined > 0) {
                recovering_since = None;
            }
            match dequeue {
                // Not left to the poll interval below, which may be long.
                Ok(result) if fetched == 0 && result.quarantined == 0 && result.intake_open && recovering => {
                    retry_max_ms = DEQUEUE_RETRY_INITIAL_MAX_MS;
                    intake_closed_since = None;
                    let now = tokio::time::Instant::now();
                    let since = recovering_since.get_or_insert(now);
                    if !lock_inflight(&inner.inflight).is_empty() {
                        // The burst goes on for as long as the job does, so the wait costs nothing yet.
                        *since = now;
                    } else if since.elapsed() >= inner.lost_claims_timeout {
                        return Some(Error::WorkerTask(LOST_CLAIMS_ERROR));
                    }
                    if !wait_for_dequeue_retry(&stop, DEQUEUE_RETRY_MAX_MS).await {
                        drain_on_shutdown(&inner, &intake).await;
                        return None;
                    }
                }
                Ok(result) if fetched == 0 && result.intake_open && !result.work_available => {
                    retry_max_ms = DEQUEUE_RETRY_INITIAL_MAX_MS;
                    unclaimable_since = None;
                    intake_closed_since = None;
                    break;
                }
                // Every row the claim took was unreadable and failed in its transaction. That emptied the batch the way
                // lock contention does, and read as contention it backed off to one fetch per poll interval and let a
                // burst conclude a drain with readable work queued behind the unreadable rows. It is progress instead:
                // fetch again at once, for the same demand.
                Ok(result) if fetched == 0 && result.intake_open && result.quarantined > 0 => {
                    retry_max_ms = DEQUEUE_RETRY_INITIAL_MAX_MS;
                    unclaimable_since = None;
                    intake_closed_since = None;
                }
                Ok(result) if fetched == 0 && result.intake_open => {
                    // `SKIP LOCKED` can produce an empty batch while a matching
                    // ready row is being inspected or updated elsewhere —
                    // usually another claim in flight, gone again within a round
                    // trip. Keep burst demand outstanding while that is still
                    // plausible, so a later fetch makes the drain decision on
                    // what it finds rather than on this one empty batch.
                    //
                    // Once the backoff has saturated, hand back to the outer
                    // `select!` rather than retrying at `DEQUEUE_RETRY_MAX_MS`
                    // forever. The claim uses `SKIP LOCKED` and the availability
                    // probe does not, so one `queued`, due row
                    // held under a row lock by an unrelated open transaction
                    // reports work that no claim can ever take — and that pinned
                    // every idle worker in the fleet in this loop at ~22x its
                    // configured `poll_interval`, for as long as the lock was
                    // held. `retry_max_ms` is deliberately left saturated so
                    // later passes re-check once per `poll_interval` instead of
                    // climbing the ramp again; it is reset by every arm that
                    // learns something definitive. A processor going idle
                    // notifies `demand`, so nothing waits out a poll interval
                    // that had work to hand it.
                    //
                    // The lock holder need not be another claim, though: an
                    // operator session left idle in a transaction over a
                    // `SELECT ... FOR UPDATE`, or an uncommitted `UPDATE`, holds
                    // one indefinitely. Leaving `drained_generation` untouched
                    // for as long as that lasts left no burst processor able to
                    // conclude a drain, so `run_until` never returned and
                    // `max_burst_jobs` did not bound it — budget is only spent
                    // per job actually processed. Past `unclaimable_budget` the
                    // fetch therefore counts as underfilled like any other:
                    // burst gives the row up and leaves it queued for a later
                    // run. A lock released inside that window is still picked up
                    // by one of the retries above, and a processor needs its own
                    // idle `dequeue_timeout` on top before it acts on this, so
                    // nothing here shortens the patience that was configured.
                    intake_closed_since = None;
                    let since = *unclaimable_since.get_or_insert_with(tokio::time::Instant::now);
                    if !out_of_patience && unclaimable_budget.is_some_and(|budget| since.elapsed() >= budget) {
                        continue;
                    }
                    if drained || retry_max_ms >= DEQUEUE_RETRY_MAX_MS {
                        break;
                    }
                    if !wait_for_dequeue_retry(&stop, retry_max_ms).await {
                        drain_on_shutdown(&inner, &intake).await;
                        return None;
                    }
                    retry_max_ms = (retry_max_ms * 2).min(DEQUEUE_RETRY_MAX_MS);
                }
                Ok(_) if fetched == 0 => {
                    retry_max_ms = DEQUEUE_RETRY_INITIAL_MAX_MS;
                    unclaimable_since = None;
                    tracing::debug!(
                        worker.id = %inner.id,
                        "dequeue skipped while the worker intake lease is closed or expired"
                    );
                    // A closed lease has three causes with three answers. Mid-
                    // shutdown, the stop token — cancelled before the durable
                    // close — ends this loop. Closed *under* a worker whose
                    // heartbeats still land — an operator or test managing the
                    // lease row directly — it is a coordination state a burst
                    // waits out indefinitely, because whoever closed intake can
                    // reopen it. But a lease this worker *cannot write at all* —
                    // the startup write failed and every heartbeat since kept
                    // failing, with dequeue reads healthy — can never reopen by
                    // waiting, and this arm can never conclude a drain either:
                    // nothing is claimable without a live accepting lease, so
                    // `run_until` simply never returned. That case is exactly a
                    // failing `WorkerComponent::WorkerInfo`, and past the same
                    // budget the other burst stalls get, the run ends as the
                    // failure it is; the heartbeat's own error is on health and
                    // in the log.
                    if inner.health.is_failing(WorkerComponent::WorkerInfo) {
                        let since = *intake_closed_since.get_or_insert_with(tokio::time::Instant::now);
                        if unclaimable_budget.is_some_and(|budget| since.elapsed() >= budget) {
                            // Leave any buffered rows for `finish_fetcher_shutdown` so
                            // `WorkerShutdown` freezes intake and bounds the drain under
                            // `HARD_SHUTDOWN_TIMEOUT`.
                            return Some(Error::WorkerTask(
                                "worker lease could not be maintained for the whole dequeue timeout",
                            ));
                        }
                    } else {
                        intake_closed_since = None;
                    }
                    // As after a failed dequeue below, ask again after the pause: nothing announces that the lease is
                    // open again, and the due jobs' own notifications may be spent.
                    let pause = inner.poll_interval.clamp(Duration::from_millis(100), Duration::from_secs(1));
                    let pause = budget_pause(unclaimable_budget, intake_closed_since, pause);
                    if !sleep_unless_stopped(&stop, pause).await {
                        drain_on_shutdown(&inner, &intake).await;
                        return None;
                    }
                }
                Ok(_) => {
                    retry_max_ms = DEQUEUE_RETRY_INITIAL_MAX_MS;
                    unclaimable_since = None;
                    intake_closed_since = None;
                    // A dequeue in flight when shutdown began can still return
                    // after intake was frozen. `publish_claimed` has buffered
                    // its rows already, so the shutdown drain requeues them.
                    if stop.is_cancelled() {
                        drain_on_shutdown(&inner, &intake).await;
                        return None;
                    }
                    if drained {
                        break;
                    }
                }
                Err(error) => {
                    unclaimable_since = None;
                    inner.health.failed(WorkerComponent::Dequeue, &error);
                    tracing::error!(worker.id = %inner.id, %error, "dequeue failed");
                    // A fetch that never reached the database leaves burst
                    // demand outstanding, exactly as an unclaimable one does —
                    // and for as long as the failures last, no processor can
                    // reach `WorkerFetch::Drained`, so `run_until` never
                    // returned. `max_burst_jobs` did not bound that either:
                    // budget is only spent per job actually processed. So the
                    // run of failures gets the same `unclaimable_budget`, and
                    // ends the burst by *failing* it rather than by reporting a
                    // drain — a queue nobody could read is not an empty one, and
                    // a cron run that exits zero on an unreachable database is
                    // the silent failure this whole path exists to avoid.
                    let since = *failing_since.get_or_insert_with(tokio::time::Instant::now);
                    if unclaimable_budget.is_some_and(|budget| since.elapsed() >= budget) {
                        // Leave any buffered rows for `finish_fetcher_shutdown` so
                        // `WorkerShutdown` freezes intake and bounds the drain under
                        // `HARD_SHUTDOWN_TIMEOUT`.
                        return Some(error);
                    }
                    // Then ask again, rather than wait below: the fetch that failed may have spent the only
                    // notification its jobs will ever send, and an idle worker left them for a whole `poll_interval`.
                    let pause = budget_pause(unclaimable_budget, failing_since, inner.retry_interval());
                    if !sleep_unless_stopped(&stop, pause).await {
                        drain_on_shutdown(&inner, &intake).await;
                        return None;
                    }
                }
            }
        }
        // When other priorities keep producing notifications, the select below can always be ready.
        // Let idle processors act on the empty fetch before the next one invalidates it.
        if intake.burst && intake.drained_generation.load(Ordering::Acquire) != 0 {
            tokio::task::yield_now().await;
        }
        // A burst budget is only checked after a dequeue, so a running one cuts the wait short at its expiry: with a
        // `poll_interval` longer than `dequeue_timeout`, the burst otherwise ended a poll interval late, not on budget.
        // Only an unclaimable row's can still matter here, since the other two failures retry above. Only an expiry
        // still ahead counts: a row given up leaves its clock running, so waking here for an expiry already past would
        // spin this loop until the processors stop.
        let now = tokio::time::Instant::now();
        let mut next_poll = now + inner.poll_interval;
        if let (Some(budget), Some(since)) = (unclaimable_budget, unclaimable_since)
            && let Some(expiry) = since.checked_add(budget)
            && expiry > now
        {
            next_poll = next_poll.min(expiry);
        }
        tokio::select! {
            _ = stop.cancelled() => {
                drain_on_shutdown(&inner, &intake).await;
                return None;
            }
            _ = wakeup.recv() => {
                // One new snapshot covers all hints already delivered. Keep any that arrive
                // after this point so a commit during the next claim still prompts a fetch.
                if !wakeup.is_empty() {
                    wakeup = wakeup.resubscribe();
                }
            }
            _ = intake.demand.notified() => {}
            _ = tokio::time::sleep_until(next_poll) => {}
        }
    }
}

/// `pause`, or less when a burst budget whose clock started at `since` runs out sooner, so the fetch loop's pauses do
/// not carry a burst past its budget.
fn budget_pause(budget: Option<Duration>, since: Option<tokio::time::Instant>, pause: Duration) -> Duration {
    match (budget, since) {
        (Some(budget), Some(since)) => pause.min(budget.saturating_sub(since.elapsed())),
        _ => pause,
    }
}

async fn wait_for_dequeue_retry(stop: &CancellationToken, max_ms: u64) -> bool {
    let delay_ms = 1 + u64::from(rand::random::<u8>()) % max_ms;
    sleep_unless_stopped(stop, Duration::from_millis(delay_ms)).await
}

/// Sleeps for `duration`, returning `false` early if `stop` is cancelled
/// first, so the fetch loop's backoffs never delay shutdown.
async fn sleep_unless_stopped(stop: &CancellationToken, duration: Duration) -> bool {
    tokio::select! {
        _ = stop.cancelled() => false,
        _ = tokio::time::sleep(duration) => true,
    }
}

/// Keeps an intake-stopped fetcher's lease alive until it has drained every
/// committed row, then expires the lease once processor shutdown permits it.
async fn finish_fetcher_shutdown(
    inner: Arc<WorkerInner>,
    intake: Arc<WorkerIntake>,
    fetcher: Option<JoinHandle<()>>,
    release_lease: CancellationToken,
) -> Result<(), Error> {
    let mut heartbeat = tokio::time::interval(inner.timers.worker_info);
    heartbeat.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    let mut fetch_error = None;
    if let Some(mut fetcher) = fetcher {
        loop {
            tokio::select! {
                biased;
                result = &mut fetcher => {
                    if let Err(error) = result {
                        fetch_error = Some(Error::Task(error));
                    }
                    break;
                }
                _ = heartbeat.tick() => refresh_fetcher_lease(&inner).await,
            }
        }
    }
    // Drain any rows still buffered if the fetcher exited early (burst failure
    // or panic) before `WorkerShutdown` froze intake; when the fetcher stopped
    // via `stop`, its own drain already emptied the buffer and this returns at
    // once.
    let mut drain = std::pin::pin!(drain_on_shutdown(&inner, &intake));
    loop {
        tokio::select! {
            biased;
            () = &mut drain => break,
            _ = heartbeat.tick() => refresh_fetcher_lease(&inner).await,
        }
    }
    loop {
        tokio::select! {
            biased;
            _ = release_lease.cancelled() => break,
            _ = heartbeat.tick() => refresh_fetcher_lease(&inner).await,
        }
    }
    let step = inner.shutdown_step_timeout();
    if tokio::time::timeout(step, write_worker_info_within(&inner, Duration::ZERO, step)).await.is_err() {
        tracing::warn!(worker.id = %inner.id, "worker lease expiry timed out during shutdown");
    }
    match fetch_error {
        Some(error) => Err(error),
        None => Ok(()),
    }
}

async fn refresh_fetcher_lease(inner: &Arc<WorkerInner>) {
    let ttl = worker_info_ttl(inner.timers.worker_info);
    let step = inner.shutdown_step_timeout();
    // The write is held to the step's own bound, so a refresh abandoned behind a lock on the lease row leaves no wait
    // on the server to keep its connection while the drain goes on refreshing.
    if tokio::time::timeout(step, write_worker_info_within(inner, ttl, step)).await.is_err() {
        tracing::warn!(worker.id = %inner.id, "fetcher lease heartbeat timed out");
    }
}

/// Give every pending shutdown write a turn, even on a one-connection pool. Bound the
/// server lock wait separately so the rest of the operation retains its network deadline.
fn shutdown_lock_limit(inner: &WorkerInner, pending: usize) -> Duration {
    let write = inner.shutdown_write_timeout();
    let share = write / u32::try_from(pending.max(1)).unwrap_or(u32::MAX);
    share.clamp(Duration::from_millis(1), Duration::from_secs(1).min(write))
}

fn shutdown_write(inner: &WorkerInner, at: tokio::time::Instant, pending: usize, in_doubt: bool) -> FinalizeMode {
    FinalizeMode::Bounded {
        deadline: WriteDeadline { at, exceeded: DB_OPERATION_DEADLINE_EXCEEDED },
        lock_limit: shutdown_lock_limit(inner, pending),
        stopping: true,
        batched: false,
        hurried: true,
        in_doubt,
    }
}

/// Requeues buffered-but-unclaimed jobs when the worker stops taking work.
///
/// They go back in batches of [`SHUTDOWN_REQUEUE_BATCH`] first, then whatever a batch left out — a locked row, one an
/// abort has reached — one at a time. Those share the lock budget across all pending rows, but each write has its own
/// network deadline, so a large buffer does not shorten it below the time needed for an uncontended round trip.
async fn drain_on_shutdown(inner: &Arc<WorkerInner>, intake: &WorkerIntake) {
    // Which per-attempt writes lost their reply. Tracked per `(id, attempts, status)` so a lost write for one job or
    // status cannot cause a different write to misclassify its row.
    let mut unanswered: HashSet<(Uuid, i32, JobStatus)> = HashSet::new();
    loop {
        // One pass over the buffer. What a batch did not requeue goes back in it.
        let mut own = None;
        let mut unvisited = intake.lock_buffer().len();
        while unvisited > 0 {
            let batch = {
                let mut buffer = intake.lock_buffer();
                let size = buffer.len().min(unvisited).min(SHUTDOWN_REQUEUE_BATCH);
                buffer.drain(..size).collect::<Vec<_>>()
            };
            if batch.is_empty() {
                break;
            }
            unvisited -= batch.len();
            let mut refunds = batch
                .iter()
                .map(|job| DatabaseRefund {
                    id: job.id,
                    attempts: job.attempts,
                    error: "cancelled".to_owned(),
                    in_doubt: unanswered.contains(&(job.id, job.attempts, JobStatus::Queued)),
                })
                .collect::<Vec<_>>();
            let requeued = requeue_together(inner, &mut refunds, &mut own).await;
            for refund in &refunds {
                let key = (refund.id, refund.attempts, JobStatus::Queued);
                if requeued.contains(&(refund.id, refund.attempts)) || !refund.in_doubt {
                    unanswered.remove(&key);
                } else {
                    unanswered.insert(key);
                }
            }
            for _ in &requeued {
                inner.database.count_outcome(JobStatus::Queued);
            }
            intake.lock_buffer().extend(batch.into_iter().filter(|job| !requeued.contains(&(job.id, job.attempts))));
        }
        let pending = intake.lock_buffer().len();
        if pending == 0 {
            return;
        }
        for _ in 0..pending {
            // Take the row rather than cloning it: these carry full payloads, and
            // shutdown is the worst moment to allocate a copy per iteration.
            let Some(job) = intake.lock_buffer().pop_front() else {
                return;
            };
            let requeue_key = (job.id, job.attempts, JobStatus::Queued);
            let requeue_in_doubt = unanswered.contains(&requeue_key);
            let deadline = tokio::time::Instant::now() + inner.shutdown_write_timeout();
            let bound = shutdown_write(inner, deadline, pending, requeue_in_doubt);
            let requeued = inner.database.requeue_shutdown(&job, "cancelled", bound);
            match with_db_deadline_at(deadline, requeued).await {
                Ok(true) => {
                    unanswered.remove(&requeue_key);
                    continue;
                }
                Ok(false) => {
                    unanswered.remove(&requeue_key);
                }
                Err(error) => {
                    if requeue_in_doubt || leaves_in_doubt(&error) {
                        unanswered.insert(requeue_key);
                    }
                    tracing::error!(job.id = %job.id, %error, "failed to requeue buffered job during shutdown");
                    intake.lock_buffer().push_back(job);
                    continue;
                }
            }
            let abort_key = (job.id, job.attempts, JobStatus::Aborted);
            let abort_in_doubt = unanswered.contains(&abort_key);
            let deadline = tokio::time::Instant::now() + inner.shutdown_write_timeout();
            let bound = shutdown_write(inner, deadline, pending, abort_in_doubt);
            let aborted = inner.database.finish(&job, JobStatus::Aborted, None, None, bound);
            match with_db_deadline_at(deadline, aborted).await {
                Ok(true) => {
                    unanswered.remove(&abort_key);
                    inner.counters.record_abort();
                }
                Ok(false) => {
                    unanswered.remove(&abort_key);
                }
                Err(error) => {
                    if abort_in_doubt || leaves_in_doubt(&error) {
                        unanswered.insert(abort_key);
                    }
                    tracing::error!(job.id = %job.id, %error, "failed to finalize aborted buffered job during shutdown");
                    intake.lock_buffer().push_back(job);
                }
            }
        }
        if !intake.lock_buffer().is_empty() {
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    }
}

/// One processing slot: fetch → process, until stopped (or drained in burst).
async fn processor_loop(
    inner: Arc<WorkerInner>,
    intake: Arc<WorkerIntake>,
    stop: CancellationToken,
    cooperative_shutdown: CancellationToken,
    force_shutdown: CancellationToken,
) -> Result<(), Error> {
    let mut processed = false;
    loop {
        if let Some(budget) = &inner.burst_budget {
            // Reserve before fetching. Serialize with a draining peer's return of unused budget.
            let _buffer = intake.lock_buffer();
            if budget.try_update(Ordering::AcqRel, Ordering::Acquire, |n| n.checked_sub(1)).is_err() {
                if processed && intake.idle.load(Ordering::Acquire) > 0 {
                    // A peer holds the remaining reservation. Require a fresh look after this
                    // handler, even if its retry or child enqueue did not reach LISTEN.
                    let generation = intake.demand_generation.fetch_add(1, Ordering::AcqRel) + 1;
                    intake.completion_generation.store(generation, Ordering::Release);
                    intake.demand.notify_one();
                }
                return Ok(());
            }
        }
        match next_job(&inner, &intake, &stop).await {
            WorkerFetch::Job(job) => {
                process(&inner, *job, &cooperative_shutdown, &force_shutdown).await?;
                processed = true;
            }
            WorkerFetch::Stop => return Ok(()),
            WorkerFetch::Drained => {
                tracing::debug!(worker.id = %inner.id, "processor drained");
                return Ok(());
            }
        }
    }
}

/// A hint may have arrived while the fetcher was waiting for the last expired
/// processor. Wake it even if that processor's task was cancelled.
struct DrainWaiter<'a>(&'a WorkerIntake);

impl Drop for DrainWaiter<'_> {
    fn drop(&mut self) {
        if self.0.waiting_to_drain.fetch_sub(1, Ordering::AcqRel) == 1 && self.0.idle.load(Ordering::Acquire) != 0 {
            self.0.demand.notify_one();
        }
    }
}

/// Waits for a job from the intake buffer (the fetcher does all DB work).
async fn next_job(inner: &Arc<WorkerInner>, intake: &WorkerIntake, stop: &CancellationToken) -> WorkerFetch {
    if stop.is_cancelled() {
        if let Some(budget) = &inner.burst_budget {
            budget.fetch_add(1, Ordering::AcqRel);
        }
        return WorkerFetch::Stop;
    }
    if let Some(job) = intake.try_claim_buffered() {
        return WorkerFetch::Job(Box::new(job));
    }

    let deadline =
        inner.burst.then(|| inner.dequeue_timeout).flatten().and_then(|t| tokio::time::Instant::now().checked_add(t));

    // Register demand once for the whole idle period (the counter is the
    // fetcher's batch size), pinging the fetcher so a refill between the
    // buffer check and the wait can't be missed.
    let demand_generation = intake.register_demand();
    intake.demand.notify_one();
    let mut draining = None;
    let refill = intake.refilled.notified();
    // Made once for the whole idle period, not once per wakeup: the token's
    // waiter, the in-memory re-check fallback (the fetcher owns all DB
    // polling), and a burst's idle timeout.
    let stopped = stop.cancelled();
    let recheck = tokio::time::sleep(inner.poll_interval);
    let idle_timeout = async {
        match deadline {
            Some(at) => tokio::time::sleep_until(at).await,
            None => std::future::pending().await,
        }
    };
    tokio::pin!(refill, stopped, recheck, idle_timeout);
    let result = loop {
        // Register with Notify before inspecting the buffer. `publish_claimed`
        // wakes only processors already registered — beyond the one permit a
        // continuous worker's `notify_one` keeps when none is — so registering
        // inside the select, after `claim`, would leave a lost-wakeup window.
        refill.as_mut().enable();
        if stop.is_cancelled() {
            break WorkerFetch::Stop;
        }
        if let Some(fetch) = intake.claim_or_drain(demand_generation, draining.is_some(), inner.burst_budget.as_ref()) {
            break fetch;
        }
        tokio::select! {
            _ = &mut stopped => break WorkerFetch::Stop,
            _ = &mut refill => refill.set(intake.refilled.notified()),
            _ = &mut recheck => recheck.as_mut().reset(tokio::time::Instant::now() + inner.poll_interval),
            _ = &mut idle_timeout, if deadline.is_some() && draining.is_none() => {
                intake.waiting_to_drain.fetch_add(1, Ordering::AcqRel);
                draining = Some(DrainWaiter(intake));
            }
        }
    };
    if matches!(result, WorkerFetch::Stop) {
        intake.withdraw_demand();
        if let Some(budget) = &inner.burst_budget {
            budget.fetch_add(1, Ordering::AcqRel);
        }
    }
    result
}

/// Runs one dequeued job through its handler and finalization. An error is a
/// burst's outcome that could not be recorded (see [`finalize`]), which ends
/// the run.
async fn process(
    inner: &Arc<WorkerInner>,
    mut job: JobRow,
    cooperative_shutdown: &CancellationToken,
    force_shutdown: &CancellationToken,
) -> Result<(), Error> {
    let cooperative = cooperative_shutdown.child_token();
    let force = force_shutdown.child_token();
    let finished = CancellationToken::new();
    let abort_reason = Arc::new(OnceLock::new());
    let key = (job.id, job.attempts);
    lock_inflight(&inner.inflight).insert(
        key,
        WorkerInflightJob {
            cooperative: cooperative.clone(),
            force: force.clone(),
            finished: finished.clone(),
            abort_reason: abort_reason.clone(),
        },
    );
    let _guard = WorkerInflightJobGuard { inflight: &inner.inflight, key, finished };

    // The handler sees the `meta` its caller passed, so one that decodes it strictly still can.
    let enqueued_in = trace::take(&mut job.meta);
    // The context owns the dequeue snapshot outright — the row is moved in,
    // never cloned — and the handler decodes its payload from that snapshot by
    // reference, so an attempt costs zero payload copies however large the
    // document is. Finalization borrows the same snapshot back out.
    let ctx = JobContext::new(inner.queue.clone(), job, inner.id, inner.state.clone(), cooperative);
    let job = ctx.job();
    // `attempt` is what the handler reads from `JobContext::attempt`, so its
    // lines and the worker's agree under this span: a claim refunded without
    // running — a shutdown requeue, a bounce — is not an attempt. `claim` is
    // the raw counter: what every guard fences this attempt on, half of its
    // in-flight `key`, and what the abort loop's warnings name it by.
    //
    // The span's name and its `job.name` are a public contract; see the `job failed` line below. At that line's own
    // level, because a filter that keeps only warnings or errors drops a span below it, and the job's name with it.
    let span = tracing::error_span!(
        "job.run",
        job.name = %job.name,
        job.id = %job.id,
        attempt = ctx.attempt(),
        claim = job.attempts,
        queue = %inner.queue.name(),
    );
    if let Some(saved) = &enqueued_in {
        trace::link(&span, saved);
    }

    async {
        let end = run_attempt(inner, job, &ctx, &force).await;
        let result = finalize(inner, job, end, &abort_reason, force_shutdown, cooperative_shutdown).await?;
        match &result {
            WorkerProcessResult::Complete => inner.counters.record_complete(),
            WorkerProcessResult::Retried(_) | WorkerProcessResult::Requeued => inner.counters.record_retry(),
            WorkerProcessResult::Failed(_) => inner.counters.record_failed(),
            WorkerProcessResult::Aborted(_) => inner.counters.record_abort(),
            WorkerProcessResult::Bounced
            | WorkerProcessResult::RetriedElsewhere(_)
            | WorkerProcessResult::AbortedElsewhere(_)
            | WorkerProcessResult::Unconfirmed => {}
        }
        match &result {
            WorkerProcessResult::Complete => tracing::info!("job complete"),
            WorkerProcessResult::Retried(e) => {
                tracing::warn!(error = %e.for_log(), "job attempt failed; retrying")
            }
            WorkerProcessResult::RetriedElsewhere(e) => {
                tracing::warn!(error = %e.for_log(), "job attempt failed; already requeued elsewhere")
            }
            // Public contract, with the `job.run` span and its `job.name`: production alerts match this line exactly;
            // see `tests/log_contract_test.rs`.
            WorkerProcessResult::Failed(e) => tracing::error!(error = %e.for_log(), "job failed"),
            WorkerProcessResult::Aborted(e) => tracing::warn!(error = %e, "job aborted"),
            WorkerProcessResult::AbortedElsewhere(e) => tracing::warn!(error = %e, "job aborted elsewhere"),
            WorkerProcessResult::Requeued => tracing::info!("job requeued for shutdown"),
            WorkerProcessResult::Bounced => warn_unhandled_bounce(inner, job),
            WorkerProcessResult::Unconfirmed => {
                tracing::warn!("job result was not confirmed by the database")
            }
        }
        Ok(())
    }
    .instrument(span)
    .await
}

/// Executes the handler in an owned task for panic containment, under the
/// job's timeout and force-stop token.
async fn run_attempt(
    inner: &Arc<WorkerInner>,
    job: &JobRow,
    ctx: &JobContext,
    force: &CancellationToken,
) -> WorkerAttemptResult {
    let Some(handler) = inner.handlers.get(job.name.as_str()).cloned() else {
        return WorkerAttemptResult::Unhandled;
    };

    let ctx = ctx.clone();
    // Under the `job.run` span `process` runs this in. A spawned task does not inherit its spawner's span, so the
    // handler's every line — payload decoding and extractors included — was filed under no span at all: a log or trace
    // filtered by `job.id` showed the worker's verdict on an attempt and not one line of the handler's explaining it.
    let attempt = async move { handler.call(ctx).await }.in_current_span();
    let mut task = tokio_util::task::AbortOnDropHandle::new(tokio::spawn(attempt));
    let timeout = job.timeout();
    tokio::select! {
        biased;
        _ = force.cancelled() => {
            if let Some(Err(join_error)) = join_after_abort(&mut task).await
                && let Ok(payload) = join_error.try_into_panic()
            {
                drop_panic_payload(payload);
            }
            // An explicit shutdown/abort request wins even if the handler
            // happened to become ready in the same scheduler turn.
            WorkerAttemptResult::Cancelled
        }
        result = &mut task => classify_attempt_join(result, WorkerAttemptResult::Cancelled),
        _ = async {
            match timeout {
                Some(timeout) => tokio::time::sleep(timeout).await,
                None => std::future::pending().await,
            }
        } => {
            // The select is biased, so reaching this arm means the handler was
            // not ready: the attempt really did exceed its limit, and a late
            // success must not overwrite that. A panic seen while unwinding is
            // the one outcome more informative than the timeout.
            match join_after_abort(&mut task).await {
                Some(Err(join_error)) if join_error.is_panic() => WorkerAttemptResult::Errored(
                    JobError::new(JobErrorKind::Panic, panic_message(join_error)),
                ),
                // A handler that was already past its last yield point when the
                // deadline fired runs to completion regardless of `abort`, so
                // its error is in hand. Reporting a synthetic timeout instead
                // would throw away the only actionable diagnosis the attempt
                // produced — the same reason a panic outranks the timeout.
                //
                // Its *success* is deliberately not treated the same way, and
                // falls through to the timeout below. A late error adds a reason
                // to an outcome that is a failure either way; a late success would
                // change the outcome, and accepting one makes the deadline
                // advisory — the attempt did exceed its limit, and by then the
                // sweeper may already have adjudicated it stuck. Documented on
                // `JobConfig::timeout`, and pinned by
                // `test_attempts_settling_after_timeout_record_error_and_respect_max_attempts`.
                Some(Ok(Err(job_error))) => handler_errored(job_error),
                _ => WorkerAttemptResult::Errored(JobError::new(
                    JobErrorKind::Timeout,
                    format!("attempt exceeded {:?}", timeout.unwrap_or_default()),
                )),
            }
        }
    }
}

/// Aborts the handler task and waits a bounded time for it to unwind.
///
/// `JoinHandle::abort` only takes effect at the task's next yield point, so a
/// handler that blocks its runtime thread (a synchronous client, `std::fs`, a
/// CPU-bound loop) never completes. Waiting for it without a bound would pin
/// the job row, the processor slot, and — for cron jobs — every future
/// occurrence. Returns `None` when the task did not settle in time.
async fn join_after_abort(
    task: &mut tokio_util::task::AbortOnDropHandle<Result<Value, JobError>>,
) -> Option<Result<Result<Value, JobError>, tokio::task::JoinError>> {
    task.abort();
    match tokio::time::timeout(ATTEMPT_ABORT_JOIN_GRACE, task).await {
        Ok(result) => Some(result),
        Err(_) => {
            tracing::warn!(
                grace = ?ATTEMPT_ABORT_JOIN_GRACE,
                "handler did not yield after abort; finalizing without it. A handler that \
                 blocks its runtime thread cannot be cancelled — use spawn_blocking."
            );
            None
        }
    }
}

/// Rebuilds a handler's own [`JobError`] through [`JobError::new`], the one
/// place that substitutes the NUL PostgreSQL `text` cannot store (`22021`).
///
/// The constructor alone is not enough: `JobError`'s fields are public and
/// `IntoJobResult` is a public trait, so an error can reach this point without
/// ever having been through one — a struct literal, a deserialized error, a
/// user's own `IntoJobResult`. Storing such a message fails identically forever
/// while `finalize` retries once a second, so the attempt keeps its processor
/// slot and its row stays `running` under a healthy lease that nothing can
/// recover. Every handler-supplied error crosses into finalization here or in
/// [`classify_attempt_join`], and both go through this.
fn handler_errored(error: JobError) -> WorkerAttemptResult {
    WorkerAttemptResult::Errored(JobError::new(error.kind, error.message))
}

fn classify_attempt_join(
    result: Result<Result<Value, JobError>, tokio::task::JoinError>,
    cancelled: WorkerAttemptResult,
) -> WorkerAttemptResult {
    match result {
        // `jsonb` stores nesting `serde_json` cannot decode, so
        // `validate_finalization` refuses it and `finalize` would retry that
        // refusal once a second forever. Fail the attempt here instead, at the
        // one place a handler's value becomes a success.
        //
        // A NUL (`22P05`), a string past `jsonb`'s ceiling (`54000`), and
        // nesting `serde_json` cannot decode are all permanent: `finalize`
        // retries such a write once a second for ever while the attempt keeps
        // its row `running` and its processor slot. An attempt whose timeout is
        // disabled is then unrecoverable for as long as its worker heartbeats,
        // and one such result per slot stops the worker. Reported as what it is:
        // a result that cannot be encoded.
        Ok(Ok(value)) => match validate_json_document("job result", &value) {
            Err(message) => {
                WorkerAttemptResult::Errored(JobError::new(JobErrorKind::Decode, format!("result encode: {message}")))
            }
            Ok(_) => WorkerAttemptResult::Success(value),
        },
        Ok(Err(job_error)) => handler_errored(job_error),
        Err(join_error) if join_error.is_panic() => {
            WorkerAttemptResult::Errored(JobError::new(JobErrorKind::Panic, panic_message(join_error)))
        }
        Err(_) => cancelled,
    }
}

/// Applies the attempt's end state to the database. The in-flight guard and
/// worker ownership stay live while transient database errors are retried.
///
/// The retry is bounded by `force_shutdown`, not by the intake stop: closing
/// intake is shutdown's *first* durable act, so binding it to that token gave
/// every attempt finishing during the drain exactly zero retries — one pool
/// timeout and a job that had already succeeded was left `running`, then swept
/// to `aborted` with its result thrown away. The worker lease is deliberately
/// held alive for the whole drain, so nothing can recover the row while a
/// retry is in flight anyway. `drain_processors` caps the total at the
/// shutdown grace plus [`HARD_SHUTDOWN_TIMEOUT`] and aborts past it, so
/// retrying through the grace cannot hang shutdown.
///
/// Before shutdown, a burst also gives up once consecutive failures have lasted
/// its `dequeue_timeout`, and returns the error that ends the run. That is the
/// fetch loop's failed-dequeue budget, with the same granularity: the clock
/// starts at the first failure and is read after each one, so a call that never
/// answers can hold it past the budget for up to [`WORKER_DB_OPERATION_TIMEOUT`]
/// per attempt. Nothing else would end the retry: a processor
/// retrying here never goes idle, so once every processor is doing so the fetch
/// loop is never asked for work and its failed-dequeue budget is never spent —
/// a burst whose database went away mid-attempt never returned. The row is left
/// `running` for recovery once shutdown has expired this worker's lease.
async fn finalize(
    inner: &Arc<WorkerInner>,
    job: &JobRow,
    end: WorkerAttemptResult,
    abort_reason: &OnceLock<WorkerAbortReason>,
    force_shutdown: &CancellationToken,
    cooperative_shutdown: &CancellationToken,
) -> Result<WorkerProcessResult, Error> {
    // `build` refuses `burst` without a `dequeue_timeout`, so in burst mode
    // this is always `Some`.
    let burst_budget = inner.burst.then_some(inner.dequeue_timeout).flatten();
    let mut failing_since: Option<tokio::time::Instant> = None;
    let mut unanswered = HashSet::new();
    let mut decided_by = (None, false);
    let mut failure = FinalizeFailure { inner, counted: false };
    let mut force_deadline = None;
    let force_finalize = inner.force_finalize_timeout();
    let shutdown_write = inner.shutdown_write_timeout();
    let retry_interval = inner.retry_interval();
    loop {
        // After a try that lost its reply, only the same write can take the job for its own. What decided on it may
        // have changed since: the abort poll sees that the attempt lost its job, say, which was to this very write.
        if unanswered.is_empty() {
            decided_by = (abort_reason.get(), cooperative_shutdown.is_cancelled());
        }
        let (aborted_for, shutdown_began) = decided_by;
        let forced = force_shutdown.is_cancelled();
        let now = tokio::time::Instant::now();
        let deadline = if forced {
            let cap = *force_deadline.get_or_insert(now + force_finalize);
            if now >= cap {
                return Ok(WorkerProcessResult::Unconfirmed);
            }
            // Early enough for another, like a try in flight as the grace runs out. A refund needs no other: it gets
            // past a silent connection by itself; see `requeue_together`.
            let last_start = cap.checked_sub(shutdown_write).unwrap_or(now);
            let refund = aborted_for.is_none()
                && (matches!(end, WorkerAttemptResult::Cancelled)
                    || matches!(
                        &end,
                        WorkerAttemptResult::Errored(error) if error.kind == JobErrorKind::Aborted && shutdown_began
                    ));
            (now + inner.finalize_deadline).min(if refund || now >= last_start { cap } else { last_start })
        } else {
            now + inner.finalize_deadline
        };
        // A row lock must leave other processors a chance to use even a one-connection pool between retries.
        // A shutdown or retry also needs its tighter deadline on the server.
        let stopping = forced || cooperative_shutdown.is_cancelled();
        let first = failing_since.is_none() && !forced;
        let bound = if first && !stopping {
            FinalizeMode::First { hurried: inner.burst }
        } else {
            let grace_left = inner.shutdown_grace_deadline.get().map(|at| at.saturating_duration_since(now));
            let lock_limit = if stopping && grace_left.is_none_or(|left| left <= shutdown_write) {
                // In-flight attempts finalize concurrently. Split the budget across the writes
                // that must share each connection. Buffered refunds run serially and use the full count.
                let slots = inner.database.pool().options().get_max_connections().max(1) as usize;
                shutdown_lock_limit(inner, lock_inflight(&inner.inflight).len().div_ceil(slots))
            } else {
                Duration::from_secs(1).min(shutdown_write)
            };
            FinalizeMode::Bounded {
                deadline: WriteDeadline { at: deadline, exceeded: DB_OPERATION_DEADLINE_EXCEEDED },
                lock_limit,
                stopping,
                // Attempts that end together as the worker stops share their writes, as they do before. One at a time,
                // hundreds behind a small pool outlasted the shutdown, and finished jobs were left `running`.
                batched: first,
                hurried: stopping || inner.burst,
                in_doubt: false,
            }
        };
        let mut writes = FinalizeWrites { bound, unanswered: &mut unanswered };
        let attempt = try_finalize(inner, job, &end, aborted_for, shutdown_began, &mut writes);
        // A try in flight as the grace runs out ends early enough for another. Given the whole force window, one on a
        // connection that stopped answering had no successor, and up to a batch of finished jobs lost their outcomes.
        let grace_ran_out = async {
            force_shutdown.cancelled().await;
            let now = tokio::time::Instant::now();
            let cap = now + force_finalize;
            force_deadline = Some(cap);
            tokio::time::sleep_until(cap.checked_sub(shutdown_write).unwrap_or(now)).await;
        };
        // Up to a batch of jobs share a first try, so one on a connection that stopped answering leaves them half the
        // grace to be recorded one by one. Held until the grace ran out, they had too little time left for all of them.
        let grace_half_spent = async {
            cooperative_shutdown.cancelled().await;
            let grace_left = inner
                .shutdown_grace_deadline
                .get()
                .map_or(Duration::ZERO, |at| at.saturating_duration_since(tokio::time::Instant::now()));
            tokio::time::sleep((grace_left / 2).max(shutdown_write)).await;
        };
        let outcome = tokio::select! {
            result = with_db_deadline_at(deadline, attempt) => result,
            () = grace_ran_out, if !forced => Err(Error::WorkerTask(DB_OPERATION_DEADLINE_EXCEEDED)),
            () = grace_half_spent, if first => Err(Error::WorkerTask(DB_OPERATION_DEADLINE_EXCEEDED)),
        };
        match outcome {
            Ok(result) => {
                failure.settle();
                return Ok(result);
            }
            Err(error) => {
                // Reported, not merely logged: this loop pins its processor slot
                // until it succeeds, and a worker whose every slot is pinned
                // here issues no dequeue at all — so nothing else in the worker
                // has a statement left to fail, and health said `Ready` while it
                // processed nothing. See [`WorkerComponent::Finalize`]. A
                // refused transition is `Ok(false)`, not an error, so the
                // ordinary "the row moved on" path never lands here.
                failure.failed(&error);
                if force_shutdown.is_cancelled() {
                    // A short lock timeout gives other jobs a turn at the pool. Retry within
                    // the original force window, even if force arrived during a prior try.
                    let now = tokio::time::Instant::now();
                    let cap = *force_deadline.get_or_insert(now + force_finalize);
                    if now >= cap || matches!(error, Error::Db(sqlx::Error::PoolClosed) | Error::Config(_)) {
                        tracing::warn!(%error, "failed to finalize job during forced shutdown");
                        return Ok(WorkerProcessResult::Unconfirmed);
                    }
                    tokio::time::sleep_until(cap.min(now + Duration::from_millis(100))).await;
                    continue;
                }
                let since = *failing_since.get_or_insert_with(tokio::time::Instant::now);
                if !cooperative_shutdown.is_cancelled() && burst_budget.is_some_and(|budget| since.elapsed() >= budget)
                {
                    tracing::error!(%error, "failed to finalize job for the whole dequeue timeout; ending burst");
                    return Err(error);
                }
                tracing::error!(%error, "failed to finalize job; retrying");
                let pause = if cooperative_shutdown.is_cancelled() {
                    retry_interval
                } else {
                    budget_pause(burst_budget, failing_since, retry_interval)
                };
                tokio::select! {
                    biased;
                    _ = force_shutdown.cancelled() => continue,
                    _ = tokio::time::sleep(pause) => {}
                }
            }
        }
    }
}

/// One attempt's share of [`WorkerInner::finalize_failing`]: counted from its first failed finalization until it ends,
/// however it ends — recorded, abandoned at shutdown, or its task aborted.
///
/// The component recovers only once no attempt is counted. Recovered by any finalization that succeeded, it was
/// last-writer-wins across processors: with ten slots, one pinned by a row lock or a full disk was reported for the
/// moment between its own retries and cleared by every other slot's success — `Ready` for all but milliseconds of
/// each retry interval, and `since` reset each time — which is the stalled-slot report this component exists to give.
struct FinalizeFailure<'a> {
    inner: &'a WorkerInner,
    counted: bool,
}

impl FinalizeFailure<'_> {
    fn failed(&mut self, error: &Error) {
        let mut failing = self.inner.finalize_failing.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
        if !self.counted {
            *failing += 1;
            self.counted = true;
        }
        // Under the count's lock, so a concurrent `settle` cannot recover the component between the two.
        self.inner.health.failed(WorkerComponent::Finalize, error);
    }

    fn settle(&mut self) {
        if !self.counted {
            return;
        }
        let mut failing = self.inner.finalize_failing.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
        *failing -= 1;
        self.counted = false;
        if *failing == 0 {
            self.inner.health.recovered(WorkerComponent::Finalize);
        }
    }
}

impl Drop for FinalizeFailure<'_> {
    fn drop(&mut self) {
        self.settle();
    }
}

/// The writes of one try at recording an attempt's end.
struct FinalizeWrites<'a> {
    /// The lock policy chosen by [`finalize`].
    bound: FinalizeMode,
    /// What the attempt's writes so far may have left the job as, because the server never answered them. Only another
    /// write of the same outcome can take the job for its own.
    unanswered: &'a mut HashSet<JobStatus>,
}

impl FinalizeWrites<'_> {
    /// Makes `write`, which is to leave the job in `status`. Cut off before it is answered, it counts as unanswered.
    async fn settle(
        &mut self,
        status: JobStatus,
        write: impl AsyncFnOnce(FinalizeMode) -> Result<bool, Error>,
    ) -> Result<bool, Error> {
        let in_doubt = !self.unanswered.insert(status);
        let settled = write(if in_doubt { self.bound.doubted() } else { self.bound }).await;
        let unanswered = match &settled {
            // Whatever became of an earlier write, this one found it.
            Ok(_) => false,
            Err(error) => in_doubt || leaves_in_doubt(error),
        };
        if !unanswered {
            self.unanswered.remove(&status);
        }
        settled
    }

    /// Gives back an attempt this worker's shutdown ended, with a refund; `false` once the row is no longer the
    /// attempt's to give back.
    async fn refund(&mut self, inner: &WorkerInner, job: &JobRow, error: &str) -> Result<bool, Error> {
        let (reply, requeued) = oneshot::channel();
        let in_doubt = !self.unanswered.insert(JobStatus::Queued);
        let refund = DatabaseRefund { id: job.id, attempts: job.attempts, error: error.to_owned(), in_doubt };
        let _ = inner.refunds.send(PendingRefund { refund, reply });
        if let Ok(requeued) = requeued.await {
            self.unanswered.remove(&JobStatus::Queued);
            if requeued {
                // Not by the batch, as in `finish_worker_validated`.
                inner.database.count_outcome(JobStatus::Queued);
                return Ok(true);
            }
        }
        // Left out of the batch, locked or refused by its guards, the attempt has a write of its own, which tells
        // which of them it was.
        self.settle(JobStatus::Queued, async |bound| inner.database.requeue_shutdown(job, error, bound).await).await
    }
}

/// One try at recording `end`. What it is recorded as depends on why the attempt was aborted and on whether a shutdown
/// began.
async fn try_finalize(
    inner: &Arc<WorkerInner>,
    job: &JobRow,
    end: &WorkerAttemptResult,
    abort_reason: Option<&WorkerAbortReason>,
    shutdown_began: bool,
    writes: &mut FinalizeWrites<'_>,
) -> Result<WorkerProcessResult, Error> {
    let database = &inner.database;
    match end {
        WorkerAttemptResult::Success(value) => {
            finish_with_swept_fallback(
                inner,
                job,
                JobStatus::Complete,
                Some(value),
                None,
                WorkerProcessResult::Complete,
                writes,
            )
            .await
        }
        WorkerAttemptResult::Errored(error) => {
            // The global token says only that shutdown overlapped the outcome,
            // not that it caused it: a handler error, panic, timeout, or decode
            // failure can settle just before or during the same grace window.
            // Refund only an explicitly aborted handler outcome. That kind is
            // the handler's provenance that it stopped for cancellation; every
            // other kind remains a genuine attempt result. A user abort still
            // wins through `abort_reason` and the guarded database transition.
            if error.kind == JobErrorKind::Aborted && shutdown_began && abort_reason.is_none() {
                return match writes.refund(inner, job, &error.to_string()).await {
                    Ok(true) => Ok(WorkerProcessResult::Requeued),
                    // See the shutdown arm of `Cancelled` below.
                    Ok(false) => finish_aborted_fallback(database, job, writes).await,
                    Err(db_error) => Err(db_error),
                };
            }
            if job.is_retryable() && error.kind.is_retryable() {
                let stored_error = error.to_string();
                let retry = async |bound| database.retry(job, &stored_error, bound).await;
                match writes.settle(JobStatus::Queued, retry).await {
                    Ok(true) => Ok(WorkerProcessResult::Retried(error.clone())),
                    // Retry refused. `Database::retry` itself converts a
                    // sweeper-marked abort into this retry — the marker-guarded
                    // requeue carries the handler's error, so the sweeper
                    // losing the race to a real failure does not replace the
                    // reportable reason with its `swept` marker — which leaves
                    // a refusal meaning the row moved beyond this attempt: a
                    // user abort (never resurrected as a retry), another
                    // attempt's row, or no row at all. Classify from the row.
                    Ok(false) => swept_retry_refusal_result(inner, job, error.clone(), writes).await,
                    Err(db_error) => Err(db_error),
                }
            } else {
                let stored_error = error.to_string();
                finish_with_swept_fallback(
                    inner,
                    job,
                    JobStatus::Failed,
                    None,
                    Some(&stored_error),
                    WorkerProcessResult::Failed(error.clone()),
                    writes,
                )
                .await
            }
        }
        WorkerAttemptResult::Cancelled => match abort_reason {
            Some(WorkerAbortReason::Swept) if job.is_retryable() => {
                // No handler error to record: the attempt ended because the
                // sweeper took it away, and the marker already on the row says
                // exactly that.
                let error = JobError::new(JobErrorKind::Timeout, "swept");
                let retry = async |bound| database.retry_swept(job, bound).await;
                match writes.settle(JobStatus::Queued, retry).await {
                    Ok(true) => Ok(WorkerProcessResult::Retried(error)),
                    Ok(false) => swept_retry_refusal_result(inner, job, error, writes).await,
                    Err(db_error) => Err(db_error),
                }
            }
            Some(abort_reason) => {
                let reason = match abort_reason {
                    WorkerAbortReason::Swept => "swept",
                    WorkerAbortReason::User(reason) => reason.as_str(),
                    WorkerAbortReason::Missing => "job row was deleted while the attempt was running",
                    // The row is another attempt's now. Every write path guards
                    // on `(attempts, worker_id)`, so recording anything here
                    // would be refused; report it unconfirmed and leave the row
                    // to its owner.
                    WorkerAbortReason::Superseded => {
                        return Ok(WorkerProcessResult::Unconfirmed);
                    }
                };
                let error = JobError::new(JobErrorKind::Aborted, reason);
                // The operator can take over a sweep request between the abort poll and this write.
                // Preserve the current reason under the row lock, including a still-current sweep marker.
                let stored = (!matches!(abort_reason, WorkerAbortReason::Swept)).then_some(reason);
                let abort =
                    async |bound| finish_worker_validated(inner, job, JobStatus::Aborted, None, stored, bound).await;
                match writes.settle(JobStatus::Aborted, abort).await {
                    Ok(true) => Ok(WorkerProcessResult::Aborted(error)),
                    Ok(false) => Ok(WorkerProcessResult::Unconfirmed),
                    Err(db_error) => Err(db_error),
                }
            }
            // Shutdown: requeue unconditionally. Two refusals still leave the row this attempt's own: a user abort that
            // landed before the abort loop saw it (`aborting` without the sweeper's marker pair, which a requeue must
            // never resurrect), and a refund refused at the `max_attempts` ceiling. The abort fallback finishes both,
            // the user abort under the operator's own reason. Left `aborting`, the row waited for a sweeper to reach it
            // once this worker's lease had lapsed — holding its dedupe key and every waiter until then, and
            // indefinitely when no worker was left running. A row that truly moved on refuses the fallback too.
            None => match writes.refund(inner, job, "cancelled").await {
                Ok(true) => Ok(WorkerProcessResult::Requeued),
                Ok(false) => finish_aborted_fallback(database, job, writes).await,
                Err(db_error) => Err(db_error),
            },
        },
        // A refusal usually means the row moved beyond this attempt while the
        // bounce was in flight, but two refusals leave it still ours: a user
        // abort that raced the bounce (`aborting` without the sweeper's
        // marker pair), and a refund refused at the `max_attempts` ceiling.
        // The abort fallback settles all three — it finishes a still-owned
        // row `aborted` while preserving a user abort's stored reason, and
        // no-ops into `Unconfirmed` when the row truly moved on. Returning
        // `Unconfirmed` directly here left the user-abort case `aborting`
        // under a live worker that had already forgotten it, beyond the abort
        // loop (its in-flight entry is removed with this processor) and
        // beyond the sweeper (a live lease defers to the owner).
        WorkerAttemptResult::Unhandled => {
            let bounce = async |bound| database.requeue_unhandled(job, bound).await;
            match writes.settle(JobStatus::Queued, bounce).await {
                Ok(true) => Ok(WorkerProcessResult::Bounced),
                Ok(false) => finish_aborted_fallback(database, job, writes).await,
                Err(db_error) => Err(db_error),
            }
        }
    }
}

async fn finish_with_swept_fallback(
    inner: &Arc<WorkerInner>,
    job: &JobRow,
    status: JobStatus,
    result: Option<&Value>,
    error: Option<&str>,
    process_result: WorkerProcessResult,
    writes: &mut FinalizeWrites<'_>,
) -> Result<WorkerProcessResult, Error> {
    // `Database::finish` already lets a handler complete through a sweeper's
    // grace window while never overwriting a user-requested abort.
    let finish = async |bound| finish_worker_validated(inner, job, status, result, error, bound).await;
    if writes.settle(status, finish).await? {
        return Ok(process_result);
    }
    finish_aborted_fallback(&inner.database, job, writes).await
}

async fn finish_aborted_fallback(
    database: &Database,
    job: &JobRow,
    writes: &mut FinalizeWrites<'_>,
) -> Result<WorkerProcessResult, Error> {
    let aborted = JobError::new(JobErrorKind::Aborted, "abort requested during attempt");
    let abort = async |bound| database.finish_validated(job, JobStatus::Aborted, None, None, bound).await;
    match writes.settle(JobStatus::Aborted, abort).await {
        Ok(true) => Ok(WorkerProcessResult::Aborted(aborted)),
        Ok(false) => {
            tracing::debug!("job already finalized elsewhere (likely swept)");
            Ok(WorkerProcessResult::Unconfirmed)
        }
        Err(db_error) => Err(db_error),
    }
}

async fn swept_retry_refusal_result(
    inner: &Arc<WorkerInner>,
    job: &JobRow,
    retry_error: JobError,
    writes: &mut FinalizeWrites<'_>,
) -> Result<WorkerProcessResult, Error> {
    // The retry was refused. Only its attempt number, status and any abort reason matter here.
    // A SQL writer can have changed the documents since the claim, even to values this worker cannot decode.
    let mut patience = inner.database.io_timeout();
    let deadline = writes.bound.read_deadline();
    let current = inner.database.job_outcome(job.id, false, deadline, &mut patience).await?;
    let status = current.as_ref().map(|current| current.status);
    if status == Some(JobStatus::Queued) || current.as_ref().is_some_and(|current| current.attempts > job.attempts) {
        return Ok(WorkerProcessResult::RetriedElsewhere(retry_error));
    }
    // Still this attempt's own row: a SQL writer lowered `max_attempts` since the claim, which leaves nothing to
    // retry with. Unfinished, it stayed `running`, dedupe key and all, for as long as this worker lived.
    let mut outcome = if status == Some(JobStatus::Running) || writes.unanswered.contains(&JobStatus::Failed) {
        let error = retry_error.to_string();
        let failed = WorkerProcessResult::Failed(retry_error);
        finish_with_swept_fallback(inner, job, JobStatus::Failed, None, Some(&error), failed, writes).await?
    } else if status == Some(JobStatus::Aborting) || writes.unanswered.contains(&JobStatus::Aborted) {
        finish_aborted_fallback(&inner.database, job, writes).await?
    } else {
        WorkerProcessResult::Unconfirmed
    };
    // Neither requeue this follows ever writes `aborted`, so unless the fallback did, another actor finished the row:
    // the sweeper, which counted the abort it made. Counting it again here put it on this worker's heartbeat as well.
    if matches!(outcome, WorkerProcessResult::Unconfirmed)
        && let Some(current) = current
        && current.status == JobStatus::Aborted
    {
        let error = JobError::new(JobErrorKind::Aborted, current.error.as_deref().unwrap_or("aborted"));
        outcome = WorkerProcessResult::AbortedElsewhere(error);
    }
    Ok(outcome)
}

fn panic_message(join_error: tokio::task::JoinError) -> String {
    let payload = join_error.into_panic();
    let message = if let Some(message) = payload.downcast_ref::<&str>() {
        (*message).to_string()
    } else if let Some(message) = payload.downcast_ref::<String>() {
        message.clone()
    } else {
        "handler panicked".to_string()
    };
    drop_panic_payload(payload);
    message
}

/// Drops what a handler panicked with. That is a value of the handler's own, and one that panics again as it is dropped
/// would end the worker with it.
fn drop_panic_payload(payload: Box<dyn std::any::Any + Send>) {
    if let Err(another) = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| drop(payload))) {
        // Leaked, because dropping it can panic just as well.
        std::mem::forget(another);
    }
}

/// Cancels in-flight attempts whose rows moved to `aborting`/`aborted`, were
/// taken away by recovery — requeued, or re-claimed as a later attempt — or
/// disappeared.
async fn abort_loop(inner: Arc<WorkerInner>, stop_intake: CancellationToken, token: CancellationToken) {
    let mut interval = tokio::time::interval(inner.timers.abort);
    interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    loop {
        tokio::select! {
            _ = token.cancelled() => return,
            _ = interval.tick() => {}
        }
        let claims: Vec<DatabaseAbortClaim> = lock_inflight(&inner.inflight)
            .keys()
            .map(|(id, attempts)| DatabaseAbortClaim { id: *id, attempts: *attempts })
            .collect();
        if claims.is_empty() {
            inner.health.recovered(WorkerComponent::Abort);
            continue;
        }
        // Cancellable mid-poll, like every other timer loop: `stop_timers`
        // gives all of them one second *together*, and a statement that is
        // already on the wire cannot be hurried. Without this, a poll caught by
        // a lock wait or a slow round trip turned an otherwise clean shutdown
        // into `Error::WorkerTask("timer shutdown timed out")`. Dropping this
        // read costs nothing: it is a `SELECT`, and by the time the timer token
        // is cancelled the processors have already drained.
        let poll = async {
            let mut connection = inner.database.acquire().await?;
            // While it waits for its connection, a poll holds up nobody, and in a busy pool that can take longer than
            // a stop leaves it.
            let aborting = inner.database.aborting_of(&mut connection, &claims, inner.id);
            with_db_deadline_or_stop(&inner, &stop_intake, aborting).await
        };
        let poll = tokio::select! {
            biased;
            _ = token.cancelled() => return,
            poll = with_db_deadline(poll) => poll,
        };
        let poll = match poll {
            Ok(poll) => poll,
            Err(error) => {
                inner.health.failed(WorkerComponent::Abort, &error);
                tracing::warn!(%error, "abort poll failed");
                continue;
            }
        };
        inner.health.recovered(WorkerComponent::Abort);
        // By `(id, attempts)`, so a row this worker re-claimed in the meantime is a different entry: an attempt that
        // lost its row is cancelled and its live successor is left alone.
        let running = |id, attempts| lock_inflight(&inner.inflight).get(&(id, attempts)).cloned();
        for aborting in poll.aborting {
            let Some(entry) = running(aborting.id, aborting.attempts) else { continue };
            // No worker check here: `aborting_of` reports a row whose `worker_id` is not this worker's as superseded,
            // so everything that reaches `aborting` is already ours.
            let reason = if aborting.swept {
                WorkerAbortReason::Swept
            } else {
                WorkerAbortReason::User(aborting.reason.unwrap_or_else(|| "aborted".to_string()))
            };
            entry.request_abort(reason, inner.abort_grace);
        }
        for claim in poll.missing {
            let Some(entry) = running(claim.id, claim.attempts) else { continue };
            entry.request_abort(WorkerAbortReason::Missing, inner.abort_grace);
            tracing::warn!(job.id = %claim.id, "in-flight job row was deleted; cancelling its handler");
        }
        for claim in poll.superseded {
            let Some(entry) = running(claim.id, claim.attempts) else { continue };
            entry.request_abort(WorkerAbortReason::Superseded, inner.abort_grace);
            // `claim`, as the `job.run` span names the raw counter: `attempt` there excludes refunded claims, and the
            // poll knows nothing of the attempt beyond this key.
            tracing::warn!(
                job.id = %claim.id,
                claim = claim.attempts,
                "in-flight job row is no longer this attempt's; cancelling its handler"
            );
        }
    }
}

async fn notification_health_loop(
    inner: Arc<WorkerInner>,
    token: CancellationToken,
    mut health: watch::Receiver<Option<String>>,
) {
    loop {
        match health.borrow_and_update().clone() {
            Some(error) => inner.health.failed(WorkerComponent::Notification, &error),
            None => inner.health.recovered(WorkerComponent::Notification),
        }
        // Starts the listener again if it ended with a runtime that is not this worker's.
        inner.database.notify_listener();
        // The queue `inner` holds keeps the sender, so every change is a report.
        if token.run_until_cancelled(health.changed()).await.is_none() {
            return;
        }
    }
}

/// The shortest interval the schedule loop may poll at.
const MIN_SCHEDULE_INTERVAL: Duration = Duration::from_millis(100);

/// The interval the schedule loop polls at: `configured`, or a quarter of the tightest misfire grace among `crons` if
/// that is shorter, so each occurrence meets a pass while it can still be published (see [`WorkerTimers::schedule`]).
fn schedule_interval(configured: Duration, crons: &[JobCronEntry], now: jiff::Timestamp) -> Duration {
    crons
        .iter()
        .filter_map(|entry| entry.tightest_grace(now))
        .map(|grace| (grace / 4).max(MIN_SCHEDULE_INTERVAL))
        .fold(configured, Duration::min)
}

// A writer may hold many keys at once. Where another cron could miss its grace, share at most
// one polling period of lock waits across startup or a whole pass, including reconciliation.
// Divide the server wait itself. Time spent on earlier network round trips must not
// leave every later key subject to a one-millisecond timeout.
fn cron_lock_share(period: Duration, count: usize, registered: usize) -> Duration {
    let budget = Duration::from_millis(500);
    if registered <= 1 {
        return budget;
    }
    (budget.min(period) / u32::try_from(count.max(1)).unwrap_or(u32::MAX)).max(Duration::from_millis(1))
}

/// Advances durable cron cursors. Schedule rows are the authority; local
/// entries only act when their revision and canonical definition still match.
async fn schedule_loop(
    inner: Arc<WorkerInner>,
    token: CancellationToken,
    mut holder_warned: HashSet<String>,
    mut state: CronSchedulingState,
    period: Duration,
) {
    if period < inner.timers.schedule {
        tracing::warn!(
            worker.id = %inner.id,
            configured = ?inner.timers.schedule,
            polling = ?period,
            "the cron schedule timer is slower than a cron's misfire grace allows; polling faster instead"
        );
    }
    state.stopping = token.clone();
    let mut interval = tokio::time::interval(period);
    interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    loop {
        tokio::select! {
            biased;
            _ = token.cancelled() => return,
            _ = interval.tick() => {}
        }
        let pass = run_cron_pass(&inner, &mut holder_warned, &mut state, None, period);
        // Most of the timer step, whose expiry fails the run.
        let limit = inner.shutdown_step_timeout() * 3 / 4;
        if finish_under_way(token.cancelled(), limit, pass).await.is_none() {
            return;
        }
    }
}

/// Runs one scheduling pass under a deadline, like every other worker database loop.
///
/// In its last sixth, ten seconds, a pass starts no other cron. One that was cut off with a commit under way left
/// nobody to log the occurrence that this published.
///
/// The next pass makes up for one that ends early. `due_crons` selects whatever is still due, the occurrence claims
/// keep a republish from firing twice, and each published cron has advanced its own cursor.
async fn run_cron_pass(
    inner: &Arc<WorkerInner>,
    holder_warned: &mut HashSet<String>,
    state: &mut CronSchedulingState,
    through: Option<Timestamp>,
    period: Duration,
) -> CronPassOutcome {
    let pass_ends = tokio::time::Instant::now() + inner.cron_pass_timeout;
    let pass = schedule_crons_once(inner, holder_warned, state, through, period, pass_ends);
    let outcome = match tokio::time::timeout_at(pass_ends, pass).await {
        Ok(outcome) if !outcome.unfinished => return outcome,
        Ok(outcome) => outcome,
        Err(_) => {
            inner.health.failed(WorkerComponent::Scheduler, &CRON_PASS_DEADLINE_EXCEEDED);
            CronPassOutcome { unfinished: true, advance_again: false, failing: true }
        }
    };
    tracing::warn!(worker.id = %inner.id, "{CRON_PASS_DEADLINE_EXCEEDED}");
    outcome
}

/// Schedules every cron occurrence due when a burst starts, without admitting
/// recurrences that become due while the queue is draining.
///
/// Trouble is retried within the burst's `dequeue_timeout`, exactly as the
/// fetch loop treats failed dequeues, and then fails the run: a burst is a
/// cron or CI invocation that exits on [`Worker::run_until`]'s result, and an
/// exit code of zero with a due occurrence unpublished — or unknowable,
/// because its reconciliation kept failing — is the silent failure the burst
/// contract exists to rule out. A cron *disabled* by revision arbitration or a
/// rejected definition is not trouble: that is the documented rolling-deploy
/// state, it degrades health, and ordinary jobs keep flowing. Only the
/// transient set counts against the budget: the crons whose reconciliation or
/// `schedule_cron` failed in the last pass, and not those that wait for
/// another transaction's lock or have not had their turn yet.
async fn schedule_burst_crons(
    inner: &Arc<WorkerInner>,
    holder_warned: &mut HashSet<String>,
    state: &mut CronSchedulingState,
) -> Result<(), Error> {
    const FAILED: Error = Error::WorkerTask("burst cron scheduling failed for the whole dequeue timeout");
    const LOCKED: Error =
        Error::WorkerTask("burst cron scheduling waited too long for locks held by other transactions");
    // `build` refuses burst mode without a dequeue timeout, so the fallback is
    // unreachable — and fails closed if that ever changes.
    let budget = inner.dequeue_timeout.unwrap_or(Duration::ZERO);
    let deadline = tokio::time::Instant::now() + budget;
    // The budget bounds how long *trouble* is retried, never a healthy first
    // attempt: a caller may configure it in nanoseconds to mean "one look and
    // out", and clamping individual operations to it starved reads that would
    // have answered in a millisecond. A genuinely wedged operation therefore
    // still costs up to one `WORKER_DB_OPERATION_TIMEOUT` before the budget
    // takes over, which is the documented worst case.
    let through = loop {
        match with_db_deadline(inner.database.now()).await {
            Ok(through) => break through,
            Err(error) => {
                let mut failures = state.failures();
                failures.push(format!("could not read burst cron boundary: {error}"));
                inner.health.failed(WorkerComponent::Scheduler, &failures.join("; "));
                let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
                if remaining.is_zero() {
                    return Err(FAILED);
                }
                tokio::time::sleep(inner.retry_interval().min(remaining)).await;
            }
        }
    };
    let mut failing_since = None;
    let mut waiting_since = None;
    loop {
        let started = tokio::time::Instant::now();
        let outcome = run_cron_pass(inner, holder_warned, state, Some(through), inner.timers.schedule).await;
        if state.stopping.is_cancelled() {
            return Ok(());
        }
        // A cron that failed to be published is not out of trouble once it is reconciled again.
        if !outcome.failing && state.unpublished.is_empty() {
            failing_since = None;
        }
        if outcome.advance_again {
            continue;
        }
        if !outcome.failing && !outcome.unfinished && state.contended.is_empty() {
            return Ok(());
        }
        // A burst has no later tick to leave a cron to. If only locks that other transactions hold are in the way, it
        // waits for them for a minute, however small its budget. The budget for trouble runs from the first pass that
        // failed and got nowhere, and starts over after such a wait.
        let now = tokio::time::Instant::now();
        let give_up_at = if outcome.failing {
            *failing_since.get_or_insert(now) + budget
        } else {
            failing_since = None;
            deadline.max(*waiting_since.get_or_insert(started) + inner.cron_pass_timeout)
        };
        let remaining = give_up_at.saturating_duration_since(now);
        // No timer is finer than a millisecond.
        if remaining < Duration::from_millis(1) {
            return Err(if outcome.failing || state.contended.is_empty() { FAILED } else { LOCKED });
        }
        tokio::time::sleep(inner.retry_interval().min(remaining)).await;
    }
}

/// What startup reconciliation decided about this worker's crons.
#[derive(Default)]
struct CronSchedulingState {
    /// Cancelled when the worker is stopped. While its jobs finish, crons are scheduled as before, but each database
    /// operation gets only [`WorkerInner::shutdown_write_timeout`] once stopped; see [`with_db_deadline_or_stop`].
    stop_intake: CancellationToken,
    /// Cancelled when scheduling is to end. No other cron is started then, so that those under way are done in time;
    /// see [`finish_under_way`].
    stopping: CancellationToken,
    /// Dedupe keys this worker must not schedule.
    disabled: HashSet<String>,
    /// Dedupe keys that need reconciling again for a reason that may pass on a
    /// later attempt — a reconciliation that failed transiently or found its
    /// schedule row held, or a schedule row that went missing under a running
    /// worker — so every scheduling pass retries them, once it has scheduled
    /// the rest.
    unreconciled: HashSet<String>,
    /// Dedupe keys of the crons whose last publication failed, whether or not they have been reconciled since.
    unpublished: HashSet<String>,
    /// Why each permanently rejected cron was disabled. Held apart from
    /// [`Self::rejected`] and never cleared: a disabled cron is never
    /// re-evaluated, so nothing can ever re-add its failure, and folding it in
    /// with the retryable ones let an *unrelated* transient cron recovering
    /// erase it and report the worker healthy.
    disabled_reasons: Vec<String>,
    /// Reconciliation failures that a later attempt may clear, keyed by dedupe key so a cron that never had a turn in
    /// an out-of-time pass keeps its error.
    rejected: HashMap<String, String>,
    /// Pass-level error when reconciliation could not read the database clock.
    clock_error: Option<String>,
    /// Consecutive passes in which another transaction held a lock that each cron
    /// needs to be published or reconciled: on its schedule row, its dedupe key,
    /// or the notifications of a commit. Entries disappear after a pass gets the
    /// cron through, or finds it neither due nor waiting to be reconciled.
    contended: HashMap<String, u32>,
    /// Dedupe keys of the crons that ever met such a lock, and whether they did while they were to be reconciled.
    ever_contended: HashSet<(String, bool)>,
}

impl CronSchedulingState {
    /// Every reconciliation failure still in force, permanent ones first. The others are sorted, because each pass
    /// finds them in an order of its own and health would report the same failures as a change.
    fn failures(&self) -> Vec<String> {
        let mut rejected: Vec<String> = self.rejected.values().cloned().chain(self.clock_error.clone()).collect();
        rejected.sort();
        let mut contended: Vec<String> = self
            .contended
            .iter()
            .filter(|(_, ticks)| **ticks >= MAX_CRON_CONTENDED_TICKS)
            .map(|(key, _)| {
                format!(
                    "{key}: other transactions held a lock the cron needs for at least \
                     {MAX_CRON_CONTENDED_TICKS} consecutive passes"
                )
            })
            .collect();
        contended.sort();
        [self.disabled_reasons.clone(), rejected, contended].concat()
    }
}

/// Reconciles every registered cron against the durable schedule rows.
///
/// A cron problem never stops the worker. A superseded revision is normal for
/// a not-yet-upgraded process during a rolling deploy, but it is also the
/// permanent state after an unsafe rollback. Both supersession and rejected
/// definitions therefore degrade `Scheduler` health while ordinary jobs keep
/// flowing.
async fn reconcile_all_crons(inner: &Arc<WorkerInner>, state: &mut CronSchedulingState, period: Duration) {
    // An unchanged registry should not make every restarting worker upsert every key.
    // Bound the size of the JSONB arrays. A failed precheck leaves the regular path intact.
    if !inner.burst && inner.crons.len() > 1 {
        for entries in inner.crons.chunks(32) {
            match with_db_deadline(inner.database.matching_crons(entries)).await {
                Ok(keys) => {
                    for key in keys {
                        state.unreconciled.remove(&key);
                    }
                }
                Err(error) => {
                    tracing::debug!(%error, "could not check stored cron definitions");
                    break;
                }
            }
        }
    }
    let lock_wait = if inner.burst {
        inner.burst_cron_lock_wait()
    } else {
        cron_lock_share(period, state.unreconciled.len(), inner.crons.len())
    };
    reconcile_crons_into(inner, state, lock_wait, None).await;
    let failures = state.failures();
    if failures.is_empty() {
        inner.health.recovered(WorkerComponent::Scheduler);
    } else {
        inner.health.failed(WorkerComponent::Scheduler, &failures.join("; "));
    }
}

/// The order in which a pass takes `crons`. It is random, so that none of them is always last, and several workers do
/// not all start with the same ones. Only those that met a lock when they were last tried come after the others: enough
/// of them to fill a pass could keep the rest from ever having their turn.
fn in_turn<'a>(mut crons: Vec<&'a JobCronEntry>, contended: &HashMap<String, u32>) -> Vec<&'a JobCronEntry> {
    crons.shuffle(&mut rand::rng());
    crons.sort_by_key(|entry| contended.contains_key(&entry.dedupe_key));
    crons
}

/// Runs `operation` on several of `crons` at once, passing each outcome to `settle` as it arrives. Once `settle`
/// breaks, `stopping` is cancelled or the pass that ends at `pass_ends` is in its last sixth, no other cron is started,
/// but those under way are still waited for. Returns how many crons the last two kept from their turn.
///
/// Publishing one cron takes a dozen round trips, and an occurrence of a minutely cron is skipped once it is twelve
/// seconds late. One at a time, at 25 milliseconds a round trip, a worker reached only the first 40 of 100 crons due
/// together, and the rest never ran.
///
/// They take up to half of the pool, because the worker's other loops need connections too, and at most four of them.
/// PostgreSQL commits transactions that notify one at a time, and a publication that waits too long for its turn is
/// rolled back.
///
/// Everything runs on the caller's task, so `settle` has seen every operation that finished before a pass is cut short.
async fn run_crons<'a, F: Future>(
    inner: &WorkerInner,
    stopping: &CancellationToken,
    pass_ends: Option<tokio::time::Instant>,
    crons: Vec<&'a JobCronEntry>,
    operation: impl Fn(&'a JobCronEntry) -> F,
    mut settle: impl FnMut(&JobCronEntry, F::Output) -> ControlFlow<()>,
) -> usize {
    let at_once = (inner.database.pool().options().get_max_connections() / 2).clamp(1, 4) as usize;
    let mut crons = crons.into_iter();
    let mut running = Vec::with_capacity(at_once);
    loop {
        while running.len() < at_once
            && !stopping.is_cancelled()
            && pass_ends.is_none_or(|end| tokio::time::Instant::now() + inner.cron_pass_timeout / 6 < end)
            && let Some(entry) = crons.next()
        {
            running.push((entry, Box::pin(operation(entry))));
        }
        if running.is_empty() {
            return crons.len();
        }
        let (entry, outcome) = std::future::poll_fn(|context| {
            for index in 0..running.len() {
                if let Poll::Ready(outcome) = running[index].1.as_mut().poll(context) {
                    return Poll::Ready((running.swap_remove(index).0, outcome));
                }
            }
            Poll::Pending
        })
        .await;
        if settle(entry, outcome).is_break() {
            crons = Vec::new().into_iter();
        }
    }
}

/// Reconciles pending crons, waiting for up to `lock_wait` for each one's schedule row, and leaves health reporting to
/// the caller. Returns how many crons did not have their turn; see [`run_crons`].
async fn reconcile_crons_into(
    inner: &Arc<WorkerInner>,
    state: &mut CronSchedulingState,
    lock_wait: Duration,
    pass_ends: Option<tokio::time::Instant>,
) -> usize {
    let pending = inner.crons.iter().filter(|entry| state.unreconciled.contains(&entry.dedupe_key)).collect();
    let pending = in_turn(pending, &state.contended);
    let stop_intake = state.stop_intake.clone();
    let reconcile = async |entry| {
        // One clock reading per entry. `reconcile_cron` is a round trip of its
        // own, so a reading shared across the loop is already stale by the time
        // a large registry reaches its last entries — and a cursor computed
        // from a stale clock lands in the past, making the cron instantly "due"
        // with an occurrence its own misfire policy then has to skip.
        let now = async {
            let mut connection = inner.database.acquire().await?;
            with_db_deadline_or_stop(inner, &stop_intake, Database::now_on(&mut connection)).await
        };
        let now = with_db_deadline(now).await?;
        let reconciled = async {
            let mut connection = inner.database.acquire().await?;
            let reconcile = inner.database.reconcile_cron(&mut connection, entry, now, lock_wait);
            with_db_deadline_or_stop(inner, &stop_intake, reconcile).await
        };
        Ok(with_db_deadline(reconciled).await)
    };
    let mut clock_ok = false;
    let mut clock_err = None;
    let mut failures = CronFailures::logged_as(|CronFailure { cron, dedupe_key, crons, error }| {
        tracing::error!(%cron, %dedupe_key, crons, %error, permanent = false, "cron reconciliation failed");
    });
    let settle = |entry: &JobCronEntry, outcome: Result<Result<DatabaseCronAuthority, Error>, Error>| {
        let reconciled = match outcome {
            Ok(reconciled) => {
                clock_ok = true;
                reconciled
            }
            Err(error) => {
                // Infrastructure, not a definition problem: a pool timeout or a
                // failover during a rolling restart must not silently stop every
                // cron for the rest of this process's life, so all of them stay
                // pending and the scheduling loop retries them. The rest are left
                // to its next pass: each would only try to connect once more.
                if clock_err.is_none() {
                    let crons = state.unreconciled.len();
                    tracing::error!(crons, %error, "cron reconciliation could not read the database clock");
                    clock_err = Some(format!("could not read the database clock: {error}"));
                }
                return ControlFlow::Break(());
            }
        };
        if !matches!(reconciled, Ok(DatabaseCronAuthority::Contended)) {
            state.contended.remove(&entry.dedupe_key);
        }
        match reconciled {
            Ok(DatabaseCronAuthority::Active) => {
                state.unreconciled.remove(&entry.dedupe_key);
                state.rejected.remove(&entry.dedupe_key);
            }
            // Another transaction held the schedule row for the whole wait
            // reconciliation allows it. Retried like a transient failure, and
            // reported with a warning on the first pass of a run and degraded
            // health once the run persists.
            Ok(DatabaseCronAuthority::Contended) => {
                state.unreconciled.insert(entry.dedupe_key.clone());
                state.rejected.remove(&entry.dedupe_key);
                let ticks = state.contended.entry(entry.dedupe_key.clone()).or_default();
                *ticks = ticks.saturating_add(1);
                if *ticks == 1 {
                    tracing::warn!(
                        cron = %entry.template.name,
                        dedupe_key = %entry.dedupe_key,
                        "cron schedule row is locked by another transaction; reconciliation deferred"
                    );
                }
            }
            Ok(DatabaseCronAuthority::Inactive { revision }) => {
                tracing::info!(
                    cron = %entry.template.name,
                    dedupe_key = %entry.dedupe_key,
                    local.revision = entry.options.revision,
                    authority.revision = revision,
                    "cron superseded by a higher revision; not scheduled by this worker"
                );
                state.unreconciled.remove(&entry.dedupe_key);
                state.rejected.remove(&entry.dedupe_key);
                state.disabled.insert(entry.dedupe_key.clone());
                state.disabled_reasons.push(format!(
                    "{}: local cron revision {} is superseded by durable revision {}",
                    entry.dedupe_key, entry.options.revision, revision
                ));
            }
            // A rejected *definition* is a deploy mistake that no retry can
            // fix, so it disables the cron. Anything else is treated as
            // transient and retried on the next scheduling pass.
            Err(error @ Error::Config(_)) => {
                tracing::error!(
                    cron = %entry.template.name,
                    dedupe_key = %entry.dedupe_key,
                    %error,
                    permanent = true,
                    "cron reconciliation failed"
                );
                state.unreconciled.remove(&entry.dedupe_key);
                state.rejected.remove(&entry.dedupe_key);
                state.disabled.insert(entry.dedupe_key.clone());
                state.disabled_reasons.push(format!("{}: {error}", entry.dedupe_key));
            }
            Err(error) => {
                state.unreconciled.insert(entry.dedupe_key.clone());
                state.rejected.insert(entry.dedupe_key.clone(), format!("{}: {error}", entry.dedupe_key));
                failures.add(entry, error.to_string());
            }
        }
        ControlFlow::Continue(())
    };
    let left = run_crons(inner, &state.stopping, pass_ends, pending, reconcile, settle).await;
    if let Some(error) = clock_err {
        state.clock_error = Some(error);
    } else if clock_ok {
        state.clock_error = None;
    }
    left
}

/// Why crons failed in one pass, with one entry for each different error. An outage fails all of them alike on every
/// pass, and a line for each cron every second buried the rest of the log.
struct CronFailures {
    /// Called for each entry when the pass is over, or dropped at its deadline.
    log: fn(&CronFailure),
    failures: Vec<CronFailure>,
}

struct CronFailure {
    /// The name and the dedupe key of the first cron that failed with `error`.
    cron: String,
    dedupe_key: String,
    /// How many crons failed with `error`.
    crons: usize,
    error: String,
}

impl CronFailures {
    fn logged_as(log: fn(&CronFailure)) -> Self {
        Self { log, failures: Vec::new() }
    }

    fn add(&mut self, entry: &JobCronEntry, error: String) {
        if let Some(known) = self.failures.iter_mut().find(|known| known.error == error) {
            known.crons += 1;
            return;
        }
        self.failures.push(CronFailure {
            cron: entry.template.name.clone(),
            dedupe_key: entry.dedupe_key.clone(),
            crons: 1,
            error,
        });
    }
}

impl Drop for CronFailures {
    fn drop(&mut self) {
        self.failures.iter().for_each(self.log);
    }
}

struct CronPassOutcome {
    /// The pass ran out of time before every cron had its turn.
    unfinished: bool,
    /// The pass got a burst further, so another one follows at once, whatever its budget. Each cron does that only a
    /// limited number of times, or a burst could go on without end.
    advance_again: bool,
    /// A cron could not be published or reconciled, or the pass was cut off.
    failing: bool,
}

/// One scheduling pass: publishes whatever is due among the crons this worker
/// has reconciled, then retries reconciling the rest, and reports the outcome
/// on [`WorkerComponent::Scheduler`]. The outcome tells a burst, whose
/// crons are those due by `through`, whether another immediate pass is
/// warranted and whether any scheduling failure remains unresolved.
///
/// Reconciliation goes second so that it cannot hold back the rest. A cron is
/// retried here because something kept it from settling — a database blip, a
/// schedule row lost under the worker, a row another transaction held — and
/// retried first, it stood between every reconciled cron and its occurrence:
/// a held row, which reconciliation once waited on without bound, stopped
/// every cron of the worker's for as long as it was held.
async fn schedule_crons_once(
    inner: &Arc<WorkerInner>,
    holder_warned: &mut HashSet<String>,
    state: &mut CronSchedulingState,
    through: Option<Timestamp>,
    period: Duration,
    pass_ends: tokio::time::Instant,
) -> CronPassOutcome {
    let mut pass_failures = Vec::new();
    let mut failed_keys = HashSet::new();
    let (candidates, revisions): (Vec<_>, Vec<_>) = inner
        .crons
        .iter()
        .filter(|entry| !state.disabled.contains(&entry.dedupe_key) && !state.unreconciled.contains(&entry.dedupe_key))
        // JobCronEntry validated the revision against PostgreSQL bigint at registration.
        .map(|entry| (entry.dedupe_key.as_str(), entry.options.revision as i64))
        .unzip();
    // One read for the whole registry instead of a transaction per cron, and
    // none at all for a worker whose crons are every one of them disabled —
    // the permanent state of a worker a higher revision has superseded. The
    // pre-filter is an optimisation only, so a failure falls back to asking
    // every cron directly rather than skipping the pass.
    let due = if candidates.is_empty() {
        HashSet::new()
    } else {
        let due = async {
            let mut connection = inner.database.acquire().await?;
            // The wait for the connection does not count, as for the poll in `abort_loop`.
            let due = inner.database.due_crons(&mut connection, &candidates, &revisions, through);
            with_db_deadline_or_stop(inner, &state.stop_intake, due).await
        };
        match due.await {
            Ok(due) => due,
            // While stopping, do not fan out to every cron on a failed due-check; a silent connection would otherwise
            // multiply into up to four concurrent transactions competing with finalizations for the pool.
            Err(error) if state.stop_intake.is_cancelled() => {
                tracing::warn!(%error, "cron due-check failed during shutdown; skipping pass");
                let mut failed = state.failures();
                failed.push(format!("cron due-check failed: {error}"));
                inner.health.failed(WorkerComponent::Scheduler, &failed.join("; "));
                return CronPassOutcome { unfinished: false, advance_again: false, failing: true };
            }
            Err(error) => {
                tracing::debug!(%error, "cron due-check failed; scheduling every cron directly");
                candidates.into_iter().map(str::to_owned).collect()
            }
        }
    };
    state.contended.retain(|key, _| due.contains(key) || state.unreconciled.contains(key));
    state.unpublished.retain(|key| due.contains(key) || state.unreconciled.contains(key));
    let crons = inner.crons.iter().filter(|entry| due.contains(&entry.dedupe_key)).collect();
    let crons = in_turn(crons, &state.contended);
    let mut advance_again = false;
    let lock_wait = match through {
        Some(_) => inner.burst_cron_lock_wait(),
        None => cron_lock_share(period, due.len() + state.unreconciled.len(), inner.crons.len()),
    };
    // Locked crons can fill every pass of a burst, so another sixth of it is left to reconciliation.
    let publishing_ends = pass_ends - inner.cron_pass_timeout / 6;
    let mut failures = CronFailures::logged_as(|CronFailure { cron, dedupe_key, crons, error }| {
        tracing::warn!(%cron, %dedupe_key, crons, %error, "cron scheduling failed");
    });
    let settle = |entry: &JobCronEntry, scheduled: Result<DatabaseCronScheduleResult, Error>| {
        if !matches!(&scheduled, Ok(DatabaseCronScheduleResult::Contended)) {
            state.contended.remove(&entry.dedupe_key);
        }
        state.unpublished.remove(&entry.dedupe_key);
        match scheduled {
            Ok(DatabaseCronScheduleResult::NotDue) => {}
            // Continuous workers revisit a rolled-back cursor on the next tick. A burst needs
            // another pass at the same boundary to record the skip and advance the cursor.
            Ok(DatabaseCronScheduleResult::RecheckStale) => advance_again |= through.is_some(),
            // Another transaction holds the schedule row, dedupe key or notification lock. Ordinarily that is a
            // peer's publication and gone within a round trip, which is why the
            // scheduler simply tries again next tick — but an *outside* holder
            // (an operator's `SELECT ... FOR UPDATE`, a session left open in a
            // transaction) holds it indefinitely, and this arm was silent: no
            // log, no health change, the cursor frozen and the cron simply not
            // firing for as long as it lasted. So a run that outlasts what peers
            // do is logged once, and degrades health below.
            Ok(DatabaseCronScheduleResult::Contended) => {
                let ticks = state.contended.entry(entry.dedupe_key.clone()).or_default();
                *ticks = ticks.saturating_add(1);
                if *ticks == MAX_CRON_CONTENDED_TICKS {
                    tracing::warn!(
                        cron = %entry.template.name,
                        dedupe_key = %entry.dedupe_key,
                        "other transactions hold a lock the cron needs; occurrence deferred"
                    );
                }
            }
            Ok(DatabaseCronScheduleResult::Published { id, occurrence }) => {
                advance_again |= through.is_some();
                holder_warned.remove(&entry.dedupe_key);
                // Public contract: production alerts match this line exactly; see `tests/log_contract_test.rs`.
                tracing::info!(
                    cron = %entry.template.name,
                    job.id = %id,
                    scheduled_at = %occurrence,
                    "published cron occurrence"
                );
            }
            Ok(DatabaseCronScheduleResult::AlreadyPublished { occurrence }) => {
                advance_again |= through.is_some();
                holder_warned.remove(&entry.dedupe_key);
                tracing::debug!(
                    cron = %entry.template.name,
                    scheduled_at = %occurrence,
                    "cron occurrence was already published"
                );
            }
            Ok(DatabaseCronScheduleResult::SkippedStale { occurrence }) => {
                advance_again |= through.is_some();
                tracing::warn!(
                    cron = %entry.template.name,
                    scheduled_at = %occurrence,
                    "skipped stale cron occurrence"
                );
            }
            Ok(DatabaseCronScheduleResult::SkippedHeld { occurrence, existing }) => {
                advance_again |= through.is_some();
                if holder_warned.insert(entry.dedupe_key.clone()) {
                    tracing::warn!(
                        cron = %entry.template.name,
                        scheduled_at = %occurrence,
                        dedupe_key = %entry.dedupe_key,
                        holder.scheduled_at = %existing.scheduled_at,
                        holder.kind = %existing.kind,
                        holder.name = %existing.name,
                        "cron dedupe key is held by another live job; occurrence skipped"
                    );
                }
            }
            // Another worker published a higher revision while this one was
            // running. This is expected during a rolling deploy, but the same
            // state is permanent after an unsafe rollback. Disable the local
            // cron and degrade health without stopping ordinary job handling.
            // See `CronOptions::revision`.
            Ok(DatabaseCronScheduleResult::Inactive { revision }) => {
                state.disabled.insert(entry.dedupe_key.clone());
                state.disabled_reasons.push(format!(
                    "{}: local cron revision {} is superseded by durable revision {}",
                    entry.dedupe_key, entry.options.revision, revision
                ));
                tracing::warn!(
                    cron = %entry.template.name,
                    dedupe_key = %entry.dedupe_key,
                    local.revision = entry.options.revision,
                    authority.revision = revision,
                    "cron superseded by a higher revision; not scheduled by this worker"
                );
            }
            // Not a deploy in progress but a deploy mistake: the stored
            // definition differs at this worker's own revision. The
            // same mismatch at startup is an `Error::Config` that degrades the
            // scheduler, so it degrades it here too rather than being logged as
            // a supersession that the revisions themselves contradict.
            Ok(DatabaseCronScheduleResult::Conflicting) => {
                state.disabled.insert(entry.dedupe_key.clone());
                let reason = format!(
                    "{}: stored definition conflicts with revision {}",
                    entry.dedupe_key, entry.options.revision
                );
                tracing::error!(
                    cron = %entry.template.name,
                    dedupe_key = %entry.dedupe_key,
                    revision = entry.options.revision,
                    "cron definition conflicts with the stored schedule; not scheduled by this worker"
                );
                // The reason is read after the loop, so degradation takes
                // effect on this pass and persists: a disabled cron is never
                // re-evaluated.
                state.disabled_reasons.push(reason);
            }
            // Queued for reconciliation, exactly like a transient
            // reconciliation failure: `reconcile_all_crons` runs once, at startup,
            // so `state.unreconciled` is the only thing that can rewrite a
            // schedule row this worker lost underneath it — and a lost row is
            // what `schedule_cron` reports as "was not reconciled", every tick,
            // forever. This cannot spin: a definition the database genuinely
            // refuses comes back from reconciliation as `Error::Config` and
            // lands in `state.disabled`.
            Err(error) => {
                state.unreconciled.insert(entry.dedupe_key.clone());
                state.unpublished.insert(entry.dedupe_key.clone());
                failed_keys.insert(entry.dedupe_key.clone());
                pass_failures.push(format!("{}: {error}", entry.template.name));
                failures.add(entry, error.to_string());
            }
        }
        ControlFlow::Continue(())
    };
    let stop_intake = state.stop_intake.clone();
    let schedule = |entry| {
        let stop_intake = stop_intake.clone();
        async move {
            let connection = inner.database.acquire().await?;
            // The wait for the connection does not count; once stopping, a silent statement gets only a write's time.
            let scheduled = inner.database.schedule_cron(connection, entry, through, lock_wait, pass_ends);
            finish_under_way(stop_intake.cancelled(), inner.shutdown_write_timeout(), scheduled)
                .await
                .unwrap_or(Err(Error::WorkerTask(DB_OPERATION_DEADLINE_EXCEEDED)))
        }
    };
    let mut left = run_crons(inner, &state.stopping, Some(publishing_ends), crons, schedule, settle).await;
    drop(failures);
    let mut failing = false;
    // Retry any cron whose reconciliation failed, so a blip at startup costs a
    // pass rather than every occurrence for the lifetime of the process.
    if !state.unreconciled.is_empty() && !state.stopping.is_cancelled() {
        let pending = state.unreconciled.clone();
        left += reconcile_crons_into(inner, state, lock_wait, Some(pass_ends)).await;
        failing = !state.rejected.is_empty()
            || state.clock_error.is_some()
            || failed_keys.iter().any(|key| !state.disabled.contains(key));
        // Crons that reconciled have their turn in another pass at once. But as long as passes fail, those that could
        // not be published are only back where they were, and must honor `dequeue_timeout` and the retry interval.
        let mut reconciled = pending.iter().filter(|key| !state.unreconciled.contains(*key));
        advance_again |= reconciled.any(|key| !failing || !state.unpublished.contains(key));
    }
    let unfinished = left > 0 && !state.stopping.is_cancelled();
    // The next pass leaves those that met a lock for last, so it reaches others. Only the first lock counts: crons that
    // met one and failed in turn would always have some to offer.
    let met_first_lock = state
        .contended
        .keys()
        .fold(false, |met, key| met | state.ever_contended.insert((key.clone(), state.unreconciled.contains(key))));
    advance_again |= unfinished && met_first_lock;
    let mut failed = state.failures();
    pass_failures.sort();
    failed.extend(pass_failures);
    if unfinished {
        failed.push(CRON_PASS_DEADLINE_EXCEEDED.into());
    }
    if failed.is_empty() {
        inner.health.recovered(WorkerComponent::Scheduler);
    } else {
        inner.health.failed(WorkerComponent::Scheduler, &failed.join("; "));
    }
    CronPassOutcome { unfinished, advance_again, failing }
}

/// Runs the sweeper on its timer; leadership is advisory-lock coordinated.
async fn sweep_loop(inner: Arc<WorkerInner>, token: CancellationToken) {
    run_sweep_loop_with_drain_time(inner, token, MAX_SWEEP_DRAIN_TIME).await;
}

async fn run_sweep_loop_with_drain_time(inner: Arc<WorkerInner>, token: CancellationToken, max_drain_time: Duration) {
    let mut sweeper = inner.database.sweeper();
    let mut interval = tokio::time::interval(inner.timers.sweep);
    interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    let mut behind_ticks: u32 = 0;
    loop {
        tokio::select! {
            biased;
            _ = token.cancelled() => {
                sweeper.release().await;
                return;
            }
            _ = interval.tick() => {}
        }
        let drain_until = tokio::time::Instant::now() + inner.timers.sweep.min(max_drain_time);
        // The sweeper shares the worker's pool with dequeues and finalization,
        // so a drain is bounded by passes as well as wall clock, and each pass
        // repeats only the operations that filled their batch.
        let mut operations = SweepOperations::ALL;
        // Which budget ended the drain with work still pending, if either did.
        // Health is settled once per tick rather than per pass, so that a drain
        // that ends behind is not immediately reported as recovered by its own
        // last successful pass.
        let mut exhausted: Option<&'static str> = None;
        let mut failure = None;
        for pass in 1..=MAX_SWEEP_DRAIN_PASSES {
            // A pass issues several statements against the shared pool and can
            // outlast the shutdown budget on a loaded database. Without a
            // cancellation point *inside* the pass, an ordinary shutdown that
            // lands mid-sweep would exhaust that budget and report a timer
            // shutdown failure for an otherwise clean stop.
            let limit = inner.shutdown_step_timeout() / 5;
            let sweep = sweeper.sweep_past_refusals(operations);
            let Some(swept) = finish_under_way(token.cancelled(), limit, sweep).await else {
                sweeper.release().await;
                return;
            };
            match swept {
                Ok((report, refused)) => {
                    // A refused step fails the tick, but the rest of the pass was done and may have more to do. Ending
                    // the drain here recovered one batch of stuck jobs a tick for as long as a purge was refused.
                    failure = refused.or(failure);
                    if !report.has_more_work() {
                        break;
                    }
                    if pass == MAX_SWEEP_DRAIN_PASSES {
                        exhausted = Some("passes");
                        break;
                    }
                    if tokio::time::Instant::now() >= drain_until {
                        exhausted = Some("time");
                        break;
                    }
                    operations = report.unfinished;
                    tokio::select! {
                        biased;
                        _ = token.cancelled() => {
                            sweeper.release().await;
                            return;
                        }
                        _ = tokio::task::yield_now() => {}
                    }
                }
                Err(error) => {
                    failure = Some(error);
                    break;
                }
            }
        }
        match (failure, exhausted) {
            (Some(error), _) => {
                behind_ticks = 0;
                inner.health.failed(WorkerComponent::Sweeper, &error);
                tracing::warn!(%error, "sweep failed");
            }
            // Still behind when the drain stopped. One tick of this is how a
            // burst clears, so it degrades health only once it persists.
            (None, Some(budget)) => {
                behind_ticks = behind_ticks.saturating_add(1);
                if behind_ticks >= MAX_SWEEP_BEHIND_TICKS {
                    let error = format!(
                        "sweeper is falling behind: {behind_ticks} consecutive drains exhausted their \
                         {budget} budget with work still pending. Raise `sweep_batch_size` or shorten \
                         the `sweep` timer."
                    );
                    tracing::warn!(behind_ticks, budget, "sweeper is falling behind");
                    inner.health.failed(WorkerComponent::Sweeper, &error);
                } else {
                    tracing::debug!(budget, "sweep drain budget exhausted");
                    inner.health.recovered(WorkerComponent::Sweeper);
                }
            }
            (None, None) => {
                behind_ticks = 0;
                inner.health.recovered(WorkerComponent::Sweeper);
            }
        }
    }
}

#[cfg(feature = "_test")]
pub(crate) async fn run_sweep_loop_for_test(worker: Worker, token: CancellationToken, max_drain_time: Duration) {
    run_sweep_loop_with_drain_time(worker.inner, token, max_drain_time).await;
}

/// Renews this worker's lease every [`WorkerTimers::worker_info`]; the same row carries the statistics
/// `Queue::workers_page` and the dashboard show.
async fn worker_info_loop(inner: Arc<WorkerInner>, token: CancellationToken) {
    let mut interval = tokio::time::interval(inner.timers.worker_info);
    interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    // Outside the queue's pool, for the reason `heartbeat_deadline` gives; closed when the loop ends.
    let mut lease = LeaseConnection::default();
    loop {
        tokio::select! {
            _ = token.cancelled() => return,
            _ = interval.tick() => {}
        }
        // Also cancellable mid-write (see `abort_loop`). A heartbeat is an
        // idempotent upsert of this worker's own lease, and shutdown retires
        // that lease immediately afterwards, so abandoning one in flight loses
        // nothing — while waiting for it to land can spend the whole
        // timer-shutdown budget on a write whose result no longer matters.
        tokio::select! {
            biased;
            _ = token.cancelled() => return,
            _ = renew_worker_info(&inner, &mut lease) => {}
        }
    }
}

/// Writes this worker's lease and statistics on its queue's pool, reporting the outcome on
/// [`WorkerComponent::WorkerInfo`], with the write itself — not the wait for a connection to make it on, which stays
/// under the pool's `acquire_timeout` and [`WORKER_DB_OPERATION_TIMEOUT`] like every other operation's — abandoned
/// after `deadline`, and its wait for the lease row's lock ended there on the server too; see
/// `Database::write_worker_lease_within`.
async fn write_worker_info_within(inner: &Arc<WorkerInner>, ttl: Duration, deadline: Duration) {
    let Some((stats, intake)) = worker_info(inner) else {
        return;
    };
    let write =
        inner.database.write_worker_lease_within(inner.id, stats, inner.metadata.clone(), ttl, intake, deadline);
    report_worker_info(inner, with_db_deadline(write).await);
}

/// One periodic heartbeat: [`write_worker_info_within`] on the heartbeat loop's own `lease` connection rather than the
/// pool, held to [`heartbeat_deadline`] with opening that connection included; see `Database::renew_worker_lease`.
async fn renew_worker_info(inner: &Arc<WorkerInner>, lease: &mut LeaseConnection) {
    let Some((stats, intake)) = worker_info(inner) else {
        return;
    };
    let ttl = worker_info_ttl(inner.timers.worker_info);
    let deadline = heartbeat_deadline(inner.timers.worker_info);
    let renewal =
        inner.database.renew_worker_lease(lease, inner.id, stats, inner.metadata.clone(), ttl, intake, deadline);
    report_worker_info(inner, with_db_deadline(renewal).await);
}

/// What a lease write carries: this worker's statistics — a failure to serialize them is reported on
/// [`WorkerComponent::WorkerInfo`], and nothing is written — and the intake state of a lease the write has to create.
fn worker_info(inner: &WorkerInner) -> Option<(Value, LeaseIntake)> {
    let stats = match stats_json(inner) {
        Ok(stats) => stats,
        Err(error) => {
            inner.health.failed(WorkerComponent::WorkerInfo, &error);
            tracing::warn!(%error, "failed to serialize worker info");
            return None;
        }
    };
    // Never `Reopen`: a worker's heartbeat is not a request for work, so it
    // must leave a lease `close_intake` already closed alone. `Open`/`Closed`
    // only decide what a lease this write has to *create* starts as.
    let intake = if inner.intake_open.load(Ordering::Acquire) { LeaseIntake::Open } else { LeaseIntake::Closed };
    Some((stats, intake))
}

fn report_worker_info(inner: &WorkerInner, written: Result<(), Error>) {
    match written {
        Ok(()) => inner.health.recovered(WorkerComponent::WorkerInfo),
        Err(error) => {
            inner.health.failed(WorkerComponent::WorkerInfo, &error);
            tracing::warn!(%error, "failed to write worker info");
        }
    }
}

fn stats_json(inner: &WorkerInner) -> Result<Value, Error> {
    let mut value = serde_json::to_value(inner.counters.snapshot())?;
    if let Value::Object(fields) = &mut value {
        fields.insert(
            "uptime_ms".into(),
            Value::from(inner.started.get().map(|started| started.elapsed().as_millis() as u64).unwrap_or_default()),
        );
    }
    Ok(value)
}

#[cfg(test)]
mod loop_tests {
    use super::*;

    /// The timeout arm keeps a settled handler's error instead of the deadline,
    /// so it reaches finalization without passing through `classify_attempt_join`
    /// — both routes have to sanitize, and they share one constructor so they
    /// cannot drift apart.
    #[test]
    fn test_handler_error_loses_its_nul_on_every_route_into_finalization() {
        let raw = JobError { kind: JobErrorKind::Timeout, message: "bad\u{0}input".to_string() };
        for result in [
            handler_errored(raw.clone()),
            classify_attempt_join(Ok(Err(raw)), WorkerAttemptResult::Cancelled),
        ] {
            match result {
                WorkerAttemptResult::Errored(error) => {
                    assert_eq!(error.message, "bad\u{fffd}input");
                    assert_eq!(error.kind, JobErrorKind::Timeout, "the kind is preserved");
                }
                _ => panic!("a handler error must fail the attempt"),
            }
        }
    }

    /// `validate_json_document` walks a result it refuses again to name what is
    /// wrong with it, and of those walks only `json_exceeds_depth` is bounded. The
    /// others recurse one frame per container, so the bounded one has to run
    /// *first* — otherwise a deep enough result overflows the runtime thread's
    /// stack, which aborts the process rather than failing the attempt.
    ///
    /// A value that violates both rules is the only way to observe the order:
    /// whichever walk runs first names the error.
    #[test]
    fn test_the_bounded_depth_walk_runs_before_the_unbounded_ones() {
        let mut value = Value::String("bad\u{0}input".to_string());
        for _ in 0..(crate::job::MAX_JSON_DEPTH + 8) {
            value = Value::Array(vec![value]);
        }
        match classify_attempt_join(Ok(Ok(value)), WorkerAttemptResult::Cancelled) {
            WorkerAttemptResult::Errored(error) => assert!(
                error.message.contains("nest deeper"),
                "the bounded depth walk must run first, got: {}",
                error.message
            ),
            _ => panic!("an unencodable result must fail the attempt"),
        }
    }

    /// The deadline turns an operation that will never answer into an ordinary
    /// failed one — the shape every caller already survives — and leaves an
    /// operation that answers in time untouched. Paused time, so the sixty
    /// seconds are reached without being spent.
    #[tokio::test(start_paused = true)]
    async fn test_with_db_deadline_abandons_an_operation_that_never_answers() {
        assert!(matches!(with_db_deadline(async { Ok::<_, Error>(7) }).await, Ok(7)));

        let error = with_db_deadline(std::future::pending::<Result<(), Error>>()).await.unwrap_err();
        assert!(matches!(error, Error::WorkerTask("worker database operation exceeded its deadline")), "{error}");
    }

    /// A heartbeat whose write stalls — parked on a connection that never answers, or behind a lock on its lease row
    /// — must be given up while the lease it renews still has time for a retry to land. Under the 60s operation
    /// deadline the default 30s lease lapsed first, and the sweeper then took a live worker's attempts away from it.
    #[test]
    fn test_a_stalled_heartbeat_is_retried_before_its_lease_lapses() {
        let interval = WorkerTimers::default().worker_info;
        let deadline = heartbeat_deadline(interval);
        assert_eq!(deadline, interval);
        // The ticker is overdue when the stalled write is abandoned, so the retry starts then and has the rest of the
        // lease: two intervals in, one interval left. Opening the retry's connection is counted in that interval, and
        // can be: it is a fresh one of the heartbeat's own, with no pool to queue behind or idle connection to test —
        // see `heartbeat_deadline`.
        assert!(interval + deadline + interval <= worker_info_ttl(interval), "no time left for a retry to land");

        assert_eq!(heartbeat_deadline(Duration::from_millis(100)), HEARTBEAT_DEADLINE_FLOOR);
        assert_eq!(heartbeat_deadline(Duration::from_secs(3_600)), WORKER_DB_OPERATION_TIMEOUT);
    }

    #[tokio::test(start_paused = true)]
    async fn test_worker_health_ignores_unchanged_snapshots() {
        let reporter = WorkerHealthReporter::new();
        let mut health = reporter.subscribe();

        reporter.recovered(WorkerComponent::Notification);
        assert!(tokio::time::timeout(Duration::from_millis(50), health.changed()).await.is_err());

        reporter.ready();
        let snapshot = tokio::time::timeout(Duration::from_secs(1), health.changed()).await.unwrap();
        assert_eq!(snapshot.status, WorkerHealthStatus::Ready);
    }

    /// The sibling of the test below, for the ordering a real run produces:
    /// `Stopped` is published and the sender is dropped behind it. Both are
    /// wakeups, so an observer that keys the end of the stream on closure alone
    /// received the terminal snapshot twice and ran its shutdown handling twice.
    #[tokio::test(start_paused = true)]
    async fn test_worker_health_emits_its_terminal_snapshot_once() {
        let reporter = WorkerHealthReporter::new();
        let mut health = reporter.subscribe();
        reporter.ready();
        // Observed, so the terminal publish below is a change this receiver has
        // not seen rather than one collapsed into it — a `watch` keeps only the
        // latest value.
        let snapshot = tokio::time::timeout(Duration::from_secs(1), health.changed()).await.unwrap();
        assert_eq!(snapshot.status, WorkerHealthStatus::Ready);

        reporter.stopped();
        drop(reporter);

        let snapshot = tokio::time::timeout(Duration::from_secs(1), health.changed()).await.unwrap();
        assert_eq!(snapshot.status, WorkerHealthStatus::Stopped);
        assert!(
            tokio::time::timeout(Duration::from_millis(50), health.changed()).await.is_err(),
            "the terminal snapshot was emitted more than once"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn test_worker_health_reports_channel_close_once_without_spinning() {
        let reporter = WorkerHealthReporter::new();
        let mut health = reporter.subscribe();
        drop(reporter);

        let snapshot = tokio::time::timeout(Duration::from_secs(1), health.changed()).await.unwrap();
        assert_eq!(snapshot.status, WorkerHealthStatus::Starting);
        assert!(tokio::time::timeout(Duration::from_millis(50), health.changed()).await.is_err());
    }

    #[tokio::test]
    async fn test_wait_for_processors_rejects_clean_exit_when_continuous() {
        let mut processors = JoinSet::new();
        processors.spawn(async { Ok(()) });

        let error = wait_for_processors(&mut processors, false).await.unwrap_err();

        assert!(matches!(error, Error::WorkerTask("processor loop")));
    }

    #[tokio::test]
    async fn test_wait_for_processors_allows_clean_exits_when_burst() {
        let mut processors = JoinSet::new();
        processors.spawn(async { Ok(()) });
        processors.spawn(async { Ok(()) });

        wait_for_processors(&mut processors, true).await.unwrap();
    }

    /// A burst processor that could not record an outcome ends the run with that error, not with a drain.
    #[tokio::test]
    async fn test_wait_for_processors_reports_a_burst_processor_error() {
        let mut processors = JoinSet::new();
        processors.spawn(async { Err(Error::WorkerTask("finalize")) });

        let error = wait_for_processors(&mut processors, true).await.unwrap_err();

        assert!(matches!(error, Error::WorkerTask("finalize")));
    }

    #[tokio::test]
    async fn test_wait_for_processors_reports_panics() {
        let mut processors = JoinSet::<Result<(), Error>>::new();
        processors.spawn(async { panic!("processor panic") });

        let error = wait_for_processors(&mut processors, false).await.unwrap_err();

        assert!(matches!(error, Error::Task(error) if error.is_panic()));
    }

    #[tokio::test]
    async fn test_wait_for_background_exit_reports_loop_name() {
        let mut tasks = JoinSet::new();
        tasks.spawn(async { "test loop" });

        let error = wait_for_background_exit(&mut tasks).await;

        assert!(matches!(error, Error::WorkerTask("test loop")));
    }

    fn at(iso: &str) -> Timestamp {
        iso.parse().unwrap()
    }

    #[test]
    fn test_cron_validity_grace_scales_with_the_period() {
        let next = at("2026-01-01T00:00:00Z");
        let minutely = entry("* * * * *");
        // Every minute: a fifth of the period.
        assert_eq!(minutely.publication_deadline(next, at("2026-01-01T00:01:00Z")), at("2026-01-01T00:00:12Z"));
        let every_five_minutes = entry("*/5 * * * *");
        assert_eq!(
            every_five_minutes.publication_deadline(next, at("2026-01-01T00:05:00Z")),
            at("2026-01-01T00:01:00Z")
        );
        // Daily: a fifth of a day, not a fixed minute. An absolute cap here made
        // a daily schedule drop its occurrence over a worker gap of barely a
        // minute — one rolling restart — while leaving the minutely schedule
        // above a grace proportionate to its own period.
        let daily = entry("0 0 * * *");
        assert_eq!(daily.publication_deadline(next, at("2026-01-02T00:00:00Z")), at("2026-01-01T04:48:00Z"));
        // Still never the whole period: that is `FireOnce`, a different policy.
        assert!(daily.publication_deadline(next, at("2026-01-02T00:00:00Z")) < at("2026-01-02T00:00:00Z"));

        // An explicit grace ends with the next occurrence too.
        let hour = Some(Duration::from_secs(60 * 60));
        let generous = entry_with("* * * * *", crate::CronMisfirePolicy::Skip { grace: hour });
        assert_eq!(generous.publication_deadline(next, at("2026-01-01T00:01:00Z")), at("2026-01-01T00:01:00Z"));
    }

    fn entry(expr: &str) -> JobCronEntry {
        JobCronEntry::new(expr, crate::job::JobRequest::new("tick", Value::Null)).unwrap()
    }

    fn entry_with(expr: &str, misfire: crate::CronMisfirePolicy) -> JobCronEntry {
        let options = CronOptions { misfire, ..CronOptions::default() };
        JobCronEntry::with_options(expr, crate::job::JobRequest::new("tick", Value::Null), options).unwrap()
    }

    /// A pass reaches each due cron only once per tick, and an occurrence is publishable only within its grace, so a
    /// sixty-second timer skipped every occurrence of a minutely cron whose twelve seconds had run out by the time
    /// the pass came round. The loop polls within a quarter of the tightest grace instead, and keeps the configured
    /// timer wherever that is already fast enough.
    #[test]
    fn test_schedule_interval_polls_within_a_quarter_of_the_tightest_misfire_grace() {
        let now = at("2026-01-05T10:00:30Z");
        let minute = Duration::from_secs(60);
        assert_eq!(schedule_interval(minute, &[entry("* * * * *")], now), Duration::from_secs(3));
        assert_eq!(
            schedule_interval(minute, &[entry("0 0 * * *"), entry("*/5 * * * *")], now),
            Duration::from_secs(15)
        );
        assert_eq!(schedule_interval(minute, &[entry("0 0 * * *")], now), minute);
        assert_eq!(schedule_interval(Duration::from_secs(1), &[entry("* * * * *")], now), Duration::from_secs(1));
        assert_eq!(schedule_interval(minute, &[], now), minute);
        // The tightest grace of an irregular schedule can be some occurrences away.
        let irregular = entry("0,20,40,41 * * * *");
        assert_eq!(schedule_interval(minute, &[irregular], at("2026-01-05T10:42:00Z")), Duration::from_secs(3));

        let fire_once = entry_with("* * * * *", crate::CronMisfirePolicy::FireOnce);
        assert_eq!(schedule_interval(minute, &[fire_once], now), Duration::from_secs(15));
        let tight = entry_with("* * * * *", crate::CronMisfirePolicy::Skip { grace: Some(Duration::from_secs(1)) });
        assert_eq!(schedule_interval(minute, &[tight], now), Duration::from_millis(250));
        let tighter = entry_with("* * * * *", crate::CronMisfirePolicy::Skip { grace: Some(Duration::from_millis(1)) });
        assert_eq!(schedule_interval(minute, &[tighter], now), MIN_SCHEDULE_INTERVAL);
        // An explicit grace bounds even a cron whose occurrences are more than a year apart, which sampling never
        // reaches, and a schedule that fires only on 29 February is sampled from its next occurrence, however far off.
        let yearly = entry_with("0 0 1 1 *", crate::CronMisfirePolicy::Skip { grace: Some(Duration::from_secs(30)) });
        assert_eq!(schedule_interval(minute, &[yearly], now), Duration::from_millis(7_500));
        let leap = entry_with("0 0 29 2 *", crate::CronMisfirePolicy::Skip { grace: Some(Duration::from_secs(30)) });
        assert_eq!(schedule_interval(minute, &[leap], now), Duration::from_millis(7_500));
        assert_eq!(schedule_interval(minute, &[entry("* * 29 2 *")], now), Duration::from_secs(3));
    }

    #[test]
    fn test_previous_cron_occurrence_finds_boundary_within_lookback() {
        let minutely = entry("* * * * *");
        assert_eq!(minutely.previous_occurrence(at("2026-01-01T00:05:07Z")).unwrap(), at("2026-01-01T00:05:00Z"));
        // A boundary exactly at `now` counts: the strictly-after `next`
        // computation would otherwise skip it forever.
        assert_eq!(minutely.previous_occurrence(at("2026-01-01T00:05:00Z")).unwrap(), at("2026-01-01T00:05:00Z"));
    }

    #[test]
    fn test_previous_cron_occurrence_finds_sparse_boundary_without_scanning() {
        let daily = entry("0 0 * * *");
        assert_eq!(daily.previous_occurrence(at("2026-01-01T12:00:00Z")).unwrap(), at("2026-01-01T00:00:00Z"));
    }
}
