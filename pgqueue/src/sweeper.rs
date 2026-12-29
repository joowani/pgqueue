//! Database-backed cleanup and recovery with advisory-lock leadership.

use std::collections::HashSet;
use std::sync::{Arc, LazyLock};
use std::time::Duration;

use serde_json::Value;
use sqlx::Connection;
use sqlx::postgres::PgConnection;
use uuid::Uuid;

use crate::Error;
use crate::database::{Database, DatabaseStuckJob, PoolConnectionGuard, acquire_connection};
use crate::job::{JobStatus, duration_to_ms};

pub(crate) const SWEPT: &str = "swept";
const SWEPT_RESULT: &str = "pgqueue:swept";

/// Consecutive failed passes a leader tolerates before releasing leadership.
///
/// Leadership is revalidated only by a liveness probe on the dedicated
/// leadership connection, and that can outlive the pool the passes run on — a
/// network change that blocks new flows but not established ones, say — so a
/// leader whose passes keep failing must eventually surrender the lock or
/// sweeping stops cluster-wide for as long as it stays up. Three passes is the
/// balance: one would trade leadership away on any transient error, flapping it
/// between healthy processes, while three consecutive failures — three minutes
/// at the default sweep interval — is a sustained outage on recovery work that
/// is already delayed by grace periods, not a blip.
const MAX_LEADER_SWEEP_FAILURES: u32 = 3;

/// How long one sweep pass may stay in flight before it is abandoned and
/// leadership released.
///
/// The failure-counting release above only sees passes that *return*. A pass
/// wedged on a black-holed pooled connection — established, acknowledged by
/// nothing, waiting on the OS TCP keepalive for hours — never does, while the
/// leadership probe on the dedicated connection stays healthy, so sweeping
/// stopped cluster-wide for as long as the socket sat there. The bound is well
/// past sqlx's default 30s `acquire_timeout`, so a pass that merely queued for
/// a saturated pool is not read as a wedged one; a pass past it is abandoned.
///
/// Expiry releases leadership rather than just failing the pass, for two
/// reasons. The dropped pass may have been mid-probe on the dedicated
/// leadership connection, and a connection with an unconsumed reply is not one
/// a later pass can trust — closing it unused is the one safe disposal. And a pass this slow is the sustained
/// outage `MAX_LEADER_SWEEP_FAILURES` exists to hand leadership away for,
/// observed in one pass instead of three.
const SWEEP_PASS_TIMEOUT: Duration = Duration::from_secs(60);

/// How long [`Sweeper::release`] waits on its explicit unlock before closing
/// the connection anyway.
///
/// A release on worker shutdown may have only the one second the worker gives
/// its timer loops to stop *together* (`SHUTDOWN_STEP_TIMEOUT` in `worker.rs`, which
/// asserts the fit), so this bound and [`RELEASE_CLOSE_TIMEOUT`] must fit in it
/// with room to spare. At a full second of its own, an unlock that merely ran
/// long turned a clean shutdown into `Error::WorkerTask("timer shutdown timed
/// out")`.
pub(crate) const RELEASE_UNLOCK_TIMEOUT: Duration = Duration::from_millis(500);

/// How long closing the leadership connection may take before it is simply
/// dropped instead. Dropping closes the socket, which ends the session — and
/// with it the session-scoped lock — just the same; the graceful close only
/// spares the server a broken pipe.
pub(crate) const RELEASE_CLOSE_TIMEOUT: Duration = Duration::from_millis(250);

/// Takes sweep leadership and, in the same statement, bounds how long the server
/// keeps the session holding it once that session's client is gone.
///
/// The lock is session-scoped, so it lasts as long as the server keeps the
/// session, and the server ends an idle session only when it learns the client
/// is gone. A leader that exits, even by `SIGKILL`, closes its socket and the
/// lock goes at once. One whose host loses power, or that a partition or a
/// middlebox dropping the flow cuts off, closes nothing, and the server hears of
/// it only through TCP keepalive — which PostgreSQL leaves to the operating
/// system unless told otherwise: two idle hours, then nine probes 75 seconds
/// apart, on stock Linux. For all of those 2h11m every peer's
/// `pg_try_advisory_lock` was refused and its pass reported the ordinary
/// `leader: false`, so no stuck job on the queue was recovered and no expired
/// row purged, with nothing reporting it. No deadline on this side helps when
/// it is the leadership connection that stopped answering: closing a connection
/// that is cut off may never reach the server.
///
/// So the server probes the leadership session after 15 idle seconds, every 5
/// seconds, and drops it after 3 go unanswered; `tcp_user_timeout` puts the same
/// 30 seconds on a reply the server sent and never saw acknowledged, which
/// keepalive does not cover. That is half the default sweep interval, and the
/// probes also keep a middlebox's idle timer from expiring the flow at all. The
/// leader's kernel answers them, not its process, so a leader that is frozen
/// rather than gone — `SIGSTOP`, a paused container — keeps leadership until it
/// resumes. Behind a session-mode pooler they bound the pooler's connection,
/// and noticing a dead client is the pooler's own keepalive's job.
///
/// One statement, so a leader that vanishes just after sending it still leaves
/// the server both the lock and the bound. The `MATERIALIZED` CTE takes the lock
/// exactly once, and `CASE` is what orders evaluation in SQL: the settings reach
/// only a session that holds the lock, so a refused acquisition hands its
/// connection back to a pool the application may share exactly as it found it.
/// They are `SET` on the session rather than passed as startup options, which a
/// session-mode pooler can refuse, and are no-ops over a Unix-domain socket,
/// whose client cannot vanish without the server's host.
const ACQUIRE_LEADERSHIP_SQL: &str = r#"
    WITH acquisition AS MATERIALIZED (
        SELECT pg_try_advisory_lock($1) AS locked
    )
    SELECT locked,
           -- Read by nobody: selected so that it is evaluated.
           CASE WHEN locked THEN ARRAY[
               set_config('tcp_keepalives_idle', '15', false),
               set_config('tcp_keepalives_interval', '5', false),
               set_config('tcp_keepalives_count', '3', false),
               set_config('tcp_user_timeout', '30000', false)
           ] END AS keepalive_bound
    FROM acquisition
"#;

static SWEPT_MARKER: LazyLock<Value> = LazyLock::new(|| Value::String(SWEPT_RESULT.to_string()));

/// The result of one sweep pass.
///
/// Read-only, and `#[non_exhaustive]` so a future pass can report more without
/// a breaking release. [`SweepOperations`] deliberately is not: it is the
/// *input* to [`Sweeper::sweep_operations`], and callers build it by hand from
/// [`SweepOperations::ALL`] or [`SweepOperations::NONE`].
#[derive(Debug, Clone, Default, PartialEq, Eq)]
#[non_exhaustive]
pub struct SweeperReport {
    /// Whether this process held sweep leadership.
    pub leader: bool,
    /// Expired terminal jobs removed.
    pub purged_jobs: u64,
    /// Stuck jobs marked `aborting` in phase one.
    pub cancelling: Vec<Uuid>,
    /// Stuck jobs recovered in phase two. A job is listed here *and* in
    /// [`SweeperReport::cancelling`] when its owner is already past the
    /// cooperative abort window sized by
    /// [`QueueBuilder::sweep_grace`](crate::QueueBuilder::sweep_grace), so the
    /// same pass both marks and recovers it.
    pub swept: Vec<Uuid>,
    /// The operations that filled their batch, for a follow-up pass that skips the ones already drained. Stuck-job
    /// recovery counts only when the pass also marked or recovered something: a full batch of attempts still inside
    /// their owner's cooperative window is not work a repeat can do.
    pub unfinished: SweepOperations,
}

impl SweeperReport {
    /// Whether at least one bounded operation filled its batch and may have
    /// more work. Derived from [`SweeperReport::unfinished`] so the two can
    /// never disagree.
    pub fn has_more_work(&self) -> bool {
        self.unfinished.any()
    }
}

/// Which of a sweep pass's bounded operations run. [`Sweeper::sweep`] runs
/// [`SweepOperations::ALL`]; a drain pass repeats only the ones that filled
/// their batch.
///
/// The `Default` value is [`SweepOperations::NONE`], not `ALL` — it exists so
/// [`SweeperReport`] can derive `Default`. Handing it to
/// [`Sweeper::sweep_operations`] is a no-op that does not acquire leadership.
/// A [`Sweeper`] that already holds leadership keeps it and reports
/// `leader: true` with no more work.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SweepOperations {
    /// Purge expired terminal job rows.
    pub expired_jobs: bool,
    /// Purge expired cron occurrence claims.
    pub cron_occurrences: bool,
    /// Purge expired worker leases. Also what decides whether a stuck job's
    /// owner counts as gone: a pass that skips this one leaves every recovery
    /// to the two-pass cooperative path, one sweep interval slower.
    pub workers: bool,
    /// Recover stuck running and aborting jobs.
    pub stuck_jobs: bool,
}

impl SweepOperations {
    /// Every operation.
    pub const ALL: Self = Self { expired_jobs: true, cron_occurrences: true, workers: true, stuck_jobs: true };

    /// No operation. Reported by a pass that drained everything.
    pub const NONE: Self = Self { expired_jobs: false, cron_occurrences: false, workers: false, stuck_jobs: false };

    /// Whether any operation is selected.
    pub fn any(self) -> bool {
        self.expired_jobs || self.cron_occurrences || self.workers || self.stuck_jobs
    }
}

impl Default for SweepOperations {
    fn default() -> Self {
        Self::NONE
    }
}

/// The `result` marker written by sweeper-initiated aborts. Bound on every
/// finish and retry, so it is allocated once and bound by reference.
pub(crate) fn swept_marker() -> &'static Value {
    &SWEPT_MARKER
}

/// Cluster-coordinated sweeper that purges expired rows and recovers stuck jobs.
///
/// Holds its advisory leadership lock on a dedicated connection until it either
/// releases or fails three passes in a row — the passes
/// run on the shared pool, which can die while the leadership connection stays
/// healthy, and a leader that cannot sweep must not lock its peers out. A pass
/// that stays in flight past a one-minute deadline is abandoned and releases
/// leadership the same way, so a pooled connection that will never answer
/// cannot stall sweeping cluster-wide. Call
/// [`Sweeper::release`] on graceful shutdown; dropping without releasing closes
/// the connection in the background, which also frees the session-scoped
/// advisory lock.
///
/// Leadership is held between passes as well as during them, so a sweeper kept
/// for occasional manual passes turns every peer's pass into a no-op until it is
/// released or dropped. A leader that cannot release at all — its host lost,
/// its network cut, the leadership connection itself no longer answering —
/// holds the lock until the server gives up on the session, which it is told to
/// do within about 30 seconds. A leader process
/// that is frozen rather than gone keeps it until it resumes.
///
/// [`Sweeper::sweep`] is cancellation-safe: dropping the future — which is what
/// a `select!` on a shutdown token does — leaves this process either holding
/// leadership on a connection it can still name, or holding nothing at all.
///
/// A recovered attempt that has attempts left is requeued; one with none left
/// finishes **`aborted`**, with `error = "swept"` — not `failed`. Nothing here
/// ever saw a handler report an error, which is what `failed` means everywhere
/// else, so a job lost to a crashed worker on its last attempt shows up in
/// [`QueueCounts::aborted`](crate::QueueCounts::aborted), reaches a waiting
/// [`Queue::enqueue_and_wait`](crate::Queue::enqueue_and_wait) as
/// [`JobErrorKind::Aborted`](crate::JobErrorKind::Aborted), and is invisible to
/// anything watching only `failed`.
pub struct Sweeper {
    database: Arc<Database>,
    conn: Option<PgConnection>,
    failed_passes: u32,
    /// [`SWEEP_PASS_TIMEOUT`] unless a test overrode it. Not a public knob:
    /// the shipped value is a trade-off between reading a saturated pool as a
    /// wedge and how long a black-holed connection may stall cluster-wide
    /// sweeping, and neither is the caller's to tune.
    pass_deadline: Duration,
}

impl Sweeper {
    pub(crate) fn new(database: Arc<Database>) -> Self {
        Self { database, conn: None, failed_passes: 0, pass_deadline: SWEEP_PASS_TIMEOUT }
    }

    /// Overrides the pass deadline. For this crate's own tests, which is why it
    /// is behind the same feature `__test_support` is.
    #[cfg(feature = "_test")]
    pub(crate) fn with_pass_deadline(mut self, deadline: Duration) -> Self {
        self.pass_deadline = deadline;
        self
    }

    /// The leadership session's server-side TCP settings as the server reports them, in the order
    /// `tcp_keepalives_idle`, `tcp_keepalives_interval`, `tcp_keepalives_count`, `tcp_user_timeout`; `None` while this
    /// sweeper holds no leadership. For this crate's own tests, which cannot otherwise reach the detached connection.
    #[cfg(feature = "_test")]
    pub(crate) async fn leadership_tcp_settings(&mut self) -> Result<Option<[String; 4]>, Error> {
        let Some(conn) = self.conn.as_mut() else {
            return Ok(None);
        };
        let (idle, interval, count, user_timeout) = sqlx::query_as::<_, (String, String, String, String)>(
            "SELECT current_setting('tcp_keepalives_idle'), current_setting('tcp_keepalives_interval'),
                    current_setting('tcp_keepalives_count'), current_setting('tcp_user_timeout')",
        )
        .fetch_one(conn)
        .await?;
        Ok(Some([idle, interval, count, user_timeout]))
    }

    /// Runs one sweep pass. Acquires leadership if not already held; when
    /// another process is the leader, returns
    /// `SweeperReport { leader: false, .. }`.
    pub async fn sweep(&mut self) -> Result<SweeperReport, Error> {
        self.sweep_operations(SweepOperations::ALL).await
    }

    /// Runs one sweep pass over `operations` only. Draining a backlog repeats
    /// just the operations that filled their batch
    /// ([`SweeperReport::unfinished`]) instead of re-issuing every statement.
    pub async fn sweep_operations(&mut self, operations: SweepOperations) -> Result<SweeperReport, Error> {
        let (report, refused) = self.sweep_past_refusals(operations).await?;
        refused.map_or(Ok(report), Err)
    }

    /// [`Sweeper::sweep_operations`] for a drain, which has to know what is left to do after a pass one of whose steps
    /// the server refused: the first refusal comes beside the report rather than in place of it.
    pub(crate) async fn sweep_past_refusals(
        &mut self,
        operations: SweepOperations,
    ) -> Result<(SweeperReport, Option<Error>), Error> {
        // The deadline wraps the pass itself, so a wedge is observed here even
        // though the failure counter below only sees passes that return; see
        // `SWEEP_PASS_TIMEOUT` for why expiry releases leadership immediately
        // instead of counting toward `MAX_LEADER_SWEEP_FAILURES`.
        let pass_ends = tokio::time::Instant::now() + self.pass_deadline;
        let result = match tokio::time::timeout_at(pass_ends, self.sweep_pass(operations, pass_ends)).await {
            Ok(result) => result,
            Err(_) => {
                tracing::warn!(
                    queue = %self.database.name(),
                    deadline = ?self.pass_deadline,
                    "sweep pass exceeded its deadline; releasing leadership"
                );
                self.abandon().await;
                Err(Error::WorkerTask("sweep pass exceeded its deadline"))
            }
        };
        match &result {
            Ok((_, None)) => self.failed_passes = 0,
            // Only failures *while holding the lock* count: an error without
            // leadership left nothing held, and the next pass re-contends
            // anyway. Releasing goes through `release`, which closes the
            // detached connection — never pools it — because it carries the
            // session-scoped lock; the process re-contends on a later pass once
            // it can acquire from its pool again, and until then a healthy peer
            // is free to take over.
            // A closed pool never reopens, so its failures are not counted toward the bound but end leadership at
            // once: the dedicated connection is detached from the pool and still answers its probe, so it held the
            // lock, with no sweeping anywhere, for the passes the bound took.
            Ok((_, Some(_))) | Err(_) if self.is_leader() => {
                self.failed_passes += 1;
                if self.failed_passes >= MAX_LEADER_SWEEP_FAILURES || self.database.pool().is_closed() {
                    tracing::warn!(
                        queue = %self.database.name(), failures = self.failed_passes,
                        "released sweep leadership after consecutive failed passes"
                    );
                    self.release().await;
                }
            }
            _ => {}
        }
        result
    }

    async fn sweep_pass(
        &mut self,
        operations: SweepOperations,
        pass_ends: tokio::time::Instant,
    ) -> Result<(SweeperReport, Option<Error>), Error> {
        if !operations.any() {
            return Ok((SweeperReport { leader: self.is_leader(), ..SweeperReport::default() }, None));
        }
        if !self.ensure_leadership().await? {
            return Ok((SweeperReport::default(), None));
        }

        let batch_size = self.database.sweep_batch_size();
        let grace_ms = duration_to_ms(self.database.sweep_grace());
        let mut report = SweeperReport { leader: true, ..SweeperReport::default() };
        let mut refused = None;

        if operations.workers {
            let purged = unless_refused(self.purge_worker_leases(batch_size, grace_ms).await, &mut refused)?;
            report.unfinished.workers = purged == batch_size as u64;
        }
        if operations.stuck_jobs {
            let stuck = self.recover_stuck_jobs(batch_size, grace_ms, pass_ends, &mut report, &mut refused).await;
            let stuck = unless_refused(stuck, &mut refused)?;
            // The scan excludes rows still inside grace. A concurrent lock or renewed lease
            // can still prevent both writes, so only repeat a full batch that made progress.
            let progressed = !(report.cancelling.is_empty() && report.swept.is_empty());
            report.unfinished.stuck_jobs = stuck == batch_size as u64 && progressed;
        }
        if operations.cron_occurrences {
            let purged = unless_refused(self.purge_cron_occurrences(batch_size).await, &mut refused)?;
            report.unfinished.cron_occurrences = purged == batch_size as u64;
        }
        // Last, because an application's unindexed foreign key to pgqueue.jobs can use up the pass every time.
        if operations.expired_jobs {
            report.purged_jobs = unless_refused(self.purge_expired_jobs(batch_size).await, &mut refused)?;
            report.unfinished.expired_jobs = report.purged_jobs == batch_size as u64;
        }

        Ok((report, refused))
    }

    /// Deletes one batch of expired terminal job rows.
    async fn purge_expired_jobs(&self, batch_size: i64) -> Result<u64, Error> {
        let database = &self.database;
        let query = sqlx::query(
            r#"
            WITH expired AS (
                SELECT id FROM pgqueue.jobs
                WHERE queue = $1
                  AND status IN ('complete', 'failed', 'aborted')
                  AND expires_at <= now()
                ORDER BY expires_at, id
                LIMIT $2
                FOR UPDATE SKIP LOCKED
            )
            DELETE FROM pgqueue.jobs AS jobs
            USING expired
            WHERE jobs.id = expired.id
            "#,
        )
        .bind(database.name())
        .bind(batch_size);
        Ok(database.worker_query(async move |conn| query.execute(conn).await).await?.rows_affected())
    }

    /// Deletes one batch of expired cron occurrence claims.
    async fn purge_cron_occurrences(&self, batch_size: i64) -> Result<u64, Error> {
        let database = &self.database;
        let query = sqlx::query(
            r#"
            WITH expired AS (
                SELECT queue, dedupe_key, scheduled_at
                FROM pgqueue.cron_occurrences
                WHERE queue = $1 AND expires_at <= now()
                ORDER BY expires_at, dedupe_key, scheduled_at
                LIMIT $2
                FOR UPDATE SKIP LOCKED
            )
            DELETE FROM pgqueue.cron_occurrences AS occurrences
            USING expired
            WHERE occurrences.queue = expired.queue
              AND occurrences.dedupe_key = expired.dedupe_key
              AND occurrences.scheduled_at = expired.scheduled_at
            "#,
        )
        .bind(database.name())
        .bind(batch_size);
        Ok(database.worker_query(async move |conn| query.execute(conn).await).await?.rows_affected())
    }

    /// Deletes one batch of worker leases that have been expired for at least
    /// *twice* the liveness grace.
    ///
    /// This statement *decides* [`Sweeper::recover_stuck_jobs`]'s `owner_gone`
    /// rather than merely permitting it: that scan runs after this one in the
    /// same pass and reads the answer as the row's absence. Two things follow.
    ///
    /// The threshold is the cooperative abort window. `pgqueue.job_is_stuck`
    /// waits one grace past `expires_at` before the attempt is recoverable at
    /// all, and this waits a second before its owner counts as gone rather than
    /// stalled; purging at one grace answered that second question in the pass
    /// that asked it, which is how a live worker's lapsed lease lost its abort
    /// window once already.
    ///
    /// And `FOR UPDATE SKIP LOCKED` is load-bearing here, not just polite: a
    /// lease another transaction holds a row lock on survives the pass, and so
    /// keeps its owner's window. See the `owner_gone` comment in
    /// [`Sweeper::recover_stuck_jobs`] for why that is the case the lease clock
    /// cannot tell from death.
    ///
    /// Retaining an expired row changes no liveness answer elsewhere: every
    /// reader that asks whether a worker is *live* — the intake gate on the
    /// dequeue, the `has_live_workers` signal, `Queue::workers_page` and the dashboard's
    /// worker pages — carries `expires_at > now()`.
    async fn purge_worker_leases(&self, batch_size: i64, grace_ms: i64) -> Result<u64, Error> {
        let database = &self.database;
        let query = sqlx::query(
            r#"
            WITH expired AS (
                SELECT id FROM pgqueue.workers
                WHERE queue = $1
                  -- The grace is moved onto `now()` rather than onto the
                  -- column so `workers_queue_idx (queue, expires_at, id)` can
                  -- serve the range, not just the ordering.
                  AND expires_at <= now() - (2 * $3::bigint * interval '1 millisecond')
                ORDER BY expires_at, id
                LIMIT $2
                FOR UPDATE SKIP LOCKED
            )
            DELETE FROM pgqueue.workers AS workers
            USING expired
            WHERE workers.id = expired.id
            "#,
        )
        .bind(database.name())
        .bind(batch_size)
        .bind(grace_ms);
        Ok(database.worker_query(async move |conn| query.execute(conn).await).await?.rows_affected())
    }

    /// Asks stuck running jobs to abort (phase one) and recovers rows whose
    /// worker never finished the abort (phase two). Returns how many stuck rows
    /// this batch examined.
    ///
    /// The two phases run against the same snapshot, so a row *this* pass marks
    /// is normally left for the next one — the point of the `aborting` window is
    /// to give the attempt's owner a chance to end it itself. A row whose owner
    /// is past that window already goes through both phases here and is
    /// available again one sweep interval sooner.
    ///
    /// Every statement here takes its rows `FOR UPDATE ... SKIP LOCKED`, as the
    /// purges do, and leaves a row another transaction holds locked to a later
    /// pass. Writes that waited on such a row — an operator's
    /// `SELECT ... FOR UPDATE` left open in psql is enough — parked each pass
    /// until `SWEEP_PASS_TIMEOUT`: nothing on the queue was recovered for as long
    /// as the lock was held, and every abandoned pass left its statement queued
    /// on the server, keeping a pooled connection, because sqlx pings a
    /// connection before pooling it again and the ping waits out the abandoned
    /// reply.
    ///
    /// The scan skips such a row as well as the writes. As a plain `SELECT` it
    /// still counted the row toward its `LIMIT`, and a row no write could take
    /// kept the `touched_at` the scan sorts by, so the same locked rows headed
    /// every pass: a batch's worth of them held up the recovery of every other
    /// stuck row on the queue, each keeping its dedupe key, for as long as the
    /// lock was held. Silently, too: those passes marked nothing, so they
    /// reported no more work, and the worker reported its sweeper healthy. A row
    /// locked between the scan and a write is still skipped by the write and
    /// left to a later pass. A skipped row is not progress, so it does not keep
    /// a drain repeating the pass either.
    async fn recover_stuck_jobs(
        &self,
        batch_size: i64,
        grace_ms: i64,
        pass_ends: tokio::time::Instant,
        report: &mut SweeperReport,
        refused: &mut Option<Error>,
    ) -> Result<u64, Error> {
        let database = &self.database;
        let query = sqlx::query_as::<_, DatabaseStuckJob>(
            r#"
            SELECT
                j.id,
                j.name,
                j.status,
                j.attempts,
                j.refunds,
                j.max_attempts,
                j.retry_delay_ms,
                j.backoff,
                -- Read the marker without transferring prior errors or decoding arbitrary result documents.
                (j.error IS NOT DISTINCT FROM $4 AND j.result IS NOT DISTINCT FROM $5) AS swept,
                j.worker_id,
                -- Which phase this row belongs to: whether the attempt's owner
                -- is past the cooperative abort window phase one opens.
                --
                -- Not `lease.expires_at > now()`. That answers "is there a
                -- *currently live* lease", and the absence of one is precisely
                -- the state a worker whose heartbeat lost a race is in while its
                -- handler runs on — a workers-row lock wait, a pool stall, a GC
                -- pause or a failover outlasting the lease TTL, which is the
                -- case `pgqueue.job_is_stuck`'s second trigger and
                -- `QueueBuilder::sweep_grace` both exist for. Skipping the
                -- window on that evidence handed the row to a second worker
                -- within milliseconds of marking it, while the first worker's
                -- handler was still running: the guards on every write refuse
                -- the loser's *row updates*, not its side effects.
                --
                -- Nor is it the lease's *age*. Reading "expired a further
                -- `sweep_grace` ago" off this join is still reading the lease
                -- clock, and that clock stops for a stall confined to
                -- `pgqueue.workers`: `renew_worker_lease` is an
                -- `INSERT ... ON CONFLICT DO UPDATE` on that table, while
                -- `Database::aborting_of` is a plain `SELECT` on
                -- `pgqueue.jobs`. An operator holding
                -- `SELECT ... FROM pgqueue.workers ... FOR UPDATE` open — or an
                -- uncommitted `UPDATE` of that row — blocks every heartbeat and
                -- nothing else, so the worker stays alive, keeps polling its
                -- abort flag, and its lease reads arbitrarily old. (Nothing
                -- else, because each blocked heartbeat's lock wait ends on the
                -- server at its deadline: abandoned on the client alone, every
                -- one kept a pooled connection, and the abort poll starved.)
                --
                -- So the evidence is the lease row's *absence*, which
                -- `Sweeper::purge_worker_leases` writes earlier in this same
                -- pass: it deletes only leases expired for two graces, and skips
                -- any row another transaction holds a lock on, so a heartbeat
                -- blocked by that lock keeps its owner's whole window. What
                -- still reaches the same-pass path are the stalls that take the
                -- owner's pool or process with them, and those block
                -- `Database::aborting_of` exactly as they block
                -- `renew_worker_lease` — that owner could not have read the mark
                -- during the interval anyway, and at-least-once delivery is what
                -- makes the remaining overlap legal.
                --
                -- The flag chooses *which phase*, not time for the owner: a row
                -- it is true for is marked in phase one and recovered in phase
                -- two of the same pass, milliseconds apart. A *not*-`owner_gone`
                -- row instead waits out the cooperative window — one
                -- `sweep_grace` from the abort mark phase one stamps into
                -- `touched_at`, enforced by the recovery batches themselves, so
                -- a drain that repeats this pass within milliseconds shortens
                -- nothing. An owner that never wrote a lease at all — one that
                -- died before its first heartbeat — has no row either, and
                -- takes the same-pass path.
                lease.id IS NULL AS owner_gone
            -- The lease is joined rather than looked up inside
            -- `pgqueue.job_is_stuck`, which is what lets that function inline:
            -- this scan is the one place the predicate is applied to every
            -- active row of the queue, unbounded by `batch_size`, and the
            -- `ORDER BY` below gives the executor no early exit.
            -- `pgqueue.workers.id` is the primary key, so the join adds no rows.
            FROM pgqueue.jobs AS j
            LEFT JOIN pgqueue.workers AS lease
                ON lease.id = j.worker_id AND lease.queue = j.queue
            WHERE j.queue = $1
              AND j.status IN ('running', 'aborting')
              -- Only an aborting row can be waiting for phase two. Ignore stale markers on a running row
              -- so a healthy attempt cannot fill the batch without passing the phase-one stuckness check.
              -- An aborting row carrying the sweeper's marker pair was
              -- adjudicated stuck by the pass that marked it, and stays in the
              -- scan on the marker alone: the mark stamped `touched_at`, which
              -- is the clock `pgqueue.job_is_stuck`'s second trigger reads,
              -- so re-deriving stuckness would hide an untimed marked row for
              -- a further grace even after its owner's lease row was purged.
              -- Whether such a row may actually be *taken* is the recovery
              -- batches' decision, on the owner's lease row and the mark's age.
              AND (pgqueue.job_is_stuck(j, $2, lease.expires_at)
                   OR (j.status = 'aborting' AND j.error IS NOT DISTINCT FROM $4 AND j.result IS NOT DISTINCT FROM $5))
              -- Leave room for jobs the recovery writes can act on. An abort whose owner
              -- still has its grace period is ineligible for both writes.
              AND (j.status = 'running' OR lease.id IS NULL
                   OR COALESCE(j.touched_at, j.started_at) + ($2::bigint * interval '1 millisecond') <= now())
              AND (
                  j.status = 'running'
                  OR lease.expires_at IS NULL
                  OR lease.expires_at <= now()
                  OR (
                      j.dedupe_key IS NULL
                      AND NOT (
                          j.error IS NOT DISTINCT FROM $4
                          AND j.result IS NOT DISTINCT FROM $5
                          AND j.attempts < j.max_attempts
                      )
                  )
              )
            ORDER BY j.touched_at, j.id
            LIMIT $3
            -- Not to hold anything: these locks end with this statement, and the
            -- writes below lock their rows again. The clause is there to keep a
            -- row another transaction holds out of the batch, which the writes
            -- would only skip; see `recover_stuck_jobs`. `FOR UPDATE` because
            -- that is the strength the writes take, and the one mode every row
            -- lock conflicts with: under a weaker one the scan would still count
            -- a row held `FOR KEY SHARE`, which the writes skip. `j` is the
            -- preserved side of the join, so it may be locked, and rows are
            -- locked before the `LIMIT` counts them, so a skipped row leaves its
            -- place in the batch to the next stuck one.
            FOR UPDATE OF j SKIP LOCKED
            "#,
        )
        .bind(database.name())
        .bind(grace_ms)
        .bind(batch_size)
        .bind(SWEPT)
        .bind(swept_marker());
        let stuck = database.worker_query(async move |conn| query.fetch_all(conn).await).await?;
        let examined = stuck.len() as u64;

        let (running, aborting): (Vec<DatabaseStuckJob>, Vec<DatabaseStuckJob>) =
            stuck.into_iter().partition(|job| job.status == JobStatus::Running);

        // Phase one marks every stuck running job in a single statement; the
        // per-row attempts/worker/stuckness guards ride along through unnest.
        // Its opening `markable` CTE is what identifies it in
        // `pg_stat_activity`, whose `query` keeps only the first kilobyte.
        let mut marked = HashSet::new();
        if !running.is_empty() {
            let ids = running.iter().map(|job| job.id).collect::<Vec<_>>();
            let attempts = running.iter().map(|job| job.attempts).collect::<Vec<_>>();
            let worker_ids = running.iter().map(|job| job.worker_id).collect::<Vec<_>>();
            let query = sqlx::query_scalar::<_, Uuid>(
                r#"
                WITH markable AS (
                    SELECT j.id
                    FROM unnest($1::uuid[], $3::int[], $4::uuid[])
                        AS stuck(id, attempts, worker_id)
                    JOIN pgqueue.jobs AS j ON j.id = stuck.id
                    WHERE j.queue = $2
                      AND j.status = 'running'
                      AND j.attempts = stuck.attempts
                      AND j.worker_id IS NOT DISTINCT FROM stuck.worker_id
                      -- A subquery rather than a join, like the sibling batch
                      -- statements: one index lookup per row of a batch already
                      -- keyed by id, no outer join for `FOR UPDATE OF j` to
                      -- interact with, and the predicate still inlines.
                      AND pgqueue.job_is_stuck(j, $7, (
                          SELECT lease.expires_at FROM pgqueue.workers AS lease
                          WHERE lease.id = j.worker_id AND lease.queue = j.queue))
                    -- Skipped rather than waited for; see `recover_stuck_jobs`.
                    FOR UPDATE OF j SKIP LOCKED
                )
                UPDATE pgqueue.jobs AS j
                -- `touched_at` records *when the abort was requested*: the
                -- phase-two batches measure the cooperative window from it, so
                -- the owner gets `sweep_grace` from this mark however quickly
                -- the next pass follows — a drain repeats a full batch's pass
                -- after milliseconds, not after a sweep interval.
                SET status = 'aborting', error = $5, result = $6, touched_at = clock_timestamp()
                -- By id alone: `markable` holds every row it returns,
                -- re-checked on the row's latest version, so none can change
                -- before this writes it.
                FROM markable
                WHERE j.id = markable.id
                RETURNING j.id
                "#,
            )
            .bind(&ids)
            .bind(database.name())
            .bind(&attempts)
            .bind(&worker_ids as &[Option<Uuid>])
            .bind(SWEPT)
            .bind(swept_marker())
            .bind(grace_ms);
            let marking = database.worker_query(async move |conn| query.fetch_all(conn).await).await;
            marked = HashSet::from_iter(unless_refused(marking.map_err(Error::Db), refused)?);

            for job in &running {
                if marked.contains(&job.id) {
                    tracing::warn!(
                        job.id = %job.id, job.name = %job.name, queue = %database.name(),
                        "stuck job asked to abort"
                    );
                    report.cancelling.push(job.id);
                }
            }
        }

        // Phase two recovers the whole batch in two statements rather than one
        // (sometimes two) per row: a worker that died holding hundreds of jobs
        // must not spend the sweep's drain budget on round trips.
        //
        // Rows phase one has just marked join it once their owner is past the
        // cooperative window (see `owner_gone` above). Waiting a whole sweep
        // interval on top of that window cost a SIGKILLed worker's job the lease
        // TTL plus the sweep grace plus up to *two* sweep intervals — 155s at
        // the defaults — of holding its dedupe key, silently deduplicating every
        // re-enqueue and cron occurrence under it for the whole time. Handing a
        // row over is *not* this partition's decision, though: the batch
        // statements measure the cooperative window themselves, from the abort
        // mark phase one stamps into `touched_at`, and refuse a row whose owner
        // still has lease and grace — a drain repeats a full batch's pass after
        // milliseconds, not after the sweep interval this pass's snapshot once
        // implied.
        let abandoned = aborting
            .iter()
            .chain(running.iter().filter(|job| job.owner_gone && marked.contains(&job.id)))
            .collect::<Vec<_>>();
        let names =
            abandoned.iter().map(|job| (job.id, job.name.as_str())).collect::<std::collections::HashMap<_, _>>();
        let (retryable, terminal): (Vec<&DatabaseStuckJob>, Vec<&DatabaseStuckJob>) =
            abandoned.into_iter().partition(|job| {
                // A row this pass marked carries the sweeper's marker now,
                // whatever the snapshot it was read from still says; one found
                // already `aborting` had to be marked by an earlier pass to be
                // requeued rather than aborted.
                (job.status == JobStatus::Running || job.swept) && job.is_retryable()
            });

        // Each batch is logged as soon as it is through: nothing logs its jobs later if the pass then fails.
        let mut record = |swept: Vec<Uuid>, retried: bool| {
            for id in swept {
                // Public contract: production alerts match this line exactly; see `tests/log_contract_test.rs`.
                // `job.name` and the boolean `retried` are part of it.
                tracing::warn!(
                    job.id = %id, job.name = names.get(&id).copied().unwrap_or_default(),
                    queue = %database.name(), retried, "swept stuck job"
                );
                report.swept.push(id);
            }
        };
        let retried = database.retry_swept_abandoned_batch(&retryable, pass_ends).await;
        record(unless_refused(retried, refused)?, true);
        let aborted = database.abort_stuck_abandoned_batch(&terminal, pass_ends).await;
        record(unless_refused(aborted, refused)?, false);

        Ok(examined)
    }

    /// Whether this sweeper currently holds the leadership lock.
    pub fn is_leader(&self) -> bool {
        self.conn.is_some()
    }

    /// Releases leadership and closes the dedicated connection.
    ///
    /// The lock is dropped with an explicit unlock before the close, so a peer contending right after this returns can
    /// take it. Closing alone only sends `Terminate`: the server frees the session's locks when its backend exits,
    /// which can land after a peer's `pg_try_advisory_lock` has already been refused. The unlock is given half a
    /// second; past that, or if it fails, the close still ends the session and frees the lock. The close is bounded
    /// too, past which the connection is dropped, which ends the session just the same.
    pub async fn release(&mut self) {
        self.failed_passes = 0;
        if let Some(mut conn) = self.conn.take() {
            let unlock = sqlx::query("SELECT pg_advisory_unlock($1)").bind(self.database.sweep_lock_key());
            let _ = tokio::time::timeout(RELEASE_UNLOCK_TIMEOUT, unlock.execute(&mut conn)).await;
            let _ = tokio::time::timeout(RELEASE_CLOSE_TIMEOUT, conn.close()).await;
        }
    }

    /// Gives up leadership by closing the dedicated connection without first
    /// using it, for when that connection cannot be trusted with a statement.
    ///
    /// On a connection that has stopped answering, the close may never reach
    /// the server. The lock then goes once the server's keepalive gives up on
    /// the session, which [`ACQUIRE_LEADERSHIP_SQL`] bounds at about 30 seconds.
    async fn abandon(&mut self) {
        self.failed_passes = 0;
        if let Some(conn) = self.conn.take() {
            let _ = tokio::time::timeout(RELEASE_CLOSE_TIMEOUT, conn.close()).await;
        }
    }

    async fn ensure_leadership(&mut self) -> Result<bool, Error> {
        if let Some(conn) = self.conn.as_mut() {
            match sqlx::query_scalar::<_, i32>("SELECT 1::integer").fetch_one(&mut *conn).await {
                // The probe is a liveness check, so any answer at all proves
                // the leadership connection — and the advisory lock it holds —
                // is still there. Matching on the value would add an arm no
                // test can reach.
                Ok(_) => return Ok(true),
                Err(error) => tracing::warn!(
                    queue = %self.database.name(), %error,
                    "lost sweep leadership connection"
                ),
            }
            self.abandon().await;
        }

        // The acquisition runs behind a guard because `pg_try_advisory_lock` is
        // session-scoped, unlike every other advisory lock here: the lock
        // outlives the statement that took it, so between the server granting it
        // and `detach()` below there is a window where this future may be
        // dropped — `sweep_loop` drops a pass that outlasts its worker's stop. A plain
        // `PoolConnection` would then be *released to the pool still holding
        // leadership*: sqlx runs no reset on release, `self.conn` is `None`, and
        // so neither `release` nor `Drop` can ever free it. Sweeping would stop
        // cluster-wide, silently, until that connection happened to be reaped.
        let mut acquisition = LeadershipAcquisition::new(acquire_connection(self.database.pool(), None).await?);
        let locked = sqlx::query_scalar::<_, bool>(ACQUIRE_LEADERSHIP_SQL)
            .bind(self.database.sweep_lock_key())
            .fetch_one(acquisition.connection())
            .await?;
        if locked {
            self.conn = Some(acquisition.into_leader());
            tracing::debug!(queue = %self.database.name(), "acquired sweep leadership");
            Ok(true)
        } else {
            acquisition.into_pool();
            Ok(false)
        }
    }
}

/// What a step of a pass did, which is nothing if the server refused it. The first refusal is kept in `refused`, to be
/// reported once the rest of the pass is done. An application's foreign key to `pgqueue.jobs` can refuse a purge on
/// every pass, or a trigger of its own a recovery, and returning there left the other steps undone. An error that is
/// not the server's answer still ends the pass: each step would wait it out again.
fn unless_refused<T: Default>(done: Result<T, Error>, refused: &mut Option<Error>) -> Result<T, Error> {
    match done {
        Err(error @ Error::Db(sqlx::Error::Database(_))) => {
            refused.get_or_insert(error);
            Ok(T::default())
        }
        done => done,
    }
}

/// Owns the pooled connection a leadership acquisition runs on, so that no path
/// out of the acquisition can return that connection to the pool while the
/// server might be holding the session-scoped lock on it.
///
/// Both deliberate outcomes consume the guard: leadership takes the connection
/// (`into_leader`), and a refusal — where `pg_try_advisory_lock` answered
/// `false`, so no lock exists — hands it back (`into_pool`). Everything else is
/// a drop: cancellation, or a query error that leaves it unknowable whether the
/// server took the lock. Those close the connection, which is the only way to
/// free a session lock this process can no longer name.
struct LeadershipAcquisition(Option<sqlx::pool::PoolConnection<sqlx::Postgres>>);

impl LeadershipAcquisition {
    fn new(conn: sqlx::pool::PoolConnection<sqlx::Postgres>) -> Self {
        Self(Some(conn))
    }

    /// The connection the acquisition statement runs on.
    fn connection(&mut self) -> &mut PgConnection {
        match self.0.as_deref_mut() {
            Some(conn) => conn,
            // Unreachable: the connection is taken only by the two consuming
            // methods below and by `Drop`, none of which can run while this
            // borrow is alive.
            None => unreachable!("the acquisition guard owns its connection"),
        }
    }

    /// Takes the connection out to hold leadership on for the sweeper's life.
    fn into_leader(mut self) -> PgConnection {
        match self.0.take() {
            Some(conn) => conn.detach(),
            // Unreachable for the same reason as `connection`.
            None => unreachable!("the acquisition guard owns its connection"),
        }
    }

    /// Returns the connection to the pool, having taken no lock.
    fn into_pool(mut self) {
        if let Some(conn) = self.0.take() {
            PoolConnectionGuard::new(conn).disarm();
        }
    }
}

impl Drop for LeadershipAcquisition {
    fn drop(&mut self) {
        if let Some(conn) = self.0.take() {
            close_in_background(conn.detach());
        }
    }
}

/// Closes `conn` without awaiting it. With a runtime to hand that is a bounded
/// graceful close; without one, dropping the connection closes its socket,
/// which ends the session — and so releases its advisory lock — either way.
fn close_in_background(conn: PgConnection) {
    if let Ok(handle) = tokio::runtime::Handle::try_current() {
        handle.spawn(async move {
            let _ = tokio::time::timeout(RELEASE_CLOSE_TIMEOUT, conn.close()).await;
        });
    }
}

impl Drop for Sweeper {
    fn drop(&mut self) {
        if let Some(conn) = self.conn.take() {
            close_in_background(conn);
        }
    }
}

#[cfg(test)]
mod sweeper_tests {
    use super::*;
    use crate::Queue;

    #[sqlx::test(migrations = "./migrations")]
    async fn test_release_and_abandon_reset_failed_passes(pool: sqlx::PgPool) {
        let queue = Queue::builder("postgres://unused").pool(pool).connect().await.unwrap();
        let mut sweeper = queue.sweeper();

        assert!(sweeper.sweep().await.unwrap().leader);
        sweeper.failed_passes = MAX_LEADER_SWEEP_FAILURES - 1;
        sweeper.release().await;
        assert!(!sweeper.is_leader());
        assert_eq!(sweeper.failed_passes, 0);

        assert!(sweeper.sweep().await.unwrap().leader);
        sweeper.failed_passes = MAX_LEADER_SWEEP_FAILURES - 1;
        sweeper.abandon().await;
        assert!(!sweeper.is_leader());
        assert_eq!(sweeper.failed_passes, 0);
    }
}
