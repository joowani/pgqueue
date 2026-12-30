//! PostgreSQL persistence shared by queues, workers, and the dashboard.
//!
//! Every operator and function called in the SQL of the crate has to take its arguments as they are, after a cast if
//! need be (`$1::float8 * interval '1 second'`), or be qualified with `pg_catalog` (`pg_catalog.unnest`). PostgreSQL
//! prefers an exact match in any schema on the `search_path` to a built-in that needs a cast or takes any type, so a
//! role that can create objects in one of those schemas could otherwise run its own code with the rights of the
//! queue's role. An operator with a bare literal counts as taking two operands of the other one's type, so `jsonb ->
//! 'key'` needs `'key'::text`. An `unnest` of several arrays is the exception: PostgreSQL always takes it from
//! `pg_catalog`, and knows it only by its bare name. Setting a `search_path` instead would keep PostgreSQL from
//! inlining the schema's functions, and would change the names that an application's own triggers and queries find.
//! Only the migrations run with one, because what they create keeps the operators and functions that it found.

use std::borrow::Cow;
use std::collections::{HashMap, HashSet, VecDeque};
use std::sync::atomic::{AtomicU64, Ordering};
use std::task::Poll;
use std::time::{Duration, Instant};

use jiff::{SignedDuration, Timestamp};
use jiff_sqlx::ToSqlx;
use serde_json::Value;
use sqlx::error::BoxDynError;
use sqlx::migrate::Migrate;
use sqlx::pool::PoolConnection;
use sqlx::postgres::{
    PgConnectOptions, PgConnection, PgDatabaseError, PgPool, PgPoolOptions, PgRow, PgSeverity, PgTypeInfo, PgValueRef,
};
use sqlx::{ConnectOptions, Connection, Decode, Postgres, Transaction, Type};
use tokio::sync::watch;
use uuid::Uuid;

use crate::job::{
    CronMisfirePolicy, JobCronEntry, JobCursor, JobRequest, JobRetention, JobRetentions, JobRetryBackoff, JobRow,
    JobStatus, duration_to_ms, duration_to_ms_checked, parse_cron, truncate_stored_error, validate_duration,
    validate_json_document, validate_nonzero_duration,
};
use crate::queue::{
    CronScheduleInfo, ListenerProbe, ListenerReconnect, QueueCounters, QueueCounts, QueueNotifyListener, QueueStats,
};
use crate::sweeper::{SWEPT, Sweeper, swept_marker};
use crate::worker::{WorkerCursor, WorkerInfo};
use crate::{Error, trace};

/// SQLx decoder for nullable PostgreSQL `timestamptz` values.
///
/// `jiff-sqlx` deliberately provides wrappers instead of implementing SQLx's
/// foreign traits on Jiff's types. This local wrapper lets `FromRow` convert a
/// nullable database value into the public `Option<Timestamp>` shape.
pub(crate) struct OptionalTimestamp(Option<Timestamp>);

impl Type<Postgres> for OptionalTimestamp {
    fn type_info() -> PgTypeInfo {
        <jiff_sqlx::Timestamp as Type<Postgres>>::type_info()
    }

    fn compatible(ty: &PgTypeInfo) -> bool {
        <jiff_sqlx::Timestamp as Type<Postgres>>::compatible(ty)
    }
}

impl<'r> Decode<'r, Postgres> for OptionalTimestamp {
    fn decode(value: PgValueRef<'r>) -> Result<Self, BoxDynError> {
        let value = <Option<jiff_sqlx::Timestamp> as Decode<Postgres>>::decode(value)?;
        Ok(Self(value.map(jiff_sqlx::Timestamp::to_jiff)))
    }
}

impl From<OptionalTimestamp> for Option<Timestamp> {
    fn from(value: OptionalTimestamp) -> Self {
        value.0
    }
}

static MIGRATOR: sqlx::migrate::Migrator = sqlx::migrate!();

/// PostgreSQL `undefined_table`, raised for a missing schema too.
const UNDEFINED_TABLE: &str = "42P01";

#[derive(sqlx::FromRow)]
struct AppliedMigration {
    version: i64,
    checksum: Vec<u8>,
    success: bool,
}

#[derive(sqlx::FromRow)]
struct DatabaseServer {
    version: i32,
    database: String,
    isolation: String,
    max_locks_per_transaction: i64,
    max_connections: i64,
}

enum MigrationStatus {
    Current,
    Pending,
}

/// Reads the migration history, or `None` where there is none yet.
///
/// The history table's existence is checked first, with `to_regclass`, which answers NULL for a missing table or
/// schema instead of failing. Reading a missing table and catching its `undefined_table` error worked too, but the
/// server logs every such error, so each fresh install left two `relation "pgqueue.migrations" does not exist` ERROR
/// lines in its log, one for each status check. The error is still caught, for a history dropped between the check
/// and the read.
async fn find_applied_migrations(connection: &mut PgConnection) -> Result<Option<Vec<AppliedMigration>>, sqlx::Error> {
    let exists = sqlx::query_scalar::<_, bool>("SELECT to_regclass('pgqueue.migrations') IS NOT NULL")
        .fetch_one(&mut *connection)
        .await?;
    if !exists {
        return Ok(None);
    }
    let applied = sqlx::query_as::<_, AppliedMigration>(
        r#"
        SELECT version, checksum, success
        FROM pgqueue.migrations
        ORDER BY version
        "#,
    )
    .fetch_all(connection)
    .await;
    match applied {
        Ok(applied) => Ok(Some(applied)),
        Err(sqlx::Error::Database(error)) if error.code().as_deref() == Some(UNDEFINED_TABLE) => Ok(None),
        Err(error) => Err(error),
    }
}

/// Whether the `pgqueue` schema exists. One that belongs to a role this connection has no reason to trust is an error.
///
/// Any role that can create schemas in the database can create this one first, and fill it with tables, views, and
/// functions of its own. The queue would then run that role's code with the rights of its own role, which can be a
/// superuser's.
async fn find_trusted_schema(connection: &mut PgConnection, schema_owner: Option<&str>) -> Result<bool, Error> {
    let owner = sqlx::query_as::<_, (String, bool)>(
        "SELECT owner.rolname::text,
                owner.rolsuper OR owner.rolname = current_user OR owner.oid = db.datdba
                    OR COALESCE(owner.rolname::text = $1, false)
         FROM pg_catalog.pg_namespace schema
         JOIN pg_catalog.pg_roles owner ON owner.oid = schema.nspowner
         JOIN pg_catalog.pg_database db ON db.datname = current_database()
         WHERE schema.nspname = 'pgqueue'",
    )
    .bind(schema_owner)
    .fetch_optional(connection)
    .await?;
    match owner {
        None => Ok(false),
        Some((_, true)) => Ok(true),
        Some((owner, false)) => Err(Error::Config(format!(
            "the pgqueue schema belongs to the role {owner:?}, which could run its own code with the rights of this \
             connection's role. If you trust that role, name it with QueueBuilder::schema_owner, or in \
             PGQUEUE_SCHEMA_OWNER for pgqueue-migrate. Otherwise, drop the schema"
        ))),
    }
}

async fn find_migration_status(
    connection: &mut PgConnection,
    schema_owner: Option<&str>,
) -> Result<MigrationStatus, Error> {
    if !find_trusted_schema(connection, schema_owner).await? {
        return Ok(MigrationStatus::Pending);
    }
    let Some(applied) = find_applied_migrations(connection).await? else {
        return Ok(MigrationStatus::Pending);
    };

    for row in &applied {
        if !row.success {
            return Err(Error::Migration(sqlx::migrate::MigrateError::Dirty(row.version)));
        }
    }

    let expected =
        MIGRATOR.iter().filter(|migration| !migration.migration_type.is_down_migration()).collect::<Vec<_>>();
    for (index, row) in applied.iter().enumerate() {
        let Some(migration) = expected.get(index) else {
            return Err(Error::Migration(sqlx::migrate::MigrateError::VersionMissing(row.version)));
        };
        if migration.version != row.version {
            if !expected.iter().any(|migration| migration.version == row.version) {
                return Err(Error::Migration(sqlx::migrate::MigrateError::VersionMissing(row.version)));
            }
            return Err(Error::Config(format!(
                "pgqueue migration history is not an applied prefix: expected version {}, found {}",
                migration.version, row.version
            )));
        }
        if migration.checksum.as_ref() != row.checksum.as_slice() {
            return Err(Error::Migration(sqlx::migrate::MigrateError::VersionMismatch(row.version)));
        }
    }
    Ok(if applied.len() == expected.len() { MigrationStatus::Current } else { MigrationStatus::Pending })
}

/// Begins every transaction the queue owns, and in the same round trip tells the server to end the session if the
/// transaction then sits idle for half a minute.
///
/// A transaction's locks last as long as the server keeps its session, and the server ends a session only when it
/// learns the client is gone. A client that exits closes its socket; one whose host loses power, or that a partition
/// cuts off, closes nothing, and the server hears of it only from TCP — after two hours and eleven minutes of keepalive
/// on stock Linux, or some fifteen minutes of retransmission if its last reply went unacknowledged. Every transaction
/// here sends its statements back to back, so a client lost between two of them left what it held locked for that long:
/// a claim's rows, `queued` in every snapshot yet skipped by every other claim and invisible to the sweeper, still
/// holding their dedupe keys — a cron occurrence among them skipped its schedule's every occurrence as held; a
/// resolver's exclusive resolution lock, against which its live worker's every claim came back empty while health
/// stayed ready; a scheduler's schedule row; a keyed enqueue's key. Ended at the bound instead, the session rolls back
/// and its locks go with it, which each of these already survives: a claim whose COMMIT then fails is handed to the
/// resolver, which finds its rows `queued` and settles nothing.
///
/// Half a minute is far beyond the round trip a live client takes between statements, and close to the recovery a
/// crashed worker's attempts already get from lease expiry. Only a batch, whose insert can take longer to send, gets
/// more: see [`MIN_BATCH_UPLOAD_RATE`]. `idle_in_transaction_session_timeout` rather than
/// `transaction_timeout`, which would also end the lock waits these transactions make on purpose — a keyed enqueue
/// queued behind a caller's transaction that holds its key, say. Only ever lowered, so an operator's stricter setting
/// stays in force; transaction-local, so the session's own setting is back at commit or rollback, and a caller's
/// transactions, which this crate never begins, keep theirs. `BEGIN` and the bound travel as one simple query, so the
/// bound costs no round trip of its own, only the server's planning of one small statement: some 16 microseconds per
/// transaction, measured on PostgreSQL 18.4.
///
/// The same trip has the server plan each statement of the transaction for the table as it is now. A connection that
/// settled on a generic plan while `pgqueue.jobs` was nearly empty, as an idle queue's polls do, kept that plan's
/// sequential scan while a burst filled the table: every claim read and sorted the whole backlog until the next
/// `ANALYZE`, at under a tenth of the usual throughput. Planning costs a fraction of a millisecond, which a claim's
/// batch shares.
static BEGIN_BOUNDED_TRANSACTION_SQL: std::sync::LazyLock<String> =
    std::sync::LazyLock::new(|| begin_sql(IDLE_TRANSACTION_TIMEOUT, None));
const IDLE_TRANSACTION_TIMEOUT: Duration = Duration::from_secs(30);
/// How fast a batch must reach the server, in bytes a second: two megabits. The server counts a session idle
/// until its next message has arrived in full, so [`IDLE_TRANSACTION_TIMEOUT`] also ran while the insert was sent, and
/// a large batch on a slow link failed on every try.
const MIN_BATCH_UPLOAD_RATE: usize = 256 * 1024;

// SKIP LOCKED only skips row locks. A table lock can block parsing the statement itself, before
// any in-statement timeout is evaluated. Bound that wait before dispatch, in the same trip as BEGIN.
// Otherwise, replacing a cancelled socket can leave the old backend waiting on the table indefinitely.
const WORKER_LOCK_TIMEOUT: Duration = Duration::from_secs(2);
static BEGIN_WORKER_TRANSACTION_SQL: std::sync::LazyLock<String> =
    std::sync::LazyLock::new(|| begin_sql(IDLE_TRANSACTION_TIMEOUT, Some(WORKER_LOCK_TIMEOUT)));
static BEGIN_WAITER_TRANSACTION_SQL: std::sync::LazyLock<String> =
    std::sync::LazyLock::new(|| begin_sql(IDLE_TRANSACTION_TIMEOUT, Some(WAITER_LOCK_TIMEOUT)));

/// [`BEGIN_WORKER_TRANSACTION_SQL`] for the claim and its probe, which must read ready jobs in the order
/// `jobs_dequeue_idx` keeps them. PostgreSQL charges that index for every distinct priority, so when the statistics
/// missed a queue's backlog, reading all of it through another index and sorting looked cheaper, claim after claim,
/// until an `ANALYZE` sampled the queue. No other index has the order, so ruling out a sort leaves only the right one.
static BEGIN_CLAIM_TRANSACTION_SQL: std::sync::LazyLock<String> =
    std::sync::LazyLock::new(|| format!("{}; SET LOCAL enable_sort = off", *BEGIN_WORKER_TRANSACTION_SQL));

/// `BEGIN` with the settings [`BEGIN_BOUNDED_TRANSACTION_SQL`] describes: a bound on how long the transaction may sit
/// idle and, given one, a bound on every lock wait.
fn begin_sql(idle_timeout: Duration, lock_timeout: Option<Duration>) -> String {
    let idle_ms = idle_timeout.as_millis();
    let lock_timeout = lock_timeout.map_or_else(String::new, |limit| {
        // PostgreSQL reads zero as "wait forever".
        let ms = duration_to_ms(limit).clamp(1, i64::from(i32::MAX));
        format!(
            "CASE WHEN lock = interval '0' OR lock > interval '{ms}ms' \
                  THEN set_config('lock_timeout', '{ms}ms', true) END, "
        )
    });
    format!(
        "BEGIN; \
         SELECT \
             CASE WHEN idle = interval '0' OR idle > interval '{idle_ms}ms' \
                  THEN set_config('idle_in_transaction_session_timeout', '{idle_ms}ms', true) END, \
             {lock_timeout}\
             set_config('plan_cache_mode', 'force_custom_plan', true) \
         FROM ( \
             SELECT current_setting('idle_in_transaction_session_timeout')::interval AS idle, \
                    current_setting('lock_timeout')::interval AS lock \
         ) AS setting"
    )
}

/// A pooled connection that goes back to its pool only once it is known to be sound; see
/// [`PoolConnectionGuard::disarm`]. Dropped before that, it is closed.
pub(crate) struct PoolConnectionGuard {
    connection: PoolConnection<Postgres>,
    close_on_drop: bool,
}

/// A transaction started through [`PoolConnectionGuard::begin_transaction`].
///
/// The guard stays armed until [`GuardedTransaction::commit`] or [`GuardedTransaction::rollback`] succeeds, so a
/// transaction dropped on a deadline or cancellation closes its pooled connection via SQLx's bounded `close_on_drop`
/// path. The ping that goes before a return to the pool would keep a stalled or lock-blocked connection's slot for up
/// to [`IO_TIMEOUT`].
///
/// So every lock wait in the transaction needs a limit the server enforces: PostgreSQL ignores a closed connection
/// while its backend waits for a lock (`client_connection_check_interval` defaults to 0), and the pool opens a
/// replacement. Without the limit, abandoned backends accumulate until PostgreSQL's server-wide `max_connections` is
/// reached.
struct GuardedTransaction<'a> {
    transaction: Transaction<'a, Postgres>,
    close_on_drop: &'a mut bool,
}

impl<'a> GuardedTransaction<'a> {
    fn as_transaction_mut(&mut self) -> &mut Transaction<'a, Postgres> {
        &mut self.transaction
    }

    fn into_inner(self) -> Transaction<'a, Postgres> {
        self.transaction
    }

    async fn commit(self) -> Result<(), sqlx::Error> {
        self.transaction.commit().await?;
        *self.close_on_drop = false;
        Ok(())
    }

    async fn rollback(self) -> Result<(), sqlx::Error> {
        self.transaction.rollback().await?;
        *self.close_on_drop = false;
        Ok(())
    }
}

impl std::ops::Deref for GuardedTransaction<'_> {
    type Target = PgConnection;

    fn deref(&self) -> &Self::Target {
        &self.transaction
    }
}

impl std::ops::DerefMut for GuardedTransaction<'_> {
    fn deref_mut(&mut self) -> &mut Self::Target {
        &mut self.transaction
    }
}

impl PoolConnectionGuard {
    pub(crate) fn new(connection: PoolConnection<Postgres>) -> Self {
        Self { connection, close_on_drop: true }
    }

    fn connection(&mut self) -> &mut PgConnection {
        &mut self.connection
    }

    pub(crate) fn disarm(&mut self) {
        self.close_on_drop = false;
    }

    async fn guarded_query<T>(
        &mut self,
        begin: impl sqlx::SqlSafeStr,
        query: impl AsyncFnOnce(&mut PgConnection) -> Result<T, sqlx::Error>,
    ) -> Result<T, sqlx::Error> {
        let mut tx = self.begin_transaction_with(begin).await?;
        match query(&mut tx).await {
            Ok(result) => {
                tx.commit().await?;
                Ok(result)
            }
            Err(error) => {
                if is_statement_refusal(&error) {
                    let _ = tx.rollback().await;
                }
                Err(error)
            }
        }
    }

    /// Begins one of the queue's own transactions, bounded as [`BEGIN_BOUNDED_TRANSACTION_SQL`] describes.
    async fn begin_transaction(&mut self) -> Result<GuardedTransaction<'_>, sqlx::Error> {
        self.begin_transaction_with(BEGIN_BOUNDED_TRANSACTION_SQL.as_str()).await
    }

    async fn begin_transaction_with(
        &mut self,
        sql: impl sqlx::SqlSafeStr,
    ) -> Result<GuardedTransaction<'_>, sqlx::Error> {
        // Keep the connection armed across BEGIN and the whole transaction body until `commit()` or `rollback()`:
        // dropping a transaction with `close_on_drop == false` has the connection pinged first, which can keep its pool
        // slot for up to `IO_TIMEOUT`.
        self.close_on_drop = true;
        let transaction = self.connection.begin_with(sql).await?;
        Ok(GuardedTransaction { transaction, close_on_drop: &mut self.close_on_drop })
    }
}

tokio::task_local! {
    /// Set for the release of a [`PoolConnectionGuard`], which has a limit already and so needs no ping of its own from
    /// the pool's `after_release` hook.
    static HAS_RELEASE_LIMIT: ();
}

impl Drop for PoolConnectionGuard {
    fn drop(&mut self) {
        if self.close_on_drop {
            self.connection.close_on_drop();
            return;
        }
        // SQLx pings a connection before its pool has it back, and waits for the answer without a limit. One that went
        // silent just then kept its slot until the operating system gave up on it.
        if let Ok(runtime) = tokio::runtime::Handle::try_current() {
            let release = tokio::time::timeout(IO_TIMEOUT, self.connection.return_to_pool());
            runtime.spawn(HAS_RELEASE_LIMIT.scope((), release));
        }
    }
}

#[cfg(test)]
mod connection_guard_tests {
    use std::future::{Future, poll_fn};
    use std::pin::pin;
    use std::task::Poll;

    use super::*;
    use crate::Queue;

    async fn connect_single_connection_queue(pool: &PgPool) -> Queue {
        let shared = PgPoolOptions::new()
            .max_connections(1)
            .acquire_timeout(Duration::from_secs(5))
            .connect_with(pool.connect_options().as_ref().clone())
            .await
            .unwrap();
        Queue::builder("postgres://unused").pool(shared).connect().await.unwrap()
    }

    async fn poll_once_and_cancel(future: impl Future) {
        let mut future = pin!(future);
        poll_fn(|context| {
            assert!(future.as_mut().poll(context).is_pending(), "the held advisory lock must prevent completion");
            Poll::Ready(())
        })
        .await;
    }

    #[sqlx::test(migrations = "./migrations")]
    async fn test_connection_guard_handles_cancellation_outcomes_and_reuse(pool: PgPool) {
        let queue = connect_single_connection_queue(&pool).await;

        // 1. Completed begin preserves commit, rollback, and uncommitted-drop semantics & connection reuse.
        let original_pid =
            sqlx::query_scalar::<_, i32>("SELECT pg_backend_pid()").fetch_one(queue.pool()).await.unwrap();
        for outcome in ["commit", "rollback", "drop"] {
            let worker_id = Uuid::now_v7();
            let mut connection = PoolConnectionGuard::new(queue.pool().acquire().await.unwrap());
            let mut transaction = connection.begin_transaction().await.unwrap();
            sqlx::query(
                "-- noinspection SqlResolve
                 INSERT INTO pgqueue.workers (id, queue, expires_at) VALUES ($1, 'default', now())",
            )
            .bind(worker_id)
            .execute(&mut *transaction)
            .await
            .unwrap();
            match outcome {
                "commit" => transaction.commit().await.unwrap(),
                "rollback" => transaction.rollback().await.unwrap(),
                _ => drop(transaction),
            }
            drop(connection);

            let reused_pid =
                sqlx::query_scalar::<_, i32>("SELECT pg_backend_pid()").fetch_one(queue.pool()).await.unwrap();
            if outcome == "drop" {
                assert_ne!(reused_pid, original_pid, "an uncommitted dropped transaction must discard its connection");
            } else {
                assert_eq!(reused_pid, original_pid, "a completed {outcome} must allow connection reuse");
            }
            let visible = sqlx::query_scalar::<_, i64>(
                "-- noinspection SqlResolve
                 SELECT count(*) FROM pgqueue.workers WHERE id = $1",
            )
            .bind(worker_id)
            .fetch_one(&pool)
            .await
            .unwrap();
            assert_eq!(visible, i64::from(outcome == "commit"), "incorrect transaction outcome after {outcome}");

            queue.consumer(worker_id).heartbeat(serde_json::json!({}), None, Duration::from_secs(30)).await.unwrap();
            let lease = sqlx::query_scalar::<_, bool>(
                "-- noinspection SqlResolve
                 SELECT expires_at > now() FROM pgqueue.workers WHERE id = $1",
            )
            .bind(worker_id)
            .fetch_one(&pool)
            .await
            .unwrap();
            assert!(lease, "the pooled connection must return to autocommit after {outcome}");
        }

        // 2. Cancelled BEGIN discards its connection and preserves autocommit on the shared pool.
        let mut connection = PoolConnectionGuard::new(queue.pool().acquire().await.unwrap());
        let before_cancel_pid =
            sqlx::query_scalar::<_, i32>("SELECT pg_backend_pid()").fetch_one(connection.connection()).await.unwrap();
        let mut gate = pool.begin().await.unwrap();
        sqlx::raw_sql("SELECT pg_advisory_xact_lock(17293401)").execute(&mut *gate).await.unwrap();
        poll_once_and_cancel(sqlx::raw_sql("SELECT pg_advisory_xact_lock(17293401)").execute(connection.connection()))
            .await;
        poll_once_and_cancel(connection.begin_transaction()).await;
        drop(connection);
        gate.rollback().await.unwrap();

        let worker_id = Uuid::now_v7();
        queue.consumer(worker_id).heartbeat(serde_json::json!({}), None, Duration::from_secs(30)).await.unwrap();
        let visible = sqlx::query_scalar::<_, i64>(
            "-- noinspection SqlResolve
             SELECT count(*) FROM pgqueue.workers WHERE id = $1",
        )
        .bind(worker_id)
        .fetch_one(&pool)
        .await
        .unwrap();
        assert_eq!(visible, 1, "a successful heartbeat must commit and be visible from another connection");
        let replacement_pid =
            sqlx::query_scalar::<_, i32>("SELECT pg_backend_pid()").fetch_one(queue.pool()).await.unwrap();
        assert_ne!(replacement_pid, before_cancel_pid, "cancelled BEGIN must discard its connection");

        // 3. Cancelled transaction behind a lock does not pin its pool slot.
        let mut gate = pool.begin().await.unwrap();
        sqlx::raw_sql("SELECT pg_advisory_xact_lock(17293402)").execute(&mut *gate).await.unwrap();
        let mut connection = PoolConnectionGuard::new(queue.pool().acquire().await.unwrap());
        let mut transaction = connection.begin_transaction().await.unwrap();
        poll_once_and_cancel(sqlx::raw_sql("SELECT pg_advisory_xact_lock(17293402)").execute(&mut *transaction)).await;
        drop(transaction);
        drop(connection);
        let one = tokio::time::timeout(
            Duration::from_secs(3),
            sqlx::query_scalar::<_, i32>("SELECT 1::integer").fetch_one(queue.pool()),
        )
        .await
        .expect("dropping a lock-blocked transaction pinned its pool slot")
        .unwrap();
        assert_eq!(one, 1);

        gate.rollback().await.unwrap();
        queue.pool().close().await;
    }
}

async fn set_lock_timeout(connection: &mut PgConnection, value: &str) -> Result<(), sqlx::Error> {
    let _ = sqlx::query_scalar::<_, String>("SELECT set_config('lock_timeout', $1, false)")
        .bind(value)
        .fetch_one(connection)
        .await?;
    Ok(())
}

async fn set_search_path(connection: &mut PgConnection, value: &str) -> Result<(), sqlx::Error> {
    let _ = sqlx::query_scalar::<_, String>("SELECT set_config('search_path', $1, false)")
        .bind(value)
        .fetch_one(connection)
        .await?;
    Ok(())
}

/// PostgreSQL `lock_not_available`: a lock wait outlasted `lock_timeout`.
const LOCK_NOT_AVAILABLE: &str = "55P03";

/// The shortest wait one attempt at applying migrations allows any single lock;
/// [`migration_attempt_lock_timeout`] lengthens it where the session's deadlock
/// check needs longer.
///
/// A migration that alters an existing table — as any future change to
/// `pgqueue.jobs` will — needs `ACCESS EXCLUSIVE` on it, and PostgreSQL queues every
/// later request for a table behind a request for it that is still waiting. So
/// the whole wait is a stall of everything else that touches the table: the
/// fleet's claims, enqueues and finishes alike, `SKIP LOCKED` included, since
/// that skips row locks only. Waited out in one piece, a `pg_dump` or an open
/// caller transaction on the table froze the running fleet for the entire
/// `migration_lock_timeout`, then failed the connect — and every replica or
/// restart that tried again froze it again. Bounded per attempt, a blocked
/// migration holds the table's queue for at most one attempt's wait before it
/// gives way.
const MIGRATION_ATTEMPT_LOCK_TIMEOUT: Duration = Duration::from_secs(1);

/// How long past its session's `deadlock_timeout` a migration attempt waits for
/// a lock, at least.
///
/// The holder an attempt meets most often is not a long transaction but
/// autovacuum: `pgqueue.jobs` churns, so a regular autovacuum of it is routine,
/// and it holds a lock that `ACCESS EXCLUSIVE` conflicts with. PostgreSQL makes
/// such an autovacuum give way by cancelling it, and only from the waiter's own
/// deadlock check, which runs `deadlock_timeout` into the wait — 1 second by
/// default. Attempts bounded at that or less never let the check act: with both
/// due at the same instant the lock timeout wins, and any earlier there is no
/// check at all. So every attempt timed out behind the autovacuum, each one
/// stalling the fleet for its whole wait, until the connect failed after its
/// whole budget — where a single wait used to land in a second. The margin
/// leaves the cancelled autovacuum time to leave a cost-delay sleep, abort and
/// release its lock. An anti-wraparound autovacuum is never cancelled; only its
/// end frees the table.
const MIGRATION_DEADLOCK_CHECK_MARGIN: Duration = Duration::from_millis(500);

/// The lock wait one migration attempt gets with `remaining` of the budget left,
/// on a session whose deadlock check runs `deadlock_timeout` into a wait:
/// [`MIGRATION_ATTEMPT_LOCK_TIMEOUT`], or [`MIGRATION_DEADLOCK_CHECK_MARGIN`]
/// past the check where that is longer — 1.5 seconds at PostgreSQL's default —
/// and never more than the budget has left. The price of following the server's
/// setting is that a server with a long `deadlock_timeout` stalls the table for
/// proportionally longer per attempt behind a holder no check can move, such as
/// a `pg_dump`.
fn migration_attempt_lock_timeout(remaining: Duration, deadlock_timeout: Duration) -> Duration {
    MIGRATION_ATTEMPT_LOCK_TIMEOUT
        .max(deadlock_timeout.saturating_add(MIGRATION_DEADLOCK_CHECK_MARGIN))
        .min(remaining)
        // At least a millisecond: PostgreSQL reads a zero `lock_timeout` as "wait forever".
        .max(Duration::from_millis(1))
}

/// The `deadlock_timeout` in force on `connection`: how far into a lock wait its
/// deadlock check runs.
async fn session_deadlock_timeout(connection: &mut PgConnection) -> Result<Duration, sqlx::Error> {
    let milliseconds = sqlx::query_scalar::<_, i64>(
        "SELECT (extract(epoch FROM current_setting('deadlock_timeout')::interval) * 1000.0)::bigint",
    )
    .fetch_one(connection)
    .await?;
    Ok(Duration::from_millis(u64::try_from(milliseconds).unwrap_or(0)))
}

#[cfg(test)]
mod migration_attempt_tests {
    use super::*;

    #[test]
    fn test_a_migration_attempt_outlives_the_deadlock_check() {
        let budget = Duration::from_secs(30);
        let attempt = migration_attempt_lock_timeout(budget, Duration::from_secs(1));
        assert_eq!(attempt, Duration::from_millis(1_500));
        assert!(attempt > Duration::from_secs(1), "the deadlock check must run inside every attempt");
        // The check follows the session's setting, in both directions down to the floor.
        assert_eq!(migration_attempt_lock_timeout(budget, Duration::from_millis(2_500)), Duration::from_secs(3));
        assert_eq!(migration_attempt_lock_timeout(budget, Duration::from_millis(100)), Duration::from_secs(1));
        assert_eq!(migration_attempt_lock_timeout(budget, Duration::MAX), budget);
    }

    #[test]
    fn test_a_migration_attempt_never_outlasts_the_budget_or_reaches_zero() {
        let deadlock_timeout = Duration::from_secs(1);
        assert_eq!(
            migration_attempt_lock_timeout(Duration::from_millis(200), deadlock_timeout),
            Duration::from_millis(200)
        );
        assert_eq!(migration_attempt_lock_timeout(Duration::ZERO, deadlock_timeout), Duration::from_millis(1));
        assert_eq!(migration_attempt_lock_timeout(Duration::ZERO, Duration::ZERO), Duration::from_millis(1));
    }
}

/// The pause after the first attempt refused a lock, doubling per refusal up to
/// [`MIGRATION_RETRY_MAX_PAUSE`] and jittered down by up to half: long enough for
/// the work queued behind the attempt to drain before the next one queues again.
const MIGRATION_RETRY_INITIAL_PAUSE: Duration = Duration::from_millis(50);
const MIGRATION_RETRY_MAX_PAUSE: Duration = Duration::from_millis(500);

fn is_lock_timeout(error: &sqlx::migrate::MigrateError) -> bool {
    match error {
        sqlx::migrate::MigrateError::Execute(sqlx::Error::Database(error))
        | sqlx::migrate::MigrateError::ExecuteMigration(sqlx::Error::Database(error), _) => {
            error.code().as_deref() == Some(LOCK_NOT_AVAILABLE)
        }
        _ => false,
    }
}

/// Applies the pending migrations in attempts whose every lock wait is bounded
/// by [`migration_attempt_lock_timeout`], retrying an attempt refused a lock
/// until `deadline`; every other failure ends it at once. Retrying is safe
/// because the migrator applies each migration and its history row in one
/// transaction — a refused attempt leaves nothing behind, and the next one
/// re-reads the history; a test keeps every migration transactional — and the
/// caller holds the migrator's advisory lock across all of them, so a second
/// replica waits on that lock rather than adding its own queued request for the
/// table. Returns the last refusal once no attempt fits before `deadline`.
async fn run_migrations_until(
    connection: &mut PgConnection,
    deadline: tokio::time::Instant,
    schema_owner: Option<&str>,
) -> Result<(), Error> {
    // The status was rechecked while this connection held SQLx's migration
    // lock, so the migrator must not acquire the same session lock again.
    let mut migrator = sqlx::migrate!();
    migrator.set_locking(false);
    // Created here and only when it is missing, rather than by the migrator. `CREATE SCHEMA IF NOT EXISTS` checks the
    // role's CREATE privilege on the database before it checks whether the schema exists, so the migrator's refused a
    // role that owns the schema but may not create any: the least-privilege setup of a DBA who creates it in advance
    // for the role that migrates it. It also takes one that another role created in the meantime, hence the second
    // look.
    migrator.create_schemas = Cow::Borrowed(&[]);
    if !answer_within(ANSWER_TIMEOUT, find_trusted_schema(connection, schema_owner)).await? {
        let create = sqlx::query("CREATE SCHEMA IF NOT EXISTS pgqueue").execute(&mut *connection);
        answer_within(ANSWER_TIMEOUT, create).await?;
        answer_within(ANSWER_TIMEOUT, find_trusted_schema(connection, schema_owner)).await?;
    }
    // A migration's constraints, defaults, and indexes keep the operators and functions that they found when it ran.
    // Every migration qualifies the names of the schema's own objects, so it needs nothing but the built-ins.
    answer_within(ANSWER_TIMEOUT, set_search_path(connection, "pg_catalog, pg_temp")).await?;
    // Read once, on the connection whose waits it times: the check that cancels an autovacuum is this session's own.
    let deadlock_timeout = answer_within(ANSWER_TIMEOUT, session_deadlock_timeout(connection)).await?;
    let mut pause = MIGRATION_RETRY_INITIAL_PAUSE;
    loop {
        let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
        let attempt = migration_attempt_lock_timeout(remaining, deadlock_timeout);
        answer_within(ANSWER_TIMEOUT, set_lock_timeout(connection, &format!("{}ms", attempt.as_millis()))).await?;
        let refused = match migrator.run_direct(None, &mut *connection, false).await {
            Err(error) if is_lock_timeout(&error) => error,
            result => return Ok(result?),
        };
        let jittered = pause.mul_f64(0.5 + rand::random::<f64>() / 2.0);
        if deadline.saturating_duration_since(tokio::time::Instant::now()) <= jittered {
            return Err(Error::Migration(refused));
        }
        tokio::time::sleep(jittered).await;
        pause = (pause * 2).min(MIGRATION_RETRY_MAX_PAUSE);
    }
}

/// Brings the schema up to date under one budget, `lock_timeout`, for every
/// lock wait involved. The migrator's advisory lock is waited for under the
/// whole budget, because that wait holds up only the connecting process; the
/// DDL is applied by [`run_migrations_until`] in bounded attempts within what
/// remains, because that wait holds up everyone else using the tables it alters.
async fn ensure_migrations(pool: &PgPool, lock_timeout: Duration, schema_owner: Option<&str>) -> Result<(), Error> {
    let timeout_ms =
        duration_to_ms_checked(lock_timeout)
            .filter(|milliseconds| *milliseconds <= i64::from(i32::MAX))
            .ok_or_else(|| Error::Config("migration lock timeout must fit PostgreSQL's integer milliseconds".into()))?;
    // How long the server can leave anything but a migration unanswered.
    let patience = lock_timeout + ANSWER_TIMEOUT;
    let mut guard = acquire_guarded(pool, None).await?;
    let connection = guard.connection();
    let previous =
        sqlx::query_as::<_, (String, String)>("SELECT current_setting('lock_timeout'), current_setting('search_path')");
    let (previous_lock_timeout, previous_search_path) =
        answer_within(patience, previous.fetch_one(&mut *connection)).await?;
    // Validated above to fit 24.8 days, so the addition cannot overflow.
    let deadline = tokio::time::Instant::now() + lock_timeout;
    answer_within(patience, set_lock_timeout(connection, &format!("{timeout_ms}ms"))).await?;

    let mut locked = false;
    let migrated = async {
        let mut status = answer_within(patience, find_migration_status(connection, schema_owner)).await?;
        if matches!(status, MigrationStatus::Pending) {
            answer_within(patience, connection.lock()).await?;
            locked = true;
            // Another process may have applied them while this one waited for the lock.
            status = answer_within(patience, find_migration_status(connection, schema_owner)).await?;
        }
        if matches!(status, MigrationStatus::Pending) {
            run_migrations_until(connection, deadline, schema_owner).await?;
        }
        Ok(())
    }
    .await;
    // Migrated or not, the session goes back to the pool as it was. One that cannot is closed, which also releases the
    // migration lock. A lost one would only be waited for a second time.
    if let Err(
        Error::Db(sqlx::Error::Io(_))
        | Error::Migration(
            sqlx::migrate::MigrateError::Execute(sqlx::Error::Io(_))
            | sqlx::migrate::MigrateError::ExecuteMigration(sqlx::Error::Io(_), _),
        ),
    ) = migrated
    {
        return migrated;
    }
    let restored = answer_within(patience, async {
        if locked {
            connection.unlock().await?;
        }
        set_search_path(connection, &previous_search_path).await?;
        set_lock_timeout(connection, &previous_lock_timeout).await?;
        Ok(())
    })
    .await;
    if restored.is_ok() {
        guard.disarm();
    }
    migrated.and(restored)
}

// Advisory locks use distinct two-key namespaces. Hash collisions only add
// serialization; table constraints remain the source of truth.
const DEDUPE_ENQUEUE_LOCK_MASK: i32 = 1 << 29;
const CLAIM_RESOLUTION_LOCK_MASK: i32 = 1 << 28;

/// FNV-1a over a byte stream; the one stable hash used for advisory-lock
/// keys, channel names, and dashboard file fingerprints.
pub(crate) fn stable_hash(bytes: impl IntoIterator<Item = u8>) -> u64 {
    bytes.into_iter().fold(0xcbf2_9ce4_8422_2325, |hash, byte| (hash ^ u64::from(byte)).wrapping_mul(0x100_0000_01b3))
}

pub(crate) fn channel_name(queue: &str, suffix: &str) -> String {
    let full = format!("pgqueue_{queue}{suffix}");
    // Hash the queue and suffix NUL-separated (queue names reject control
    // characters) so a queue named "{x}_done" cannot share a channel with
    // queue "{x}"'s done channel.
    let hash = stable_hash(format!("{queue}\0{suffix}").bytes());
    // PostgreSQL identifiers are at most 63 bytes: 46 bytes, `_`, and 16 hex digits.
    let cut = (0..=46).rev().find(|&index| index <= full.len() && full.is_char_boundary(index)).unwrap_or(0);
    format!("{}_{hash:016x}", &full[..cut])
}

pub(crate) fn done_channel(queue: &str) -> String {
    channel_name(queue, "_done")
}

#[cfg(test)]
mod channel_name_tests {
    use super::*;

    #[test]
    fn test_channel_name_differs_when_queue_name_embeds_done_suffix() {
        assert_ne!(channel_name("jobs_done", ""), channel_name("jobs", "_done"));
    }

    #[test]
    fn test_channel_name_stays_within_postgres_identifier_limit() {
        let name = channel_name(&"q".repeat(300), "_done");
        assert!(name.len() <= 63, "channel name too long: {name}");
    }
}

pub(crate) fn dedupe_enqueue_lock_key(database: &str) -> i32 {
    stable_hash(database.bytes()) as i32 ^ DEDUPE_ENQUEUE_LOCK_MASK
}

/// How many dedupe-key locks one transaction may hold, given the server's settings: half the lock table PostgreSQL
/// sizes for `max_connections` sessions taking `max_locks_per_transaction` locks each, and never less than one full
/// batch's worth. Enforced by `pgqueue.enqueue_keyed` and `pgqueue.lock_and_read_dedupe_holders`.
pub(crate) fn dedupe_lock_budget(max_locks_per_transaction: i64, max_connections: i64) -> i64 {
    (max_locks_per_transaction.saturating_mul(max_connections) / 2).max(crate::MAX_ENQUEUE_BATCH_JOBS as i64)
}

fn dedupe_lock_budget_exceeded(held: i64, budget: i64) -> Error {
    Error::Config(format!(
        "publishing these dedupe keys would leave this transaction holding {held} dedupe-key locks, past its \
         budget of {budget}: PostgreSQL keeps each one in its server-wide lock table until the transaction ends. \
         Commit keyed publishes in chunks, or raise max_locks_per_transaction"
    ))
}

#[derive(sqlx::FromRow)]
struct EnqueueKeyedRow {
    held: i64,
    admitted: bool,
    inserted_id: Option<Uuid>,
    existing_id: Option<Uuid>,
    existing_name: Option<String>,
    existing_result_ttl_ms: Option<i64>,
    existing_failed_ttl_ms: Option<i64>,
}

#[derive(sqlx::FromRow)]
struct LockedDedupeHolderRow {
    held: i64,
    admitted: bool,
    dedupe_key: Option<String>,
    id: Option<Uuid>,
    name: Option<String>,
    result_ttl_ms: Option<i64>,
    failed_ttl_ms: Option<i64>,
}

pub(crate) struct DatabaseFinishBatchItem {
    pub(crate) id: Uuid,
    pub(crate) attempts: i32,
    pub(crate) status: JobStatus,
    pub(crate) result_json: Option<Cow<'static, str>>,
    pub(crate) error: Option<String>,
}

/// One claim that [`Database::requeue_shutdown_batch`] gives back.
pub(crate) struct DatabaseRefund {
    pub(crate) id: Uuid,
    pub(crate) attempts: i32,
    /// Stored on the row.
    pub(crate) error: String,
    /// Whether an earlier write, whose reply never came, may have requeued the job already.
    pub(crate) in_doubt: bool,
}

/// The advisory namespace that orders unacknowledged-claim resolution behind the claim transaction it is resolving. The
/// claim takes `(this, hashtext(worker_id))` shared and transaction-scoped inside the claiming statement; the resolver
/// takes the same pair exclusively before it reads anything, so it cannot observe — and settle on — the pre-commit
/// state of a COMMIT that is still in flight.
pub(crate) fn claim_resolution_lock_key(database: &str) -> i32 {
    stable_hash(database.bytes()) as i32 ^ CLAIM_RESOLUTION_LOCK_MASK
}

pub(crate) fn sweep_lock_key(database: &str, queue: &str) -> i64 {
    stable_hash(format!("{database}:sweep:{queue}").bytes()) as i64
}

fn validate_queue_name(queue: &str) -> Result<(), Error> {
    if queue.is_empty() {
        return Err(Error::Config("queue name must not be empty".into()));
    }
    if matches!(queue, "." | "..") {
        return Err(Error::Config("queue name must not be a dot segment (`.` or `..`)".into()));
    }
    if queue.len() > 255 {
        return Err(Error::Config("queue name must not be longer than 255 bytes".into()));
    }
    if queue.chars().any(char::is_control) {
        return Err(Error::Config("queue name must not contain control characters".into()));
    }
    Ok(())
}

/// Refuses a finalization value PostgreSQL can never store, or that this crate
/// could never read back.
///
/// A NUL is permanently invalid, not a transient failure: `jsonb` raises
/// `22P05` and `text` raises `22021`, so the attempt stays `running` and the
/// caller — which [`Attempt::finish`](crate::Attempt::finish) and
/// [`Attempt::retry`](crate::Attempt::retry) explicitly invite to "retry after
/// a transient infrastructure error" — spins forever. Every other writer on
/// this side of the wire already refuses one (see `json_contains_nul`); these
/// are the two the public consumer API reaches.
///
/// Excessive nesting is refused for the mirror-image reason: `jsonb` accepts it
/// and `serde_json` cannot decode it, so the row would be written successfully
/// and then poison every read of the queue it lands in (see
/// `json_exceeds_depth`).
///
/// Refused before a connection is taken, so it cannot be mistaken for pool
/// exhaustion either.
fn validate_finalization(result: Option<&Value>, error: Option<&str>) -> Result<(), Error> {
    if let Some(result) = result {
        validate_json_document("job result", result).map_err(Error::Config)?;
    }
    if error.is_some_and(|error| error.contains('\0')) {
        return Err(Error::Config("job error must not contain NUL".into()));
    }
    Ok(())
}

/// Database state scoped to one named queue.
pub(crate) struct Database {
    pool: PgPool,
    name: String,
    dedupe_enqueue_lock_key: i32,
    /// How many dedupe-key locks one transaction may hold; see [`dedupe_lock_budget`]. Atomic only so this crate's own
    /// tests can lower it, rather than fill a shared server's lock table on the way to the real one.
    dedupe_lock_budget: std::sync::atomic::AtomicI64,
    claim_resolution_lock_key: i32,
    /// The worker of each background resolver of unacknowledged claims; see [`spawn_unacknowledged_claim_resolver`].
    claim_recoveries: watch::Sender<Vec<Uuid>>,
    /// The runtime this queue was connected on, the last one a [`Recovery`] turns to.
    runtime: Option<tokio::runtime::Handle>,
    sweep_lock_key: i64,
    priorities: (i16, i16),
    sweep_grace: Duration,
    sweep_batch_size: i64,
    notify_channel: String,
    done_channel: String,
    counters: std::sync::Arc<QueueCounters>,
    notify_listener: std::sync::OnceLock<QueueNotifyListener>,
    /// How the notification listener proves an idle session is still there. The default outside this crate's own
    /// tests, which shorten it with `set_listener_probe` before the listener starts.
    listener_probe: std::sync::OnceLock<ListenerProbe>,
    /// Reconnect delay bounds for the notification listener; overridden only in tests.
    listener_reconnect: std::sync::OnceLock<ListenerReconnect>,
    #[cfg(feature = "_test")]
    worker_lock_timeout_ms: AtomicU64,
    #[cfg(feature = "_test")]
    waiter_lock_timeout_ms: AtomicU64,
    #[cfg(feature = "_test")]
    io_timeout_ms: AtomicU64,
    #[cfg(feature = "_test")]
    wait_initial_poll_ms: AtomicU64,
    #[cfg(feature = "_test")]
    wait_max_poll_ms: AtomicU64,
    /// The enqueue wakeup throttle: at most one notification per window from
    /// this handle, or every one when `None`.
    notify_throttle: Option<Duration>,
    /// When the throttle last let a notification through, in milliseconds on
    /// `notify_clock`; [`NEVER_NOTIFIED`] until the first.
    last_notify_ms: AtomicU64,
    notify_clock: Instant,
}

/// The `last_notify_ms` value before any notification has been sent. A zero
/// would read as "sent at the clock's origin" and suppress every wakeup for
/// the first window after connecting.
const NEVER_NOTIFIED: u64 = u64::MAX;

pub(crate) struct DatabaseConnectOptions {
    pub(crate) url: String,
    pub(crate) pool: Option<PgPool>,
    pub(crate) name: String,
    pub(crate) max_connections: u32,
    pub(crate) min_connections: u32,
    pub(crate) priorities: (i16, i16),
    pub(crate) sweep_grace: Duration,
    pub(crate) sweep_batch_size: u32,
    pub(crate) migration_lock_timeout: Duration,
    pub(crate) schema_owner: Option<String>,
    pub(crate) notify_throttle: Option<Duration>,
}

pub(crate) enum DatabaseEnqueueResult {
    Inserted(Uuid),
    Deduplicated { id: Uuid, name: String, retentions: JobRetentions },
}

/// The one live row holding a dedupe key, as [`Database::live_dedupe_holder`]
/// reads it: a batch reports it as the winner of a race it lost, and the cron
/// scheduler as the holder an occurrence was skipped for.
///
/// "Which live row holds this key" is one rule, kept in step by hand with the
/// migrations' `enqueue_keyed` and `lock_and_read_dedupe_holders`: a copy whose
/// live-status set differs from the predicate of `jobs_dedupe_key_idx` falls off
/// that index onto a sequential scan, silently.
#[derive(sqlx::FromRow)]
pub(crate) struct DatabaseDedupeHolder {
    pub(crate) id: Uuid,
    pub(crate) name: String,
    pub(crate) result_ttl_ms: Option<i64>,
    pub(crate) failed_ttl_ms: Option<i64>,
    #[sqlx(try_from = "jiff_sqlx::Timestamp")]
    pub(crate) scheduled_at: Timestamp,
    pub(crate) kind: String,
}

pub(crate) enum DatabaseCronAuthority {
    Active,
    Inactive {
        revision: i64,
    },
    /// Another transaction held the schedule row through the lock deadline, so nothing was written and
    /// nothing is known: the cron stays unreconciled for a later pass to retry.
    Contended,
}

pub(crate) enum DatabaseCronScheduleResult {
    NotDue,
    /// A publication crossed its deadline during the insert and was rolled back.
    RecheckStale,
    Contended,
    /// A *higher* revision holds the schedule: the normal state of a worker a
    /// newer release has already superseded.
    Inactive {
        revision: i64,
    },
    /// The stored definition differs at this worker's own revision.
    /// Distinct from [`DatabaseCronScheduleResult::Inactive`] because it is not
    /// a deploy in progress but a deploy *mistake*, and reporting it as
    /// supersession produced the self-contradicting
    /// `superseded by a higher revision ... local.revision=1 authority.revision=1`
    /// while leaving health clean — where startup reconciliation calls the same
    /// mismatch an `Error::Config` and degrades the scheduler for it.
    Conflicting,
    Published {
        id: Uuid,
        occurrence: Timestamp,
    },
    AlreadyPublished {
        occurrence: Timestamp,
    },
    SkippedStale {
        occurrence: Timestamp,
    },
    SkippedHeld {
        occurrence: Timestamp,
        existing: DatabaseDedupeHolder,
    },
}

pub(crate) struct DatabaseAbortingAttempt {
    pub(crate) id: Uuid,
    pub(crate) attempts: i32,
    pub(crate) reason: Option<String>,
    pub(crate) swept: bool,
}

/// One in-flight attempt as its worker knows it, for [`Database::aborting_of`]
/// to compare against the row.
#[derive(Clone, Copy)]
pub(crate) struct DatabaseAbortClaim {
    pub(crate) id: Uuid,
    pub(crate) attempts: i32,
}

pub(crate) struct DatabaseAbortPoll {
    pub(crate) aborting: Vec<DatabaseAbortingAttempt>,
    /// Claims whose row is gone. Reported as the claim, not just the id, so the
    /// caller can name the one attempt that lost its row: the same id can be
    /// in flight under two attempt numbers at once.
    pub(crate) missing: Vec<DatabaseAbortClaim>,
    /// Claims whose row is still there but no longer theirs.
    pub(crate) superseded: Vec<DatabaseAbortClaim>,
}

#[derive(sqlx::FromRow)]
pub(crate) struct DatabaseStuckJob {
    pub(crate) id: Uuid,
    pub(crate) name: String,
    pub(crate) status: JobStatus,
    pub(crate) attempts: i32,
    pub(crate) refunds: i32,
    pub(crate) max_attempts: i32,
    pub(crate) retry_delay_ms: i64,
    pub(crate) backoff: JobRetryBackoff,
    pub(crate) worker_id: Option<Uuid>,
    pub(crate) swept: bool,
    /// Whether the attempt's owner is past the cooperative abort window, which
    /// this reads as its `pgqueue.workers` lease row being gone. Deliberately
    /// *not* "holds no live lease", and deliberately not the lease's age either
    /// — see the `owner_gone` comment in
    /// [`Sweeper::recover_stuck_jobs`](Sweeper) for why both are weaker
    /// claims than the row being gone.
    pub(crate) owner_gone: bool,
}

impl DatabaseStuckJob {
    pub(crate) fn is_retryable(&self) -> bool {
        crate::job::has_attempts_remaining(self.attempts, self.max_attempts)
    }

    pub(crate) fn next_retry_delay(&self) -> Duration {
        crate::job::retry_delay_for(
            self.retry_delay_ms,
            &self.backoff,
            crate::job::spent_attempts(self.attempts, self.refunds),
        )
    }
}

#[derive(Clone, Copy)]
struct AttemptGuard {
    id: Uuid,
    attempts: i32,
    worker_id: Option<Uuid>,
    retentions: JobRetentions,
}

impl From<&JobRow> for AttemptGuard {
    fn from(job: &JobRow) -> Self {
        let retentions = JobRetentions::from_ttl_ms(job.result_ttl_ms, job.failed_ttl_ms);
        Self { id: job.id, attempts: job.attempts, worker_id: job.worker_id, retentions }
    }
}

/// A row the claim took whose stored JSON this client cannot read, failed in the claim's own transaction (see
/// [`decode_claimed_rows`]).
struct UnreadableClaim {
    id: Uuid,
    attempts: i32,
    reason: String,
}

/// The JSON columns a claim decodes. The schema checks keep every other column readable, but any valid `jsonb` fits
/// these, and not every one decodes: nesting deeper than serde_json's recursion limit, or a number past `f64`'s range
/// in a build without its `arbitrary_precision` feature.
const CLAIMED_DOCUMENTS: [&str; 3] = ["payload", "result", "meta"];

/// Decodes the rows a claim returned, setting aside the ones whose stored JSON cannot be read.
///
/// One such row used to fail the whole claim, and since it was rolled back and stayed first in line, every claim
/// after it on its queue failed the same way until somebody found the row and deleted it: a stall any foreign SQL
/// writer could cause with one `INSERT`. Such a row can never run, so the claim fails it instead (see
/// [`Database::fail_unreadable_claims`]) and hands out the rest. Any other column that fails to decode still fails
/// the claim, which rolls back as before.
fn decode_claimed_rows(rows: &[PgRow]) -> Result<(Vec<JobRow>, Vec<UnreadableClaim>), sqlx::Error> {
    let mut jobs = Vec::with_capacity(rows.len());
    let mut unreadable = Vec::new();
    for row in rows {
        match <JobRow as sqlx::FromRow<'_, PgRow>>::from_row(row) {
            Ok(job) => jobs.push(job),
            // Only a document serde_json could not read is this row's alone. Any other failure on these columns — a
            // type mismatch after the schema drifted, a `jsonb` format this sqlx does not speak — would fail every
            // row the same way, and quarantining them all would fail a whole backlog instead of refusing the claim.
            Err(sqlx::Error::ColumnDecode { index, source })
                if CLAIMED_DOCUMENTS.iter().any(|column| index.trim_matches('"') == *column)
                    && source.downcast_ref::<serde_json::Error>().is_some() =>
            {
                let reason = format!("pgqueue could not read this job's stored {}: {source}", index.trim_matches('"'));
                unreadable.push(UnreadableClaim {
                    id: sqlx::Row::try_get(row, "id")?,
                    attempts: sqlx::Row::try_get(row, "attempts")?,
                    reason: truncate_stored_error(&reason).into_owned(),
                });
            }
            Err(error) => return Err(error),
        }
    }
    Ok((jobs, unreadable))
}

pub(crate) struct DatabaseDequeueBatch {
    pub(crate) jobs: Vec<JobRow>,
    pub(crate) intake_open: bool,
    /// A matching job is still ready after this batch. This remains true for
    /// rows skipped because another transaction currently holds their row
    /// lock, so burst workers cannot mistake transient lock contention for a
    /// drained queue. Only an underfilled batch from the worker fetch loop is
    /// probed; every other batch reports `false` without checking.
    pub(crate) work_available: bool,
    /// How many of the rows the claim took were unreadable and failed in its transaction instead of being returned
    /// (see [`Database::fail_unreadable_claims`]). An empty batch with some is progress, not lock contention.
    pub(crate) quarantined: usize,
}

#[derive(sqlx::FromRow)]
struct DatabaseDequeueProbe {
    intake_open: bool,
    work_available: bool,
}

#[derive(sqlx::FromRow)]
struct CronAuthority {
    name: String,
    expression: String,
    /// Whether the stored `definition` equals the one this worker registered.
    ///
    /// Compared server-side, not in Rust, because `jsonb` equality is the only
    /// equality this value has. `jsonb` stores numbers as `numeric`, so a
    /// `serde_json` float in exponent form comes back expanded and re-parses as
    /// `Number::PosInt` where it went in as `Number::Float` — and `serde_json`'s
    /// `PartialEq` calls those unequal. A cron whose payload or meta carried a
    /// float of 1e16 or larger therefore conflicted with the definition this
    /// same call had just written, and was disabled permanently with a
    /// revision-conflict error no revision bump can clear.
    definition_matches: bool,
    revision: i64,
    misfire_policy: String,
    grace_ms: Option<i64>,
}

#[derive(sqlx::FromRow)]
struct ObservedCron {
    name: String,
    expression: String,
    /// Server-side `jsonb` equality, for the reason on [`CronAuthority`].
    definition_matches: bool,
    revision: i64,
    misfire_policy: String,
    grace_ms: Option<i64>,
    #[sqlx(try_from = "jiff_sqlx::Timestamp")]
    next_run_at: Timestamp,
    #[sqlx(try_from = "jiff_sqlx::Timestamp")]
    now: Timestamp,
}

/// A finished job as a result wait sees it: the status that classifies it, and
/// the two columns that carry the answer.
#[derive(sqlx::FromRow)]
pub(crate) struct DatabaseJobOutcome {
    pub(crate) status: JobStatus,
    pub(crate) attempts: i32,
    pub(crate) result: Option<Value>,
    pub(crate) error: Option<String>,
    /// Whether the row is marked for its completion notification yet. A wait that found the row locked could not mark
    /// it (see [`Database::mark_awaited`]), and reads this back to try again.
    pub(crate) awaited: bool,
}

#[derive(sqlx::FromRow)]
struct AbortPollRow {
    id: Uuid,
    status: JobStatus,
    attempts: i32,
    worker_id: Option<Uuid>,
    error: Option<String>,
    swept: bool,
}

#[derive(sqlx::FromRow)]
struct AbortResult {
    status: String,
}

/// A row of `pgqueue.cron_schedules` as [`Database::cron_schedules`] reads it.
#[derive(sqlx::FromRow)]
struct StoredCron {
    name: String,
    dedupe_key: String,
    expression: String,
    #[sqlx(try_from = "jiff_sqlx::Timestamp")]
    next_run_at: Timestamp,
    #[sqlx(try_from = "OptionalTimestamp")]
    last_success_at: Option<Timestamp>,
    /// The last success, or when the present expression began to count if that is later.
    #[sqlx(try_from = "jiff_sqlx::Timestamp")]
    counted_from: Timestamp,
}

#[derive(sqlx::FromRow)]
struct FinishResult {
    finished: bool,
}

#[derive(sqlx::FromRow)]
struct RequeueResult {
    requeued: bool,
}

/// What a lease write does to `pgqueue.workers.accepting`.
///
/// The row a heartbeat updates and the row it creates need different answers.
/// A worker's own heartbeat must never reopen intake it already closed, so it
/// leaves an existing flag alone — but it still creates a lease whenever one is
/// missing (its first, or a replacement for one the sweeper purged after the
/// worker stalled past its TTL), and that new row has to start in the state the
/// caller is actually in. Defaulting it to `accepting` republished a
/// shutting-down worker as open for business: `accepting` is read by the two
/// claim paths ([`Database::dequeue_inner`] and its underfilled-batch probe),
/// so the recreated lease let a worker that had already closed intake keep
/// claiming new jobs it would then have to abandon.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum LeaseIntake {
    /// Take work: create the lease accepting, and reopen one that was closed.
    /// A [`crate::Consumer`] heartbeat is its request for work, so it reopens.
    Reopen,
    /// Take work, but never undo a close: create the lease accepting and leave
    /// an existing flag as it stands.
    Open,
    /// Stopped taking work: create the lease closed and leave a closed one
    /// closed.
    Closed,
}

impl LeaseIntake {
    /// Whether an existing lease's `accepting` flag is forced back on.
    fn reopens(self) -> bool {
        matches!(self, LeaseIntake::Reopen)
    }

    /// The `accepting` value a lease created by this write starts with.
    fn accepts_when_created(self) -> bool {
        !matches!(self, LeaseIntake::Closed)
    }
}

/// Which rows [`Database::requeue_guarded`] may reclaim.
#[derive(Clone, Copy)]
struct DatabaseRequeueGuards {
    /// Reclaim the row while it is still `running`.
    allow_running: bool,
    /// Reclaim an `aborting` row bearing the sweeper's markers.
    allow_swept_abort: bool,
    /// Refund the attempt (`max_attempts + 1`) because it never actually ran.
    refund_attempt: bool,
    /// Close the worker's intake alongside the requeue. The shutdown requeue
    /// wants both writes in one statement; the unacknowledged-claim resolver
    /// refunds a live worker's attempt and must leave its intake open.
    close_intake: bool,
}

/// One claim whose dequeue COMMIT was sent but never acknowledged: the server
/// may have committed it, so the row may be `running` under a worker that
/// never learned it owns it.
#[derive(Clone)]
pub(crate) struct DatabaseUnacknowledgedClaim {
    pub(crate) id: Uuid,
    pub(crate) attempts: i32,
    /// The `started_at` the claim stamped, which is what names *this* claim. `(id, attempts, worker_id)` alone does
    /// not: a claim whose COMMIT never landed leaves the row `queued` at its old count, so the same worker's next claim
    /// of that row reproduces all three, and a resolver matching on them requeued that live attempt from under the
    /// processor running it. Only a claim writes `started_at`, each with the time of its own; every requeue clears it,
    /// and recovery's marks keep it. `None` matches any, and a decoded claim always carries one.
    pub(crate) started_at: Option<Timestamp>,
}

#[derive(Clone)]
struct RecoveryContext {
    pool: PgPool,
    counters: std::sync::Arc<QueueCounters>,
    queue: String,
    notify_channel: String,
    done_channel: String,
    claim_lock_key: i32,
    claim_recoveries: watch::Sender<Vec<Uuid>>,
    runtime: Option<tokio::runtime::Handle>,
    io_timeout: Duration,
}

/// How long a connection may leave an operation unanswered before it counts as gone. A failover, or a NAT or load
/// balancer that dropped it for idleness, can silence one without telling either side.
const IO_TIMEOUT: Duration = Duration::from_secs(10);
/// How long a call from outside this crate waits for one answer of the server's. Longer than [`IO_TIMEOUT`], because a
/// write given up on while it was only slow may still land, and its caller would then repeat it.
const ANSWER_TIMEOUT: Duration = IO_TIMEOUT.saturating_mul(6);
/// How long the ping of an idle connection may take before it and the others that were idle by then are no longer
/// trusted. The call that waits for the ping may be given up on well before [`IO_TIMEOUT`], and each of the others then
/// cost another.
const SLOW_PING: Duration = Duration::from_secs(1);
const WAIT_INITIAL_POLL_INTERVAL: Duration = Duration::from_millis(250);
const WAIT_MAX_POLL_INTERVAL: Duration = Duration::from_secs(2);

/// The `error` stored on a row the resolver reclaims, so the dashboard shows
/// why the occurrence moved back to `queued` without ever reporting a result.
const UNACKNOWLEDGED_CLAIM_ERROR: &str = "dequeue commit was not acknowledged";

/// How long [`Database::requeue_unhandled`] hides a bounced row before the
/// per-bounce jitter. Long enough that a worker missing the handler does not
/// spin reclaiming the same job during a rolling deploy; short enough that
/// the job runs promptly once a worker registering it appears.
const UNHANDLED_REQUEUE_DELAY: Duration = Duration::from_secs(10);

/// The upper bound of the uniform jitter added to each bounce's delay. A fixed
/// delay resynchronizes the fleet: every incapable worker is woken by the same
/// `NOTIFY` when a bounced batch comes due, claims it again in the same
/// instant, and bounces it again — a coordinated burst every cycle in which a
/// capable worker may repeatedly lose the race. Jitter spreads the redelivery
/// so some cycle lands on a worker that can run the job.
const UNHANDLED_REQUEUE_JITTER: Duration = Duration::from_secs(5);

/// The statements that move an attempt to a terminal state, sharing the one
/// rule they must never disagree about: a row whose retention deletes
/// immediately is `DELETE`d rather than `UPDATE`d, and the completion
/// notification fires for exactly the rows that finished, either way.
///
/// Written once here for [`Database::finish_with_guards`],
/// [`Database::abort_stuck_abandoned_batch`], [`abort_unsettled_claim`] and
/// [`Database::fail_unreadable_claims`]. The migrations' `finish_batch`, which
/// finishes most of a worker's jobs, is a second copy to keep in step by hand:
/// applying a change to that rule to only one of the two leaves them silently
/// inconsistent. Each caller, and that function, has a direct test of the delete
/// branch.
///
/// `$candidates` is the CTE chain ending in a `candidate` that yields
/// `(id, ttl_ms)` — already locked, since every caller reads the row it is
/// about to write; `$set` is the `UPDATE`'s SET list; `$tail` is the final
/// `SELECT` over `finished`. The skeleton itself binds no parameter, so each call
/// site keeps its own numbering. The clocks run after the candidate lock is acquired, so waiting for a row lock
/// cannot consume its retention before the terminal state is written.
macro_rules! finish_rows_sql {
    ($candidates:expr, $set:expr, $tail:expr) => {
        concat!(
            "WITH ",
            $candidates,
            r#",
            deleted AS (
                DELETE FROM pgqueue.jobs
                WHERE id IN (SELECT id FROM candidate WHERE ttl_ms = 0)
                RETURNING id, awaited
            ),
            updated AS (
                UPDATE pgqueue.jobs j
                SET "#,
            $set,
            r#",
                    completed_at = clock_timestamp(), touched_at = clock_timestamp(),
                    expires_at = CASE WHEN c.ttl_ms IS NULL THEN NULL
                                      ELSE clock_timestamp() + (c.ttl_ms::float8 * interval '1 millisecond') END
                FROM candidate c
                WHERE j.id = c.id AND c.ttl_ms IS DISTINCT FROM 0
                RETURNING j.id, j.awaited
            ),
            finished AS (
                SELECT id, awaited FROM deleted UNION ALL SELECT id, awaited FROM updated
            )
            "#,
            $tail
        )
    };
}

/// A [`finish_rows_sql!`] tail that returns every finished id and emits one
/// completion notification per awaited row, inside the statement's own
/// transaction. The lateral is a one-row scalar select, so every finished id
/// comes back, awaited or not.
macro_rules! notify_each_finished_sql {
    ($channel:literal, $status:literal) => {
        concat!(
            r#"SELECT finished.id
            FROM finished
            CROSS JOIN LATERAL (
                SELECT CASE WHEN finished.awaited THEN pg_notify("#,
            $channel,
            r#", '{"id":"' || finished.id::text || '","status":""#,
            $status,
            r#""}') END
            ) AS notified"#
        )
    };
}

/// The jobs of one batch enqueue, each with its delay.
pub(crate) type EnqueueBatch = Vec<(JobRequest, Option<Duration>)>;

/// Everything an enqueue refuses before it takes a connection, so the two entry
/// points cannot drift and a keyed publish pays for the walks exactly once.
pub(crate) fn validate_enqueue(job: &JobRequest, delay: Option<Duration>) -> Result<usize, Error> {
    let bytes = job.validate()?;
    if let Some(delay) = delay {
        validate_duration("job delay", delay)?;
    }
    Ok(bytes)
}

/// Everything a lease write refuses before it takes a connection.
fn validate_worker_info(stats: &Value, metadata: Option<&Value>, ttl: Duration) -> Result<(), Error> {
    validate_duration("worker info TTL", ttl)?;
    // Guarded here rather than in the builder alone, because `Consumer::
    // heartbeat` is a public writer of both columns and a document nested
    // past what `serde_json` can read back poisons its own row. Keep every
    // public writer inside the same depth and size envelope as job JSON.
    //
    // A NUL is refused for the same reason `validate_finalization` refuses
    // one: `jsonb` cannot hold it, so the write raises `22P05` — an
    // `Error::Db` indistinguishable from the transient failures a heartbeat
    // loop is built to retry. Spinning on it renews nothing, so every
    // attempt the caller has claimed is reclaimed by the sweeper once the
    // lease expires.
    for (field, value) in [("worker stats", Some(stats)), ("worker metadata", metadata)] {
        if let Some(value) = value {
            validate_json_document(field, value).map_err(Error::Config)?;
        }
    }
    Ok(())
}

/// A lease upsert returns no row only when its id is another queue's lease, which it must not take over.
fn worker_info_written(worker_id: Uuid, written: Option<Uuid>) -> Result<(), Error> {
    match written {
        Some(_) => Ok(()),
        None => Err(Error::Config(format!("worker id {worker_id} already belongs to a different queue"))),
    }
}

const WAITER_LOCK_TIMEOUT: Duration = Duration::from_secs(1);

/// A caller can drop a long wait just as easily as an untimed one. Use the same short server
/// lock timeout for both until the caller's own remaining time is shorter. Only a refusal at
/// that final deadline ends the wait.
fn waiter_lock_deadline(
    deadline: Option<tokio::time::Instant>,
    waiter_timeout: Duration,
) -> Option<tokio::time::Instant> {
    deadline.filter(|at| at.saturating_duration_since(tokio::time::Instant::now()) <= waiter_timeout)
}

/// Bounds every lock wait in `transaction` by `limit`, and returns the session's own `lock_timeout` that the bound
/// replaced: `None` when that was shorter, and stays in force. This tells the caller whether a refused lock (`55P03`)
/// ran into its own limit or into the session's.
///
/// Transaction-local, so the session's setting is back at commit or rollback; and only ever set on a transaction of
/// the queue's own, never a caller's.
async fn limit_transaction_lock_wait(
    transaction: &mut sqlx::PgTransaction<'_>,
    limit: Duration,
) -> Result<Option<String>, sqlx::Error> {
    // PostgreSQL reads zero as "wait forever". Give even an exhausted scheduler a nonzero bound.
    let lock_timeout = format!("{}ms", duration_to_ms(limit).clamp(1, i64::from(i32::MAX)));
    let replaced = sqlx::query_as::<_, (String, String)>(
        "WITH setting AS MATERIALIZED (SELECT current_setting('lock_timeout') AS configured)
         SELECT configured, set_config('lock_timeout', $1, true)
         FROM setting
         WHERE configured::interval = interval '0' OR configured::interval > $1::interval",
    )
    .bind(lock_timeout)
    .fetch_optional(&mut **transaction)
    .await?;
    Ok(replaced.map(|(configured, _)| configured))
}

/// Whether `error` is PostgreSQL refusing a lock wait that outlasted `lock_timeout`.
pub(crate) fn is_lock_refusal(error: &Error) -> bool {
    matches!(error, Error::Db(sqlx::Error::Database(error)) if error.code().as_deref() == Some(LOCK_NOT_AVAILABLE))
}

/// Whether `error` is PostgreSQL (or a proxy such as PgBouncer) ending the session rather than refusing a statement.
fn is_session_fatal(error: &sqlx::Error) -> bool {
    matches!(
        error,
        sqlx::Error::Database(error)
            if error
                .try_downcast_ref::<PgDatabaseError>()
                .is_some_and(|error| matches!(error.severity(), PgSeverity::Fatal | PgSeverity::Panic))
    )
}

/// Whether `error` is the server refusing a statement while keeping the session alive.
fn is_statement_refusal(error: &sqlx::Error) -> bool {
    matches!(error, sqlx::Error::Database(_)) && !is_session_fatal(error)
}

/// Whether a write that failed with `error` may have been made all the same, because the reply that tells never came.
pub(crate) fn leaves_in_doubt(error: &Error) -> bool {
    match error {
        // PostgreSQL refuses a statement with an `ERROR`. A `FATAL` ends the session, and PgBouncer sends one of its
        // own when it loses a server connection, whatever became of the statement there.
        Error::Db(error @ sqlx::Error::Database(_)) => is_session_fatal(error),
        Error::Db(sqlx::Error::PoolTimedOut | sqlx::Error::PoolClosed) | Error::Config(_) => false,
        _ => true,
    }
}

/// The deadline a worker holds one of its writes to, and what it reports for a write that reached it.
///
/// Abandoning a write at its deadline frees the worker's loop, not the write's connection: the statement stays queued
/// on the server, and sqlx pings a connection before pooling it again, so the ping waits for whatever the statement
/// waits for. For a write held up by a row lock that is the lock holder's whole lifetime — an operator's `SELECT ...
/// FOR UPDATE` left open, say — and the worker's loops that retry a write (finalization, the lease heartbeat) parked
/// one more pooled connection per retry, until the pool, and with it every other loop of the worker, was gone. Run
/// under a `WriteDeadline` by [`bounded_write`], a write's lock waits end on the server at the same moment, and a wait
/// ended there is reported as the deadline the worker reports itself, so which side gave up first makes no difference.
#[derive(Clone, Copy)]
pub(crate) struct WriteDeadline {
    pub(crate) at: tokio::time::Instant,
    pub(crate) exceeded: &'static str,
}

/// Custom consumers control their own lock waits. Workers use fixed bounds for the first try
/// and the remaining operation deadline for retries and shutdown.
///
/// A try that follows one whose reply never came is `in_doubt`; see [`Database::recorded_before`].
#[derive(Clone, Copy)]
pub(crate) enum FinalizeMode {
    Consumer {
        in_doubt: bool,
    },
    First {
        hurried: bool,
    },
    /// `stopping` is as in [`FinalizeMode::own_bound`]. A finish that may still go out in a batch, which waits for no
    /// row, is `batched`; see `worker::finish_worker_validated`.
    Bounded {
        deadline: WriteDeadline,
        lock_limit: Duration,
        stopping: bool,
        batched: bool,
        hurried: bool,
        in_doubt: bool,
    },
}

impl FinalizeMode {
    /// The bound a guarded statement puts on itself: `true` for [`first_write_lock_bound!`], `false` for
    /// [`stopping_commit_bound!`], and `None` for neither.
    fn own_bound(self) -> Option<bool> {
        match self {
            Self::First { .. } => Some(true),
            Self::Bounded { stopping: true, .. } => Some(false),
            Self::Consumer { .. } | Self::Bounded { .. } => None,
        }
    }

    /// This mode for a write that an earlier one, whose reply never came, may have made already.
    pub(crate) fn doubted(mut self) -> Self {
        if let Self::Bounded { in_doubt, .. } = &mut self {
            *in_doubt = true;
        }
        self
    }

    /// Whether an earlier write, whose reply never came, may have been made already.
    fn in_doubt(self) -> bool {
        matches!(self, Self::Consumer { in_doubt: true } | Self::Bounded { in_doubt: true, .. })
    }

    /// Whether the worker will soon give up on the outcome, since it is stopping or a burst.
    fn hurried(self) -> bool {
        matches!(self, Self::First { hurried: true } | Self::Bounded { hurried: true, .. })
    }

    /// When a read that follows a refused write has to end, if the write was bounded at all. Not after `lock_limit`,
    /// which bounds only waits on the server: with hundreds of attempts, a few milliseconds were not enough to be given
    /// a connection.
    pub(crate) fn read_deadline(self) -> Option<tokio::time::Instant> {
        match self {
            Self::Bounded { deadline, .. } => Some(deadline.at),
            Self::Consumer { .. } | Self::First { .. } => None,
        }
    }
}

/// What a worker reports for a lease write that reached its deadline, on either side.
pub(crate) const LEASE_WRITE_DEADLINE_EXCEEDED: &str = "worker lease heartbeat exceeded its deadline";

/// What [`Database::stop_worker_intake`] reports when the server ends its lock wait at the deadline.
const INTAKE_CLOSE_DEADLINE_EXCEEDED: &str = "closing the worker's intake exceeded its deadline";

/// The connection a worker's heartbeat loop renews its lease on, held outside its queue's pool; see
/// [`Database::renew_worker_lease`].
#[derive(Default)]
pub(crate) struct LeaseConnection {
    connection: Option<PgConnection>,
    /// When `connection` was opened, so [`Database::renew_worker_lease`] retires it at [`lease_connection_lifetime`].
    opened_at: Option<tokio::time::Instant>,
    /// Set while a heartbeat writes on `connection`. Still set when the next one starts, the last was dropped with its
    /// future mid-write, which leaves the connection in a state nothing knows, so it is not used again.
    writing: bool,
    /// Whether the last heartbeat went to the pool because this connection could not be opened or its write was
    /// refused, so that a run of them is warned about once rather than once per heartbeat.
    refused: bool,
}

impl LeaseConnection {
    /// Records a heartbeat that landed on this connection.
    fn used(&mut self, queue: &str, worker_id: Uuid) {
        if std::mem::take(&mut self.refused) {
            tracing::info!(
                queue, worker.id = %worker_id,
                "worker lease connection works again; heartbeats no longer go through the pool"
            );
        }
    }

    /// The server process behind the connection the next heartbeat would write on, if one is open.
    #[cfg(feature = "_test")]
    pub(crate) async fn backend_pid(&mut self) -> Option<i32> {
        let connection = self.connection.as_mut()?;
        sqlx::query_scalar::<_, i32>("SELECT pg_backend_pid()").fetch_one(connection).await.ok()
    }

    fn discard(&mut self) {
        self.opened_at = None;
        if let Some(connection) = self.connection.take() {
            close_lease_connection(connection);
        }
    }

    fn refused(&mut self, queue: &str, worker_id: Uuid, error: &Error) {
        if std::mem::replace(&mut self.refused, true) {
            tracing::debug!(queue, worker.id = %worker_id, %error, "worker lease connection still refused");
        } else {
            tracing::warn!(
                queue, worker.id = %worker_id, %error,
                "worker lease connection could not be used; heartbeats go through the pool until one can"
            );
        }
    }
}

impl Drop for LeaseConnection {
    fn drop(&mut self) {
        self.discard();
    }
}

/// The longest a lease connection is kept when the pool sets no `max_lifetime` of its own: sqlx's default for it.
const LEASE_CONNECTION_MAX_LIFETIME: Duration = Duration::from_secs(30 * 60);

/// How long [`Database::renew_worker_lease`] keeps one lease connection: the pool's own `max_lifetime`, within
/// [`LEASE_CONNECTION_MAX_LIFETIME`].
///
/// The lease asserts that this worker can still work its attempts, but its connection is not the one the work uses.
/// Kept for good, it went on renewing the lease of a worker whose pool could no longer connect — a host that refuses
/// new flows but keeps established ones, as exhausted conntrack or SNAT tables and some firewall changes do — once the
/// pool had retired its own connections at their lifetime. Dequeues, finalizations and abort polls all failed, and the
/// sweeper, which leaves a live lease's attempts alone, never recovered them. Retired as the pool retires its own, the
/// lease connection meets the same refusal when it is reopened, the heartbeat falls back to the pool, which fails it
/// too, and the lease lapses for the sweeper to act on.
fn lease_connection_lifetime(pool: &PgPool) -> Duration {
    pool.options()
        .get_max_lifetime()
        .map_or(LEASE_CONNECTION_MAX_LIFETIME, |lifetime| lifetime.min(LEASE_CONNECTION_MAX_LIFETIME))
}

/// How long a discarded lease connection is given to close gracefully.
const LEASE_CLOSE_TIMEOUT: Duration = Duration::from_secs(1);

/// Closes a lease connection without awaiting it: gracefully, with a runtime to hand, within [`LEASE_CLOSE_TIMEOUT`] —
/// on a connection that stopped answering, even the `Terminate` it sends can stall once the socket's buffer is full —
/// and otherwise by dropping it, which closes its socket just the same.
fn close_lease_connection(connection: PgConnection) {
    if let Ok(runtime) = tokio::runtime::Handle::try_current() {
        runtime.spawn(async move {
            let _ = tokio::time::timeout(LEASE_CLOSE_TIMEOUT, connection.close()).await;
        });
    }
}

type LeaseUpsert<'a> = sqlx::query::QueryAs<'a, Postgres, (Uuid, Option<i64>), sqlx::postgres::PgArguments>;

async fn upsert_lease(connection: &mut PgConnection, query: LeaseUpsert<'_>) -> Result<Option<Uuid>, sqlx::Error> {
    let Some((worker_id, refresh_ttl)) = query.fetch_optional(&mut *connection).await? else {
        return Ok(None);
    };
    if let Some(ttl) = refresh_ttl {
        sqlx::query(
            "UPDATE pgqueue.workers SET heartbeat_at = clock_timestamp(),
                 expires_at = clock_timestamp() + ($2::float8 * interval '1 millisecond')
             WHERE id = $1",
        )
        .bind(worker_id)
        .bind(ttl)
        .execute(connection)
        .await?;
    }
    Ok(Some(worker_id))
}

/// The lease upsert on a connection its caller keeps out of the pool until the write comes back.
async fn write_lease_on(
    connection: &mut PgConnection,
    deadline: WriteDeadline,
    query: LeaseUpsert<'_>,
) -> Result<Option<Uuid>, Error> {
    if deadline.at <= tokio::time::Instant::now() {
        return Err(Error::WorkerTask(deadline.exceeded));
    }
    let transaction = connection.begin_with(BEGIN_BOUNDED_TRANSACTION_SQL.as_str()).await?;
    bounded_write_in(transaction, deadline, None, async move |conn| upsert_lease(conn, query).await).await.0
}

/// Runs `write` as the one statement of a transaction on `connection` whose lock waits end on the server at
/// `deadline`. A dynamic deadline requires a separate statement to set the remaining lock timeout.
/// The worker's first try can set its fixed bound in the same round trip as BEGIN.
async fn bounded_write<T>(
    connection: &mut PoolConnectionGuard,
    deadline: WriteDeadline,
    lock_limit: Option<Duration>,
    write: impl AsyncFnOnce(&mut PgConnection) -> Result<T, sqlx::Error>,
) -> Result<T, Error> {
    if deadline.at <= tokio::time::Instant::now() {
        connection.disarm();
        return Err(Error::WorkerTask(deadline.exceeded));
    }
    let transaction = connection.begin_transaction().await?;
    let (written, reusable) = bounded_write_in(transaction.into_inner(), deadline, lock_limit, write).await;
    if reusable {
        connection.disarm();
    }
    written
}

/// [`bounded_write`] in a transaction its caller began itself, for a connection it keeps out of the pool by other
/// means. Returns whether the connection committed or cleanly rolled back and may be reused.
async fn bounded_write_in<T>(
    mut transaction: Transaction<'_, Postgres>,
    deadline: WriteDeadline,
    lock_limit: Option<Duration>,
    write: impl AsyncFnOnce(&mut PgConnection) -> Result<T, sqlx::Error>,
) -> (Result<T, Error>, bool) {
    let exceeded = || Error::WorkerTask(deadline.exceeded);
    // The share limits time waiting on the server, not scheduling time on the client.
    let remaining = deadline.at.saturating_duration_since(tokio::time::Instant::now());
    if remaining.is_zero() {
        return (Err(exceeded()), transaction.rollback().await.is_ok());
    }
    let wait = remaining.min(lock_limit.unwrap_or(Duration::MAX));
    let bounded = match limit_transaction_lock_wait(&mut transaction, wait).await {
        Ok(replaced) => replaced.is_some(),
        Err(error) => return (Err(error.into()), false),
    };
    match write(&mut transaction).await {
        Ok(written) => match transaction.commit().await {
            Ok(()) => (Ok(written), true),
            Err(error) => (Err(Error::from(error)), false),
        },
        Err(error) => {
            // When the server answered with a statement refusal (e.g. `55P03` lock timeout or a failing trigger), roll
            // back so a healthy connection returns to the pool instead of reconnecting.
            let reusable = is_statement_refusal(&error) && transaction.rollback().await.is_ok();
            let error = Error::from(error);
            // Under the bound, a refused lock is the deadline reached on the server rather than on the client.
            let error = if bounded && is_lock_refusal(&error) { exceeded() } else { error };
            (Err(error), reusable)
        }
    }
}

#[cfg(test)]
mod lock_wait_bound_tests {
    use super::*;
    use crate::Queue;

    fn keyed_job() -> JobRequest {
        let mut job = JobRequest::new("keyed", serde_json::json!({}));
        job.dedupe_key = Some("held".into());
        job
    }

    #[sqlx::test(migrations = "./migrations")]
    async fn test_lock_wait_bounds_for_recovery_enqueue_operator_actions_and_shutdown(pool: PgPool) {
        // 1. Claim recovery only defers the locked attempt it still owns.
        let queue = Queue::builder("postgres://unused").pool(pool.clone()).name("recovery").connect().await.unwrap();
        let context = queue.database().recovery_context();
        let worker = Uuid::now_v7();
        let mut claims = Vec::new();
        for owner in [worker, worker, Uuid::now_v7()] {
            let (id, started_at) = sqlx::query_as::<_, (Uuid, jiff_sqlx::Timestamp)>(
                "INSERT INTO pgqueue.jobs (queue, name, status, attempts, worker_id, started_at)
                 VALUES ($1, 'locked', 'running', 1, $2, now()) RETURNING id, started_at",
            )
            .bind(queue.name())
            .bind(owner)
            .fetch_one(&pool)
            .await
            .unwrap();
            claims.push(DatabaseUnacknowledgedClaim { id, attempts: 1, started_at: Some(started_at.to_jiff()) });
        }
        let id = claims[0].id;
        sqlx::query("UPDATE pgqueue.jobs SET started_at = started_at + interval '1 second' WHERE id = $1")
            .bind(claims[1].id)
            .execute(&pool)
            .await
            .unwrap();
        let mut holder = pool.begin().await.unwrap();
        sqlx::query("SELECT id FROM pgqueue.jobs WHERE queue = $1 FOR UPDATE")
            .bind(queue.name())
            .execute(&mut *holder)
            .await
            .unwrap();
        for _ in 0..2 {
            let resolved = requeue_unacknowledged_claims(&context, worker, &mut claims, true, false, &mut None).await;
            assert_eq!(resolved.unwrap(), Some(0));
            assert_eq!(claims.len(), 1);
            assert_eq!(claims[0].id, id);
        }
        holder.rollback().await.unwrap();

        // 2. Claim recovery preserves a shorter session advisory lock_timeout.
        let mut short_ctx = queue.database().recovery_context();
        let worker_id = Uuid::now_v7();
        let mut holder = pool.begin().await.unwrap();
        sqlx::query("SELECT pg_advisory_xact_lock_shared($1, hashtext($2))")
            .bind(short_ctx.claim_lock_key)
            .bind(worker_id.to_string())
            .execute(&mut *holder)
            .await
            .unwrap();
        let options =
            pool.connect_options().as_ref().clone().options([("lock_timeout", "20ms"), ("statement_timeout", "180ms")]);
        short_ctx.pool = PgPoolOptions::new().max_connections(1).connect_with(options).await.unwrap();
        let mut short_claims = vec![DatabaseUnacknowledgedClaim { id: Uuid::now_v7(), attempts: 1, started_at: None }];
        assert_eq!(
            requeue_unacknowledged_claims(&short_ctx, worker_id, &mut short_claims, false, false, &mut None)
                .await
                .unwrap(),
            None
        );
        assert_eq!(short_claims.len(), 1);
        holder.rollback().await.unwrap();
        short_ctx.pool.close().await;

        // 3. Keyed enqueue refused its lock at the deadline reports WaitTimeout (and passed deadlines skip the lock).
        let enqueue_q =
            Queue::builder("postgres://unused").pool(pool.clone()).name("enq-bound").connect().await.unwrap();
        let mut holder = pool.begin().await.unwrap();
        enqueue_q.database().enqueue_raw_delayed_in_result(&mut holder, keyed_job(), None).await.unwrap();
        let deadline = tokio::time::Instant::now() + Duration::from_millis(75);
        let refused = tokio::time::timeout(
            Duration::from_secs(10),
            enqueue_q.database().enqueue_raw_delayed_with_id(keyed_job(), None, true, Some(deadline), None),
        )
        .await
        .expect("nothing on the server ended the lock wait at the deadline");
        assert!(matches!(refused, Err(Error::WaitTimeout)), "the refusal must read as the deadline");
        let late = tokio::time::timeout(
            Duration::from_secs(10),
            enqueue_q.database().enqueue_raw_delayed_with_id(keyed_job(), None, true, Some(deadline), None),
        )
        .await
        .expect("a passed deadline waited for the lock");
        assert!(matches!(late, Err(Error::WaitTimeout)), "a passed deadline must not wait for the lock");
        holder.rollback().await.unwrap();

        // 4. Operator abort and retry refused their locks at the deadline change nothing.
        let op_q = Queue::builder("postgres://unused").pool(pool.clone()).name("op-bound").connect().await.unwrap();
        let database = op_q.database();
        let Ok(DatabaseEnqueueResult::Inserted(job)) = database.enqueue_raw_delayed_result(keyed_job(), None).await
        else {
            panic!("the job was not enqueued");
        };
        let mut holder = pool.begin().await.unwrap();
        sqlx::query("SELECT id FROM pgqueue.jobs WHERE id = $1 FOR UPDATE")
            .bind(job)
            .execute(&mut *holder)
            .await
            .unwrap();
        let deadline = tokio::time::Instant::now() + Duration::from_millis(75);
        let refused =
            tokio::time::timeout(Duration::from_secs(10), database.abort_within(job, "operator", Some(deadline)))
                .await
                .expect("nothing on the server ended the abort's lock wait at the deadline");
        assert!(refused.is_err_and(|error| is_lock_refusal(&error)), "the abort must be refused the row lock");
        let late =
            tokio::time::timeout(Duration::from_secs(10), database.abort_within(job, "operator", Some(deadline)))
                .await
                .expect("an abort past its deadline waited for the lock");
        assert!(matches!(late, Err(Error::WaitTimeout)), "a passed deadline must not wait for the lock");
        holder.rollback().await.unwrap();
        assert_eq!(database.job(job).await.unwrap().unwrap().status, JobStatus::Queued, "a refused abort landed");

        assert!(database.abort(job, "operator").await.unwrap(), "the retried job has to be terminal");
        let mut holder = pool.begin().await.unwrap();
        database.enqueue_raw_delayed_in_result(&mut holder, keyed_job(), None).await.unwrap();
        let deadline = tokio::time::Instant::now() + Duration::from_millis(75);
        let refused = tokio::time::timeout(
            Duration::from_secs(10),
            database.retry_job_occurrence_within(job, "operator", Some(deadline)),
        )
        .await
        .expect("nothing on the server ended the retry's lock wait at the deadline");
        assert!(refused.is_err_and(|error| is_lock_refusal(&error)), "the retry must be refused the key's lock");
        let late = tokio::time::timeout(
            Duration::from_secs(10),
            database.retry_job_occurrence_within(job, "operator", Some(deadline)),
        )
        .await
        .expect("a retry past its deadline waited for the lock");
        assert!(matches!(late, Err(Error::WaitTimeout)), "a passed deadline must not wait for the lock");
        holder.rollback().await.unwrap();
        assert_eq!(database.job(job).await.unwrap().unwrap().retried_at, None, "a refused retry marked its source");
        let rows = sqlx::query_scalar::<_, i64>("SELECT count(*) FROM pgqueue.jobs WHERE queue = $1")
            .bind(op_q.name())
            .fetch_one(&pool)
            .await
            .unwrap();
        assert_eq!(rows, 1, "a refused retry created its occurrence");

        // 5. Shutdown reuses a busy session when new connections are refused.
        let options = pool.connect_options().as_ref().clone();
        let shared = PgPoolOptions::new().max_connections(2).connect_with(options.clone()).await.unwrap();
        let sd_q = Queue::builder("postgres://unused").pool(shared.clone()).name("sd-reuse").connect().await.unwrap();
        let sd_db = sd_q.database();
        let id = Uuid::now_v7();
        let stats = serde_json::json!({});
        sd_db.write_worker_info(id, stats.clone(), None, Duration::from_secs(60), LeaseIntake::Open).await.unwrap();

        let held = shared.acquire().await.unwrap();
        shared.acquire().await.unwrap().close().await.unwrap();
        shared.set_connect_options(options.database(&format!("absent_{id}")));
        let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
        let mut close = std::pin::pin!(sd_db.stop_worker_intake(id, deadline));
        assert!(tokio::time::timeout(Duration::from_millis(30), &mut close).await.is_err());
        drop(held);
        tokio::time::timeout_at(deadline, close).await.unwrap().unwrap();

        let held = tokio::time::timeout_at(deadline, async {
            loop {
                if let Some(idle) = shared.try_acquire() {
                    break idle;
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        let mut expire = std::pin::pin!(sd_db.write_worker_lease_within(
            id,
            stats,
            None,
            Duration::ZERO,
            LeaseIntake::Closed,
            Duration::from_secs(1),
        ));
        assert!(tokio::time::timeout(Duration::from_millis(30), &mut expire).await.is_err());
        drop(held);
        tokio::time::timeout(Duration::from_secs(5), expire).await.unwrap().unwrap();

        let retired = sqlx::query_scalar::<_, bool>(
            "SELECT NOT accepting AND expires_at <= now() FROM pgqueue.workers WHERE id = $1",
        )
        .bind(id)
        .fetch_one(&pool)
        .await
        .unwrap();
        assert!(retired);
        shared.close().await;
    }

    /// The occurrence a cron's cursor was computed for is the first one it can miss, however much later the row is
    /// written. Counted from the write, a run due in between could fail with nothing reported overdue.
    #[sqlx::test(migrations = "./migrations")]
    async fn test_a_cron_counts_from_the_time_its_cursor_was_computed_for(pool: PgPool) {
        let queue = Queue::builder("postgres://unused").pool(pool.clone()).connect().await.unwrap();
        let read = queue.database().now().await.unwrap() - SignedDuration::from_hours(3);
        for (revision, expression) in [(1, "0 * * * *"), (2, "30 * * * *")] {
            let entry = JobCronEntry::with_options(
                expression,
                JobRequest::new("counted", serde_json::json!({})),
                crate::CronOptions { revision, misfire: CronMisfirePolicy::FireOnce },
            )
            .unwrap();
            let mut connection = queue.database().acquire().await.unwrap();
            queue.database().reconcile_cron(&mut connection, &entry, read, Duration::from_secs(2)).await.unwrap();
            let cron = queue.cron_schedules().await.unwrap().remove(0);
            assert_eq!(cron.next_run_at, entry.next_occurrence(read).unwrap());
            assert_eq!(cron.next_success_due_at, cron.next_run_at, "{expression}");
        }
    }

    #[sqlx::test(migrations = "./migrations")]
    async fn test_burst_schedule_cron_bounds_schedule_row_and_dedupe_lock_waits(pool: PgPool) {
        let queue = Queue::builder("postgres://unused").pool(pool.clone()).connect().await.unwrap();
        let database = queue.database();
        let now = database.now().await.unwrap();
        // Hourly schedule anchored 30 minutes behind the DB clock so `current < successor` has ~30 minutes of slack
        // and cannot flake when a wall-clock minute rolls over mid-test.
        let half_hour_ago = now - SignedDuration::from_mins(30);
        let minute = half_hour_ago.to_zoned_datetime(jiff::tz::TimeZone::UTC).minute();
        let expression = format!("{minute} * * * *");
        let mut template = JobRequest::new("burst-cron", serde_json::json!({}));
        template.dedupe_key = Some("burst-cron-key".into());
        let entry = JobCronEntry::with_options(
            &expression,
            template,
            crate::CronOptions { revision: 1, misfire: CronMisfirePolicy::FireOnce },
        )
        .unwrap();
        let mut connection = database.acquire().await.unwrap();
        database.reconcile_cron(&mut connection, &entry, now, Duration::from_secs(2)).await.unwrap();
        drop(connection);
        assert_eq!(
            database.matching_crons(std::slice::from_ref(&entry)).await.unwrap(),
            std::slice::from_ref(&entry.dedupe_key)
        );
        let due_at = half_hour_ago - SignedDuration::from_hours(1);
        sqlx::query("UPDATE pgqueue.cron_schedules SET next_run_at = $3 WHERE queue = $1 AND dedupe_key = $2")
            .bind(queue.name())
            .bind(&entry.dedupe_key)
            .bind(due_at.to_sqlx())
            .execute(&pool)
            .await
            .unwrap();

        // Whichever lock is held, the server ends the wait for it, and the cron is left for later.
        let strict_options = pool.connect_options().as_ref().clone().options([("lock_timeout", "100ms")]);
        let strict_pool = PgPoolOptions::new().max_connections(1).connect_with(strict_options).await.unwrap();
        let strict_queue = Queue::builder("postgres://unused").pool(strict_pool).connect().await.unwrap();
        let assert_contended = async |held: &str| {
            for (database, lock_wait) in [
                (database, Duration::from_millis(200)),
                (strict_queue.database(), Duration::from_secs(60)),
            ] {
                let pass_ends = tokio::time::Instant::now() + Duration::from_secs(10);
                let connection = database.acquire().await.unwrap();
                let refused = database.schedule_cron(connection, &entry, Some(now), lock_wait, pass_ends);
                let refused = tokio::time::timeout_at(pass_ends, refused).await;
                let refused = refused.unwrap_or_else(|_| panic!("nothing on the server ended the wait for the {held}"));
                assert!(matches!(refused, Ok(DatabaseCronScheduleResult::Contended)), "{held}");
            }
        };

        // Exclusive table lock on `pgqueue.cron_schedules`, which even the initial read waits for.
        let mut schedules_table_holder = pool.begin().await.unwrap();
        sqlx::query("LOCK TABLE pgqueue.cron_schedules IN ACCESS EXCLUSIVE MODE")
            .execute(&mut *schedules_table_holder)
            .await
            .unwrap();
        assert_contended("schedules table").await;
        schedules_table_holder.rollback().await.unwrap();

        // Schedule row locked `FOR UPDATE`.
        let mut row_holder = pool.begin().await.unwrap();
        sqlx::query("SELECT 1 FROM pgqueue.cron_schedules WHERE queue = $1 AND dedupe_key = $2 FOR UPDATE")
            .bind(queue.name())
            .bind(&entry.dedupe_key)
            .execute(&mut *row_holder)
            .await
            .unwrap();
        assert_contended("schedule row").await;
        row_holder.rollback().await.unwrap();

        // Dedupe key advisory lock held.
        let mut key_holder = pool.begin().await.unwrap();
        let mut keyed = JobRequest::new("burst-cron", serde_json::json!({}));
        keyed.dedupe_key = Some(entry.dedupe_key.clone());
        database.enqueue_raw_delayed_in_result(&mut key_holder, keyed, None).await.unwrap();
        assert_contended("dedupe key").await;
        key_holder.rollback().await.unwrap();

        // Foreign writer holding an uncommitted unique-index conflict on `pgqueue.jobs` without taking the advisory
        // lock, which the transactional `INSERT` waits for.
        let mut insert_holder = pool.begin().await.unwrap();
        sqlx::query(
            "INSERT INTO pgqueue.jobs (queue, name, dedupe_key, status, kind)
             VALUES ($1, 'burst-cron', $2, 'queued', 'cron')",
        )
        .bind(queue.name())
        .bind(&entry.dedupe_key)
        .execute(&mut *insert_holder)
        .await
        .unwrap();
        assert_contended("conflicting job").await;
        insert_holder.rollback().await.unwrap();

        // Exclusive table lock on `pgqueue.jobs`, which `live_dedupe_holder` waits for as the first query in the
        // transaction to touch that table.
        let mut table_holder = pool.begin().await.unwrap();
        sqlx::query("LOCK TABLE pgqueue.jobs IN ACCESS EXCLUSIVE MODE").execute(&mut *table_holder).await.unwrap();
        assert_contended("jobs table").await;
        table_holder.rollback().await.unwrap();

        // The publication's own commit waits for the cluster-wide notification lock under the same limit. A deferred
        // trigger refuses the commit the way PostgreSQL does, without holding that lock against the other tests.
        sqlx::raw_sql(
            "CREATE FUNCTION refuse_commit() RETURNS trigger LANGUAGE plpgsql AS $$
             BEGIN RAISE EXCEPTION 'canceling statement due to lock timeout' USING ERRCODE = '55P03'; END $$;
             CREATE CONSTRAINT TRIGGER refuse_commit AFTER INSERT ON pgqueue.jobs
             DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION refuse_commit()",
        )
        .execute(&pool)
        .await
        .unwrap();
        for through in [Some(now), None] {
            let pass_ends = tokio::time::Instant::now() + Duration::from_secs(10);
            let connection = database.acquire().await.unwrap();
            let refused =
                database.schedule_cron(connection, &entry, through, Duration::from_millis(100), pass_ends).await;
            assert!(matches!(refused, Ok(DatabaseCronScheduleResult::Contended)), "refused commit");
        }
    }
}

/// Guards a claimed notify-throttle slot so deduplicated, failed, or cancelled enqueues
/// release it via CAS unless a later enqueue already advanced the window.
pub(crate) struct WakeupGuard<'a> {
    database: &'a Database,
    notify: bool,
    taken: Option<(u64, u64)>,
}

impl WakeupGuard<'_> {
    pub(crate) fn commit(mut self) {
        self.taken = None;
    }
}

impl Drop for WakeupGuard<'_> {
    fn drop(&mut self) {
        if let Some((previous, taken)) = self.taken {
            let _ =
                self.database.last_notify_ms.compare_exchange(taken, previous, Ordering::Relaxed, Ordering::Relaxed);
        }
    }
}

impl Database {
    pub(crate) async fn connect(options: DatabaseConnectOptions) -> Result<Self, Error> {
        validate_queue_name(&options.name)?;
        if options.priorities.0 > options.priorities.1 {
            return Err(Error::Config("queue priority range must have low <= high".into()));
        }
        // Non-zero: a zero grace collapses the whole recovery cushion this knob
        // exists to size. `job_is_stuck` reduces to "the lease is not in the
        // future", leases are purged at `now()`, and the two-phase cooperative
        // abort window closes in the same pass that opened it — so a worker that
        // misses one heartbeat has its still-running attempts reclaimed at once.
        validate_nonzero_duration("sweep grace", options.sweep_grace)?;
        validate_nonzero_duration("migration lock timeout", options.migration_lock_timeout)?;
        // Zero means "no throttle" rather than "a zero-length window", which
        // would be the same thing spelled as a special case of the CAS below.
        let notify_throttle = options.notify_throttle.filter(|window| !window.is_zero());
        if let Some(window) = notify_throttle {
            validate_duration("notify throttle", window)?;
        }
        if !matches!(
            duration_to_ms_checked(options.migration_lock_timeout),
            Some(milliseconds) if milliseconds <= i64::from(i32::MAX)
        ) {
            return Err(Error::Config("migration lock timeout must fit PostgreSQL's integer milliseconds".into()));
        }
        if options.sweep_batch_size == 0 {
            return Err(Error::Config("sweep batch size must be greater than zero".into()));
        }
        if options.pool.is_none() {
            if options.max_connections == 0 {
                return Err(Error::Config("queue max_connections must be greater than zero".into()));
            }
            if options.min_connections > options.max_connections {
                return Err(Error::Config("queue min_connections must not exceed max_connections".into()));
            }
        }

        let pool = match options.pool {
            Some(pool) => pool,
            None => {
                // PgBouncer refuses a connection over this startup parameter, which sqlx sends by default for the sake
                // of PostgreSQL versions before 12.
                let connect_options = options.url.parse::<PgConnectOptions>()?.extra_float_digits(None);
                // When the latest ping that went unanswered for `SLOW_PING` was sent.
                let silent_since = std::sync::Arc::new(std::sync::Mutex::new(None::<Instant>));
                PgPoolOptions::new()
                    .min_connections(options.min_connections)
                    .max_connections(options.max_connections)
                    // SQLx tests an idle connection with nothing but the whole `acquire_timeout` to bound the test.
                    // After a failover, each of the pool's idle connections cost whoever was handed it half a minute,
                    // and a worker claimed nothing until it had been through them all.
                    .test_before_acquire(false)
                    .before_acquire(move |connection, idle| {
                        let silent_since = std::sync::Arc::clone(&silent_since);
                        Box::pin(async move {
                            let pinged_at = Instant::now();
                            let locked = || silent_since.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
                            // What silenced one connection most likely silenced the others that were idle by then.
                            // They are replaced at once, which costs a sound one no more than a new connection.
                            if pinged_at.checked_sub(idle.idle_for) < *locked() {
                                return Ok(false);
                            }
                            let mut ping = std::pin::pin!(answer_within(IO_TIMEOUT, connection.ping()));
                            let answered = match tokio::time::timeout(SLOW_PING, &mut ping).await {
                                Ok(answered) => answered,
                                Err(_) => {
                                    {
                                        let mut silent_since = locked();
                                        *silent_since = (*silent_since).max(Some(pinged_at));
                                    }
                                    ping.await
                                }
                            };
                            match answered {
                                Ok(()) => return Ok(true),
                                Err(sqlx::Error::Io(error)) if error.kind() == std::io::ErrorKind::TimedOut => {
                                    tracing::warn!("an idle database connection stopped answering; replacing it");
                                }
                                // Closed by the server, as a restart does. SQLx reports that at the same level.
                                Err(error) => tracing::info!(%error, "an idle database connection was closed"),
                            }
                            Ok(false)
                        })
                    })
                    // SQLx takes a connection back once it answers a ping, and waits for that without a limit. After a
                    // failover, those of queries that an application gave up on kept their places in the pool, until
                    // none was left for the queue. The limit is no shorter, because the server goes on with such a
                    // query even if its connection is closed, and those could use up its `max_connections`.
                    .after_release(|connection, _| {
                        Box::pin(async move {
                            if HAS_RELEASE_LIMIT.try_with(|()| ()).is_ok() {
                                return Ok(true);
                            }
                            answer_within(ANSWER_TIMEOUT, connection.ping()).await.map(|()| true)
                        })
                    })
                    .connect_with(connect_options)
                    .await?
            }
        };

        let mut connection = acquire_guarded(&pool, None).await?;
        let server = sqlx::query_as::<_, DatabaseServer>(
            "SELECT current_setting('server_version_num')::int AS version, current_database() AS database,
                    current_setting('default_transaction_isolation') AS isolation,
                    current_setting('max_locks_per_transaction')::bigint AS max_locks_per_transaction,
                    current_setting('max_connections')::bigint AS max_connections",
        );
        let server = answer_within(ANSWER_TIMEOUT, server.fetch_one(connection.connection())).await?;
        connection.disarm();
        drop(connection);
        if server.version < 180_000 {
            return Err(Error::Config(format!(
                "pgqueue requires PostgreSQL 18+; server_version_num = {}",
                server.version
            )));
        }
        // Checked here for the same reason the version is: it is a property of
        // the server this queue is about to run against, and finding out later
        // costs far more than finding out now.
        //
        // The claim's `FOR UPDATE ... SKIP LOCKED` relies on READ COMMITTED's
        // EvalPlanQual re-check. `SKIP LOCKED` skips a row another transaction
        // currently *holds*; a row one already committed is a different case,
        // and at `repeatable read` or `serializable` PostgreSQL answers it with
        // `40001` instead of re-reading the row. Every claim that loses that
        // race then fails, and it fails as `Error::Db` — indistinguishable from
        // the pool and network errors the fetch loop is built to retry, so a
        // queue under a hardened `default_transaction_isolation` degrades into
        // intermittent, unexplained dequeue failures rather than stopping.
        // `finish_with_guards`, `requeue_guarded`, the dedupe read in
        // `pgqueue.enqueue_keyed` and the sweeper's `FOR UPDATE` batches rest on
        // the same re-check.
        //
        // A caller-owned transaction may still use any level it likes — see `Queue::enqueue_raw_in`, which documents
        // what that costs; this is about the level the *queue's own* transactions inherit from the server, database or
        // role default. `read uncommitted` is accepted too: PostgreSQL runs it as read committed, re-check included.
        if !["read committed", "read uncommitted"].iter().any(|level| server.isolation.eq_ignore_ascii_case(level)) {
            return Err(Error::Config(format!(
                "pgqueue requires a `read committed` default_transaction_isolation for its own \
                 transactions; this server reports {:?}. Set it back on the database or role \
                 pgqueue connects as (ALTER DATABASE ... SET default_transaction_isolation = \
                 'read committed')",
                server.isolation
            )));
        }

        ensure_migrations(&pool, options.migration_lock_timeout, options.schema_owner.as_deref()).await?;

        Ok(Self {
            notify_channel: channel_name(&options.name, ""),
            done_channel: done_channel(&options.name),
            dedupe_enqueue_lock_key: dedupe_enqueue_lock_key(&server.database),
            dedupe_lock_budget: std::sync::atomic::AtomicI64::new(dedupe_lock_budget(
                server.max_locks_per_transaction,
                server.max_connections,
            )),
            claim_resolution_lock_key: claim_resolution_lock_key(&server.database),
            claim_recoveries: watch::Sender::default(),
            runtime: tokio::runtime::Handle::try_current().ok(),
            sweep_lock_key: sweep_lock_key(&server.database, &options.name),
            pool,
            name: options.name,
            priorities: options.priorities,
            sweep_grace: options.sweep_grace,
            sweep_batch_size: i64::from(options.sweep_batch_size),
            counters: std::sync::Arc::new(QueueCounters::default()),
            notify_listener: std::sync::OnceLock::new(),
            listener_probe: std::sync::OnceLock::new(),
            listener_reconnect: std::sync::OnceLock::new(),
            #[cfg(feature = "_test")]
            worker_lock_timeout_ms: AtomicU64::new(WORKER_LOCK_TIMEOUT.as_millis() as u64),
            #[cfg(feature = "_test")]
            waiter_lock_timeout_ms: AtomicU64::new(WAITER_LOCK_TIMEOUT.as_millis() as u64),
            #[cfg(feature = "_test")]
            io_timeout_ms: AtomicU64::new(IO_TIMEOUT.as_millis() as u64),
            #[cfg(feature = "_test")]
            wait_initial_poll_ms: AtomicU64::new(WAIT_INITIAL_POLL_INTERVAL.as_millis() as u64),
            #[cfg(feature = "_test")]
            wait_max_poll_ms: AtomicU64::new(WAIT_MAX_POLL_INTERVAL.as_millis() as u64),
            notify_throttle,
            last_notify_ms: AtomicU64::new(NEVER_NOTIFIED),
            notify_clock: Instant::now(),
        })
    }

    /// Whether an insert may carry its wakeup, given whether the client clock
    /// reads any of its rows as due now.
    ///
    /// Without a throttle the statement decides on the server clock — a row
    /// that comes due while this enqueue waits for a connection, or that is
    /// due on a server whose clock runs ahead, still wakes workers. Under a
    /// throttle the client's reading gates the slot instead, so a plainly
    /// delayed row spends no window; a row due within a clock skew of now may
    /// then wake nobody, which a throttled handle has already accepted as
    /// poll-interval latency. Call [`WakeupGuard::commit`] once a row actually
    /// lands so deduplicated or failed calls release the slot.
    fn authorize_wakeup(&self, due_by_client_clock: bool) -> WakeupGuard<'_> {
        match self.notify_throttle {
            None => WakeupGuard { database: self, notify: true, taken: None },
            Some(window) => {
                let taken = if due_by_client_clock { self.take_throttle_slot(window) } else { None };
                WakeupGuard { database: self, notify: taken.is_some(), taken }
            }
        }
    }

    /// Takes the throttle window's one slot when it is free, so concurrent
    /// enqueues agree on a single winner per window. Returns `(previous, taken)`
    /// so [`WakeupGuard`] can restore `previous` if no row is inserted.
    fn take_throttle_slot(&self, window: Duration) -> Option<(u64, u64)> {
        // `validate_duration` bounded the window, so the conversion is exact
        // and non-negative.
        let window_ms = duration_to_ms(window).unsigned_abs();
        let now_ms = u64::try_from(self.notify_clock.elapsed().as_millis()).unwrap_or(NEVER_NOTIFIED - 1);
        let mut last = self.last_notify_ms.load(Ordering::Relaxed);
        loop {
            if last != NEVER_NOTIFIED && now_ms.saturating_sub(last) < window_ms {
                return None;
            }
            match self.last_notify_ms.compare_exchange(last, now_ms, Ordering::Relaxed, Ordering::Relaxed) {
                Ok(_) => return Some((last, now_ms)),
                Err(current) => last = current,
            }
        }
    }

    pub(crate) fn name(&self) -> &str {
        &self.name
    }

    pub(crate) fn pool(&self) -> &PgPool {
        &self.pool
    }

    pub(crate) fn sweep_lock_key(&self) -> i64 {
        self.sweep_lock_key
    }

    pub(crate) fn dedupe_lock_budget(&self) -> i64 {
        self.dedupe_lock_budget.load(Ordering::Relaxed)
    }

    /// Lowers the dedupe-lock budget for a test, which can then cross it without holding thousands of locks.
    #[cfg(feature = "_test")]
    pub(crate) fn set_dedupe_lock_budget(&self, budget: i64) {
        self.dedupe_lock_budget.store(budget, Ordering::Relaxed);
    }

    /// The inclusive priority window this queue's claims are restricted to.
    pub(crate) fn priorities(&self) -> (i16, i16) {
        self.priorities
    }

    pub(crate) fn sweep_grace(&self) -> Duration {
        self.sweep_grace
    }

    pub(crate) fn sweep_batch_size(&self) -> i64 {
        self.sweep_batch_size
    }

    pub(crate) fn notify_channel(&self) -> &str {
        &self.notify_channel
    }

    pub(crate) fn done_channel(&self) -> &str {
        &self.done_channel
    }

    pub(crate) fn notify_listener(&self) -> &QueueNotifyListener {
        let listener = self.notify_listener.get_or_init(QueueNotifyListener::new);
        listener.ensure_running(self);
        listener
    }

    pub(crate) fn started_notify_listener(&self) -> Option<&QueueNotifyListener> {
        self.notify_listener.get()
    }

    pub(crate) fn listener_probe(&self) -> ListenerProbe {
        self.listener_probe.get().copied().unwrap_or_default()
    }

    pub(crate) fn listener_reconnect(&self) -> ListenerReconnect {
        self.listener_reconnect.get().copied().unwrap_or_default()
    }

    /// Shortens the listener's liveness probe for a test. Only before the listener starts: answers `false` once it has.
    #[cfg(feature = "_test")]
    pub(crate) fn set_listener_probe(&self, probe: ListenerProbe) -> bool {
        self.notify_listener.get().is_none() && self.listener_probe.set(probe).is_ok()
    }

    /// Shortens the listener's reconnect backoff for a test. Only before the listener starts: answers `false` once it
    /// has.
    #[cfg(feature = "_test")]
    pub(crate) fn set_listener_reconnect(&self, reconnect: ListenerReconnect) -> bool {
        self.notify_listener.get().is_none() && self.listener_reconnect.set(reconnect).is_ok()
    }

    pub(crate) fn worker_lock_timeout(&self) -> Duration {
        #[cfg(feature = "_test")]
        {
            Duration::from_millis(self.worker_lock_timeout_ms.load(Ordering::Relaxed))
        }
        #[cfg(not(feature = "_test"))]
        {
            WORKER_LOCK_TIMEOUT
        }
    }

    pub(crate) fn waiter_lock_timeout(&self) -> Duration {
        #[cfg(feature = "_test")]
        {
            Duration::from_millis(self.waiter_lock_timeout_ms.load(Ordering::Relaxed))
        }
        #[cfg(not(feature = "_test"))]
        {
            WAITER_LOCK_TIMEOUT
        }
    }

    pub(crate) fn wait_poll_intervals(&self) -> (Duration, Duration) {
        #[cfg(feature = "_test")]
        {
            (
                Duration::from_millis(self.wait_initial_poll_ms.load(Ordering::Relaxed)),
                Duration::from_millis(self.wait_max_poll_ms.load(Ordering::Relaxed)),
            )
        }
        #[cfg(not(feature = "_test"))]
        {
            (WAIT_INITIAL_POLL_INTERVAL, WAIT_MAX_POLL_INTERVAL)
        }
    }

    #[cfg(feature = "_test")]
    pub(crate) fn set_lock_timeouts(&self, worker: Duration, waiter: Duration) {
        self.worker_lock_timeout_ms.store(duration_to_ms(worker) as u64, Ordering::Relaxed);
        self.waiter_lock_timeout_ms.store(duration_to_ms(waiter) as u64, Ordering::Relaxed);
    }

    /// [`IO_TIMEOUT`], which tests shorten.
    pub(crate) fn io_timeout(&self) -> Duration {
        #[cfg(feature = "_test")]
        {
            Duration::from_millis(self.io_timeout_ms.load(Ordering::Relaxed))
        }
        #[cfg(not(feature = "_test"))]
        {
            IO_TIMEOUT
        }
    }

    /// [`ANSWER_TIMEOUT`], which tests shorten along with [`IO_TIMEOUT`].
    pub(crate) fn answer_timeout(&self) -> Duration {
        self.io_timeout() * 6
    }

    #[cfg(feature = "_test")]
    pub(crate) fn set_io_timeout(&self, timeout: Duration) {
        self.io_timeout_ms.store(duration_to_ms(timeout) as u64, Ordering::Relaxed);
    }

    #[cfg(feature = "_test")]
    pub(crate) fn set_wait_poll_intervals(&self, initial: Duration, max: Duration) {
        self.wait_initial_poll_ms.store(duration_to_ms(initial) as u64, Ordering::Relaxed);
        self.wait_max_poll_ms.store(duration_to_ms(max) as u64, Ordering::Relaxed);
    }

    fn begin_worker_sql(&self) -> Cow<'static, str> {
        let timeout = self.worker_lock_timeout();
        if timeout == WORKER_LOCK_TIMEOUT {
            Cow::Borrowed(BEGIN_WORKER_TRANSACTION_SQL.as_str())
        } else {
            Cow::Owned(begin_sql(IDLE_TRANSACTION_TIMEOUT, Some(timeout)))
        }
    }

    fn begin_waiter_sql(&self) -> Cow<'static, str> {
        let timeout = self.waiter_lock_timeout();
        if timeout == WAITER_LOCK_TIMEOUT {
            Cow::Borrowed(BEGIN_WAITER_TRANSACTION_SQL.as_str())
        } else {
            Cow::Owned(begin_sql(IDLE_TRANSACTION_TIMEOUT, Some(timeout)))
        }
    }

    fn begin_claim_sql(&self) -> Cow<'static, str> {
        let timeout = self.worker_lock_timeout();
        if timeout == WORKER_LOCK_TIMEOUT {
            Cow::Borrowed(BEGIN_CLAIM_TRANSACTION_SQL.as_str())
        } else {
            Cow::Owned(format!("{}; SET LOCAL enable_sort = off", begin_sql(IDLE_TRANSACTION_TIMEOUT, Some(timeout))))
        }
    }

    pub(crate) fn sweeper(self: &std::sync::Arc<Self>) -> Sweeper {
        Sweeper::new(std::sync::Arc::clone(self))
    }

    pub(crate) fn stats(&self) -> QueueStats {
        self.counters.snapshot()
    }

    fn recovery_context(&self) -> RecoveryContext {
        RecoveryContext {
            pool: self.pool.clone(),
            counters: std::sync::Arc::clone(&self.counters),
            queue: self.name.clone(),
            notify_channel: self.notify_channel.clone(),
            done_channel: self.done_channel.clone(),
            claim_lock_key: self.claim_resolution_lock_key,
            claim_recoveries: self.claim_recoveries.clone(),
            runtime: self.runtime.clone(),
            io_timeout: self.io_timeout(),
        }
    }

    /// Whether claims of `worker_id` whose COMMIT was never acknowledged are still being resolved.
    pub(crate) fn is_recovering_claims(&self, worker_id: Uuid) -> bool {
        self.claim_recoveries.borrow().contains(&worker_id)
    }

    /// Waits until [`Database::is_recovering_claims`] is over for `worker_id`.
    pub(crate) async fn wait_for_recovered_claims(&self, worker_id: Uuid) {
        // Fails only once the sender is dropped, and `self` holds it.
        let _ = self.claim_recoveries.subscribe().wait_for(|workers| !workers.contains(&worker_id)).await;
    }

    /// Whether a claim of `worker_id` is open on the server, which holds its jobs locked and `queued` until it ends.
    ///
    /// Told by the advisory lock every claim takes ([`DEQUEUE_CLAIM_SQL`]). A worker makes one claim at a time, so
    /// between two of them it can only be one cut off before its COMMIT, on a connection the server has yet to give up.
    pub(crate) async fn is_claim_open(&self, worker_id: Uuid) -> Result<bool, Error> {
        let mut connection = self.acquire().await?;
        let open = sqlx::query_scalar(
            "SELECT EXISTS (
                 SELECT 1 FROM pg_locks
                 WHERE locktype = 'advisory' AND objsubid = 2
                   AND database = (SELECT oid FROM pg_database WHERE datname = current_database())
                   AND classid = ($1::int::bigint & 4294967295)::oid
                   AND objid = (hashtext($2)::bigint & 4294967295)::oid
             )",
        )
        .bind(self.claim_resolution_lock_key)
        .bind(worker_id.to_string());
        let open = connection
            .guarded_query(BEGIN_BOUNDED_TRANSACTION_SQL.as_str(), async move |conn| open.fetch_one(conn).await)
            .await?;
        connection.disarm();
        Ok(open)
    }

    /// Resolves `claims` in the foreground, retrying while a claim transaction of `worker_id` is still in flight
    /// exactly as the background resolver does.
    #[cfg(feature = "_test")]
    pub(crate) async fn requeue_unacknowledged_claims(
        &self,
        worker_id: Uuid,
        claims: &mut Vec<DatabaseUnacknowledgedClaim>,
    ) -> Result<u64, Error> {
        let context = self.recovery_context();
        loop {
            if let Some(requeued) =
                requeue_unacknowledged_claims(&context, worker_id, claims, false, false, &mut None).await?
            {
                return Ok(requeued);
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    }

    /// The one place a cross-queue job is refused. Every entry point that hands
    /// a [`JobRow`] to `finish_with_guards` or `requeue_guarded` — `finish`,
    /// `retry`, `retry_swept`, `requeue_shutdown`, `requeue_unhandled` — calls
    /// this first, so those two carry no ownership check of their own. Keep it
    /// that way: an `AttemptGuard` is only constructible from a `JobRow`, and
    /// checking here rather than deeper is what makes `retry` refuse a foreign
    /// job instead of silently reporting "not retryable" for it.
    fn ensure_owns(&self, job: &JobRow) -> Result<(), Error> {
        if job.queue == self.name {
            return Ok(());
        }
        Err(Error::Config(format!("job {} belongs to queue {:?}, not {:?}", job.id, job.queue, self.name)))
    }

    /// Inserts one job that nothing waits on yet.
    pub(crate) async fn enqueue_raw_delayed_result(
        &self,
        job: JobRequest,
        delay: Option<Duration>,
    ) -> Result<DatabaseEnqueueResult, Error> {
        self.enqueue_raw_delayed_with_id(job, delay, false, None, None).await
    }

    /// Inserts one job. `awaited` marks the row for its completion notification at insert time, for the enqueue that
    /// will wait on it, and `deadline` is that caller's; see [`Database::in_lock_slices`].
    pub(crate) async fn enqueue_raw_delayed_with_id(
        &self,
        mut job: JobRequest,
        delay: Option<Duration>,
        awaited: bool,
        deadline: Option<tokio::time::Instant>,
        id: Option<Uuid>,
    ) -> Result<DatabaseEnqueueResult, Error> {
        // Before a connection is taken. Behind `pool.begin()` the dedupe path answered identical invalid input with
        // whatever the pool said — `Error::Db(PoolTimedOut)` under load — while the keyless path answered
        // `Error::Config`, so a permanently invalid job looked retryable purely because it carried a dedupe key.
        validate_enqueue(&job, delay)?;
        trace::save(&mut job.meta, trace::current().as_ref());
        // Autocommit, not an explicit transaction: one statement needs no `BEGIN`/`COMMIT` to make `Enqueued(id)` the
        // durability claim it reads as. The wire fact that `RETURNING` puts the `DataRow` on the socket before the
        // implicit transaction commits at `Sync` is real, but it is not observable through this API:
        // `fetch_one`/`fetch_optional` drains the response stream to `ReadyForQuery` before returning — it has to,
        // because a deferred constraint can turn a row already yielded into an error — and the server sends
        // `ReadyForQuery` only after the commit. So a returned id is a committed row.
        let job = &job;
        self.in_lock_slices(deadline, &Patience::default(), || {
            async move |connection: &mut PoolConnectionGuard, lock_limit| {
                let result =
                    self.call_enqueue(job, delay, awaited, id, Some(lock_limit), connection.connection()).await;
                let clean = match &result {
                    Ok(_) => true,
                    Err(error) => {
                        !leaves_in_doubt(error)
                            && matches!(
                                error,
                                Error::Db(sqlx::Error::Database(_)) | Error::Config(_) | Error::DedupeRace(_)
                            )
                    }
                };
                if clean {
                    connection.disarm();
                }
                result
            }
        })
        .await
    }

    /// Inserts one plain (non-cron) job, or finds the live job that holds its dedupe key, and emits its enqueue
    /// notification, all in one round trip.
    ///
    /// The wakeup is skipped for a row that is not due yet, and under the handle's notify throttle. Workers poll on
    /// their own interval for scheduled work, so a notification for a delayed row could only wake every worker on the
    /// queue to claim nothing — while still paying what every `NOTIFY` costs: PostgreSQL serializes notifying commits
    /// cluster-wide behind one lock (`PreCommit_Notify`), held through the commit's WAL flush, so under durable
    /// commits notifying transactions cannot overlap at all.
    async fn call_enqueue<'e>(
        &self,
        job: &JobRequest,
        delay: Option<Duration>,
        awaited: bool,
        id: Option<Uuid>,
        lock_limit: Option<Duration>,
        executor: impl sqlx::PgExecutor<'e>,
    ) -> Result<DatabaseEnqueueResult, Error> {
        let lock_timeout_ms = lock_limit.map(|limit| duration_to_ms(limit) as i32);
        let wakeup = self.authorize_wakeup(is_due_now(job, delay));
        let notify = wakeup.notify;
        let Some(dedupe_key) = job.dedupe_key.as_deref() else {
            let inserted = sqlx::query_scalar::<_, Option<Uuid>>(
                "SELECT pgqueue.enqueue_keyless($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, \
                                                $13, $14, $15, $16, $17, $18)",
            )
            .bind(&self.name)
            .bind(id)
            .bind(&job.name)
            .bind(&job.payload)
            .bind(job.config.priority)
            .bind(job.config.max_attempts as i32)
            .bind(job.config.timeout.map(duration_to_ms))
            .bind(duration_to_ms(job.config.retry_delay))
            .bind(sqlx::types::Json(job.config.backoff))
            .bind(job.config.retention.as_result_ttl_ms())
            .bind(job.config.failed_retention.as_result_ttl_ms())
            .bind(job.scheduled_at.map(|timestamp| timestamp.to_sqlx()))
            .bind(delay.map(duration_to_ms))
            .bind(&job.meta)
            .bind(awaited)
            .bind(notify)
            .bind(&self.notify_channel)
            .bind(lock_timeout_ms)
            .fetch_one(executor)
            .await?;
            // Nothing in this crate makes the insert skip its row, but a `BEFORE INSERT` trigger returning `NULL` does.
            let id = inserted.ok_or_else(|| {
                Error::Config(
                    "a keyless job insert returned no row; a trigger on pgqueue.jobs may have skipped it".into(),
                )
            })?;
            wakeup.commit();
            return Ok(DatabaseEnqueueResult::Inserted(id));
        };
        let budget = self.dedupe_lock_budget();
        let row = sqlx::query_as::<_, EnqueueKeyedRow>(
            "SELECT held, admitted, inserted_id, existing_id, existing_name, \
                    existing_result_ttl_ms, existing_failed_ttl_ms \
             FROM pgqueue.enqueue_keyed($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, \
                                        $13, $14, $15, $16, $17, $18, $19, $20, $21)",
        )
        .bind(self.dedupe_enqueue_lock_key)
        .bind(&self.name)
        .bind(dedupe_key)
        .bind(budget)
        .bind(id)
        .bind(&job.name)
        .bind(&job.payload)
        .bind(job.config.priority)
        .bind(job.config.max_attempts as i32)
        .bind(job.config.timeout.map(duration_to_ms))
        .bind(duration_to_ms(job.config.retry_delay))
        .bind(sqlx::types::Json(job.config.backoff))
        .bind(job.config.retention.as_result_ttl_ms())
        .bind(job.config.failed_retention.as_result_ttl_ms())
        .bind(job.scheduled_at.map(|timestamp| timestamp.to_sqlx()))
        .bind(delay.map(duration_to_ms))
        .bind(&job.meta)
        .bind(awaited)
        .bind(notify)
        .bind(&self.notify_channel)
        .bind(lock_timeout_ms)
        .fetch_one(executor)
        .await?;
        if !row.admitted {
            return Err(dedupe_lock_budget_exceeded(row.held, budget));
        }
        if let Some(inserted_id) = row.inserted_id {
            wakeup.commit();
            return Ok(DatabaseEnqueueResult::Inserted(inserted_id));
        }
        if let (Some(existing_id), Some(existing_name)) = (row.existing_id, row.existing_name) {
            return Ok(DatabaseEnqueueResult::Deduplicated {
                id: existing_id,
                name: existing_name,
                retentions: JobRetentions::from_ttl_ms(row.existing_result_ttl_ms, row.existing_failed_ttl_ms),
            });
        }
        Err(Error::DedupeRace(format!(
            "dedupe key {dedupe_key:?} was taken by a writer that did not take the \
             enqueue lock, and released again before it could be reported; retry the \
             enqueue"
        )))
    }

    pub(crate) async fn enqueue_raw_delayed_in_result(
        &self,
        transaction: &mut sqlx::PgTransaction<'_>,
        mut job: JobRequest,
        delay: Option<Duration>,
    ) -> Result<DatabaseEnqueueResult, Error> {
        validate_enqueue(&job, delay)?;
        trace::save(&mut job.meta, trace::current().as_ref());
        self.call_enqueue(&job, delay, false, None, None, &mut **transaction).await
    }

    /// [`Database::enqueue_raw_delayed_result`] for a batch, in one transaction, which the locks of its dedupe keys
    /// need. The caller validates each job and the batch limits while collecting, and passes the `bytes` it counted.
    /// Results come back in input order.
    pub(crate) async fn enqueue_batch_validated_result(
        &self,
        batch: EnqueueBatch,
        bytes: usize,
    ) -> Result<Vec<DatabaseEnqueueResult>, Error> {
        if batch.is_empty() {
            return Ok(Vec::new());
        }
        let upload = Duration::from_secs((bytes / MIN_BATCH_UPLOAD_RATE) as u64);
        // Others can let go of distinct keys' locks one after the other.
        let keyed = batch.iter().filter_map(|(job, _)| job.dedupe_key.as_deref()).collect::<HashSet<_>>().len();
        let locks = self.waiter_lock_timeout().saturating_mul(u32::try_from(keyed).unwrap_or(u32::MAX));
        let batch = &batch;
        self.in_lock_slices(None, &Patience { work: upload.saturating_add(locks), ..Patience::default() }, || {
            async move |connection: &mut PoolConnectionGuard, lock_limit| {
                let begin = begin_sql(IDLE_TRANSACTION_TIMEOUT.saturating_add(upload), Some(lock_limit));
                let begin = connection.begin_transaction_with(sqlx::AssertSqlSafe(begin));
                // This waits for none of them, so a connection that is silent from the start is given up earlier.
                let mut transaction = answer_within(self.answer_timeout(), begin).await?;
                let enqueued = self.enqueue_batch_validated_in(transaction.as_transaction_mut(), batch).await;
                match &enqueued {
                    Ok(_) => transaction.commit().await?,
                    // A session the server ended cannot roll back, and `enqueued` says why it was ended.
                    Err(error @ (Error::Db(sqlx::Error::Database(_)) | Error::Config(_) | Error::DedupeRace(_)))
                        if !leaves_in_doubt(error) =>
                    {
                        let _ = transaction.rollback().await;
                    }
                    Err(_) => {}
                }
                let (results, wakeup) = enqueued?;
                if let Some(wakeup) = wakeup {
                    wakeup.commit();
                }
                Ok(results)
            }
        })
        .await
    }

    /// The batch insert under its dedupe locks. Every distinct key is locked
    /// first, and the live holders are read under those locks in one statement
    /// (`pgqueue.lock_and_read_dedupe_holders`): a job whose key is held — by a
    /// live row, or by an earlier job of this batch — is reported as
    /// deduplicated against that holder and left out of the insert. A holder of
    /// a different job name refuses the whole batch before anything is written,
    /// where the single enqueue could only refuse it after the fact.
    ///
    /// The locks are the ones a single keyed enqueue takes, so a batch and a
    /// single enqueue of the same key serialize their decisions rather than
    /// racing to `ON CONFLICT`, and they are taken in the order of their lock
    /// ids rather than of the keys: `hashtext` is 32 bits wide, so two
    /// distinct keys can share a lock, and two batches sorting such keys by
    /// text could take the same two locks in opposite orders.
    ///
    /// The caller has validated the batch, as for [`Database::enqueue_batch_validated_result`], and commits the wakeup
    /// that comes with the results after the transaction. A commit can be refused a lock, and the next try then needs
    /// the wakeup.
    pub(crate) async fn enqueue_batch_validated_in(
        &self,
        transaction: &mut sqlx::PgTransaction<'_>,
        batch: &[(JobRequest, Option<Duration>)],
    ) -> Result<(Vec<DatabaseEnqueueResult>, Option<WakeupGuard<'_>>), Error> {
        let mut keys = batch.iter().filter_map(|(job, _)| job.dedupe_key.as_deref()).collect::<Vec<_>>();
        keys.sort_unstable();
        keys.dedup();
        // Who holds each key: a live row read under the locks, or the first job
        // of this batch to claim it.
        let mut holders: HashMap<String, BatchKeyHolder> = HashMap::new();
        if !keys.is_empty() {
            let budget = self.dedupe_lock_budget();
            let rows = sqlx::query_as::<_, LockedDedupeHolderRow>(
                "SELECT held, admitted, dedupe_key, id, name, result_ttl_ms, failed_ttl_ms \
                 FROM pgqueue.lock_and_read_dedupe_holders($1, $2, $3, $4)",
            )
            .bind(self.dedupe_enqueue_lock_key)
            .bind(&self.name)
            .bind(&keys)
            .bind(budget)
            .fetch_all(&mut **transaction)
            .await?;
            if let Some(first) = rows.first()
                && !first.admitted
            {
                return Err(dedupe_lock_budget_exceeded(first.held, budget));
            }
            for row in rows {
                if let (Some(dedupe_key), Some(id), Some(name)) = (row.dedupe_key, row.id, row.name) {
                    holders.insert(
                        dedupe_key,
                        BatchKeyHolder {
                            id,
                            name,
                            retentions: JobRetentions::from_ttl_ms(row.result_ttl_ms, row.failed_ttl_ms),
                        },
                    );
                }
            }
        }

        let ids = batch.iter().map(|_| Uuid::now_v7()).collect::<Vec<_>>();
        let mut results = Vec::with_capacity(batch.len());
        let mut rows = Vec::with_capacity(batch.len());
        for ((job, delay), id) in batch.iter().zip(&ids) {
            let Some(key) = job.dedupe_key.as_deref() else {
                rows.push((*id, job, *delay));
                results.push(DatabaseEnqueueResult::Inserted(*id));
                continue;
            };
            match holders.get(key) {
                Some(holder) if holder.name != job.name => {
                    return Err(Error::Config(format!(
                        "dedupe key {key:?} belongs to job {:?}, not {:?}",
                        holder.name, job.name
                    )));
                }
                Some(holder) => results.push(holder.deduplicated()),
                None => {
                    let holder =
                        BatchKeyHolder { id: *id, name: job.name.clone(), retentions: job.config.retentions() };
                    holders.insert(key.to_string(), holder);
                    rows.push((*id, job, *delay));
                    results.push(DatabaseEnqueueResult::Inserted(*id));
                }
            }
        }

        let (inserted, wakeup) = self.insert_jobs(&rows, transaction).await?;
        if inserted.len() == rows.len() {
            return Ok((results, wakeup));
        }
        // A keyed row `DO NOTHING` swallowed: a writer that did not take the
        // enqueue lock committed its key in between, exactly as the single
        // enqueue's second read handles. Re-read the holder and report the
        // collision as the ordinary dedupe it is — to *every* job of the batch
        // that carries the key, not only the one whose row was dropped: the
        // later ones were reported as deduplicated against that row's id, and
        // a handle to a row that never landed would fail every wait and fetch
        // as a missing job.
        let mut replacements: HashMap<String, BatchKeyHolder> = HashMap::new();
        for (id, job, _) in &rows {
            if inserted.contains(id) {
                continue;
            }
            let Some(dedupe_key) = job.dedupe_key.as_deref() else {
                return Err(Error::Config(format!("batch insert dropped keyless job {id}")));
            };
            let Some(holder) = self.live_dedupe_holder(dedupe_key, transaction).await? else {
                return Err(Error::DedupeRace(format!(
                    "dedupe key {dedupe_key:?} was taken by a writer that did not take the \
                     enqueue lock, and released again before it could be reported; retry the \
                     enqueue"
                )));
            };
            // The winner is a foreign writer's row, so its name is nobody's
            // guarantee. Refused here, while the transaction can still roll
            // the batch's other rows back, rather than by the typed layer
            // after `enqueue_batch_validated_result` has committed them.
            if holder.name != job.name {
                return Err(Error::Config(format!(
                    "dedupe key {dedupe_key:?} belongs to job {:?}, not {:?}",
                    holder.name, job.name
                )));
            }
            replacements.insert(
                dedupe_key.to_string(),
                BatchKeyHolder {
                    id: holder.id,
                    name: holder.name,
                    retentions: JobRetentions::from_ttl_ms(holder.result_ttl_ms, holder.failed_ttl_ms),
                },
            );
        }
        for (result, (job, _)) in results.iter_mut().zip(batch) {
            if let Some(holder) = job.dedupe_key.as_deref().and_then(|key| replacements.get(key)) {
                *result = holder.deduplicated();
            }
        }
        Ok((results, wakeup))
    }

    /// Marks a live job as awaited so its finish emits the completion notification.
    /// A false result tells the waiter to recheck for a finish that raced registration.
    ///
    /// Also a no-op for a row another transaction holds locked: the write never waits for the row's lock, and a wait
    /// that reads the row back unmarked tries again on a later poll (see `JobHandle::wait_inner`). Waiting for it, the
    /// write queued behind whoever held the row — an operator's `SELECT ... FOR UPDATE` left open, a claim whose COMMIT
    /// was lost — for as long as they did. The waiting caller's deadline ended only the client's side of that, and sqlx
    /// pings a connection before pooling it again, so the ping waited the write out: every timed-out wait kept a
    /// pooled connection until the holder ended, and a caller retrying on `WaitTimeout` held the whole pool within a
    /// few tries. Skipped rather than bounded as the keyed enqueue's lock wait is (see [`Database::in_lock_slices`]),
    /// because a missed registration costs one poll interval. A timed wait also bounds table locks on the server.
    ///
    /// `FOR NO KEY UPDATE` is the lock this `UPDATE` takes on the row anyway, so the row is skipped exactly when the
    /// write would have waited.
    pub(crate) async fn mark_awaited(&self, id: Uuid, deadline: Option<tokio::time::Instant>) -> Result<bool, Error> {
        let query = sqlx::query(
            r#"
            UPDATE pgqueue.jobs SET awaited = true
            WHERE id = (
                SELECT id FROM pgqueue.jobs
                WHERE id = $1 AND queue IS NOT DISTINCT FROM $2 AND NOT awaited
                  AND status NOT IN ('complete', 'failed', 'aborted')
                FOR NO KEY UPDATE SKIP LOCKED
            )
            "#,
        )
        .bind(id)
        .bind(&self.name);
        let deadline = waiter_lock_deadline(deadline, self.waiter_lock_timeout());
        match self.query_with_deadline(deadline, async move |conn| query.execute(conn).await).await {
            Err(error) if deadline.is_none() && is_lock_refusal(&error) => Ok(false),
            result => result.map(|write| write.rows_affected() != 0),
        }
    }

    /// The live job holding `dedupe_key` in this queue, if one does.
    ///
    /// The status set is `jobs_dedupe_key_idx`'s own predicate, so this is an
    /// index lookup; see [`DatabaseDedupeHolder`] for the copies it must match.
    async fn live_dedupe_holder(
        &self,
        dedupe_key: &str,
        executor: &mut PgConnection,
    ) -> Result<Option<DatabaseDedupeHolder>, Error> {
        Ok(sqlx::query_as::<_, DatabaseDedupeHolder>(
            r#"
            SELECT id, name, result_ttl_ms, failed_ttl_ms, scheduled_at, kind FROM pgqueue.jobs
            WHERE queue = $1 AND dedupe_key = $2
              AND status IN ('queued', 'running', 'aborting')
            "#,
        )
        .bind(&self.name)
        .bind(dedupe_key)
        .fetch_optional(executor)
        .await?)
    }

    /// Exact matches need no write or new cursor. Concurrent startups may share these rows.
    /// Leave locked rows to reconciliation so a lasting conflict still reaches worker health, and rows whose cursor is
    /// later than the schedule's next occurrence, which [`Self::reconcile_cron`] corrects.
    pub(crate) async fn matching_crons(&self, entries: &[JobCronEntry]) -> Result<Vec<String>, Error> {
        let query = sqlx::query_as::<_, (String, jiff_sqlx::Timestamp, jiff_sqlx::Timestamp)>(
            "SELECT s.dedupe_key, s.next_run_at, now()
             FROM unnest($2::text[], $3::text[], $4::text[], $5::bigint[], $6::jsonb[], $7::text[], $8::bigint[])
                  AS c(dedupe_key, name, expression, revision, definition, misfire_policy, grace_ms)
             JOIN pgqueue.cron_schedules s USING (dedupe_key, name, expression, revision, definition, misfire_policy)
             WHERE s.queue = $1 AND s.grace_ms IS NOT DISTINCT FROM c.grace_ms
             FOR SHARE OF s SKIP LOCKED",
        )
        .bind(&self.name)
        .bind(entries.iter().map(|e| e.dedupe_key.as_str()).collect::<Vec<_>>())
        .bind(entries.iter().map(|e| e.template.name.as_str()).collect::<Vec<_>>())
        .bind(entries.iter().map(|e| e.expr.as_str()).collect::<Vec<_>>())
        .bind(entries.iter().map(|e| e.options.revision as i64).collect::<Vec<_>>())
        .bind(entries.iter().map(|e| &e.definition).collect::<Vec<_>>())
        .bind(entries.iter().map(|e| e.options.misfire.kind()).collect::<Vec<_>>())
        .bind(entries.iter().map(|e| e.options.misfire.grace_ms()).collect::<Vec<_>>());
        let mut stored = self.worker_query(async move |conn| query.fetch_all(conn).await).await?;
        stored.retain(|(key, next_run_at, now)| {
            entries.iter().find(|entry| entry.dedupe_key == *key).is_some_and(|entry| {
                entry.next_occurrence(now.to_jiff()).is_ok_and(|next| next_run_at.to_jiff() <= next)
            })
        });
        Ok(stored.into_iter().map(|(key, ..)| key).collect())
    }

    /// Stores the entry's definition, unless the row holds this revision or a higher one.
    ///
    /// A cursor later than the next occurrence is brought back to it, even at an unchanged revision. Scheduling never
    /// leaves one, but releases before 0.5 did: their `cronexpr` skipped December for a schedule on the month's last
    /// day or weekday, and the January cursor they stored would skip that December again. A cursor brought back to an
    /// occurrence a peer has just published is harmless, since the occurrence is already claimed.
    ///
    /// The upsert locks the row it conflicts with even when its `WHERE` then writes nothing, so it waits for whatever
    /// holds the row: a peer's publication for a few round trips, but an operator's `SELECT ... FOR UPDATE`, or a
    /// session left open in a transaction, for as long as they last. `lock_wait` ends that wait on the server, where a
    /// caller that stopped waiting would leave it, along with the pooled connection it runs on.
    pub(crate) async fn reconcile_cron(
        &self,
        connection: &mut PoolConnectionGuard,
        entry: &JobCronEntry,
        now: Timestamp,
        lock_wait: Duration,
    ) -> Result<DatabaseCronAuthority, Error> {
        let revision = i64::try_from(entry.options.revision)
            .map_err(|_| Error::Config("cron revision must fit PostgreSQL bigint".into()))?;
        let next_run_at = entry.next_occurrence(now)?;
        let policy = entry.options.misfire.kind();
        let grace_ms = entry.options.misfire.grace_ms();
        let mut tx = connection.begin_transaction().await?;
        limit_transaction_lock_wait(tx.as_transaction_mut(), lock_wait).await?;
        let upserted = sqlx::query(
            r#"
            INSERT INTO pgqueue.cron_schedules AS stored (
                queue, dedupe_key, name, expression, definition, revision,
                misfire_policy, grace_ms, next_run_at, tracked_since
            )
            VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10)
            ON CONFLICT (queue, dedupe_key) DO UPDATE SET
                name = EXCLUDED.name,
                expression = EXCLUDED.expression,
                definition = EXCLUDED.definition,
                revision = EXCLUDED.revision,
                misfire_policy = EXCLUDED.misfire_policy,
                grace_ms = EXCLUDED.grace_ms,
                next_run_at = CASE
                    WHEN stored.expression = EXCLUDED.expression
                    THEN LEAST(stored.next_run_at, EXCLUDED.next_run_at)
                    ELSE EXCLUDED.next_run_at
                END,
                tracked_since = CASE
                    WHEN stored.expression = EXCLUDED.expression THEN stored.tracked_since
                    ELSE EXCLUDED.tracked_since
                END,
                updated_at = now()
            WHERE stored.revision < EXCLUDED.revision
               OR (stored.next_run_at > EXCLUDED.next_run_at
                   AND (stored.name, stored.expression, stored.definition,
                        stored.revision, stored.misfire_policy, stored.grace_ms)
                       IS NOT DISTINCT FROM
                       (EXCLUDED.name, EXCLUDED.expression, EXCLUDED.definition,
                        EXCLUDED.revision, EXCLUDED.misfire_policy, EXCLUDED.grace_ms))
            "#,
        )
        .bind(&self.name)
        .bind(&entry.dedupe_key)
        .bind(&entry.template.name)
        .bind(&entry.expr)
        .bind(&entry.definition)
        .bind(revision)
        .bind(policy)
        .bind(grace_ms)
        .bind(next_run_at.to_sqlx())
        // Not the time of this write, which could be past `next_run_at` and leave that run out of what is due.
        .bind(now.to_sqlx())
        .execute(&mut *tx)
        .await
        .map_err(Error::from);
        // Whichever lock wait the server refused — this bound's or a shorter one the session already had — the row
        // is held, which is contention to retry rather than a definition to reject.
        if upserted.as_ref().is_err_and(is_lock_refusal) {
            tx.rollback().await?;
            return Ok(DatabaseCronAuthority::Contended);
        }
        if let Err(error) = upserted {
            if !leaves_in_doubt(&error) && matches!(&error, Error::Db(sqlx::Error::Database(_))) {
                let _ = tx.rollback().await;
            }
            return Err(error);
        }
        let authority = match sqlx::query_as::<_, CronAuthority>(
            r#"
            SELECT name, expression, revision, misfire_policy, grace_ms,
                   definition = $3::jsonb AS definition_matches
            FROM pgqueue.cron_schedules
            WHERE queue = $1 AND dedupe_key = $2
            "#,
        )
        .bind(&self.name)
        .bind(&entry.dedupe_key)
        .bind(&entry.definition)
        .fetch_one(&mut *tx)
        .await
        {
            Ok(authority) => authority,
            Err(error) => {
                if is_statement_refusal(&error) {
                    let _ = tx.rollback().await;
                }
                return Err(error.into());
            }
        };
        tx.commit().await?;

        if authority.revision > revision {
            return Ok(DatabaseCronAuthority::Inactive { revision: authority.revision });
        }
        if authority.revision != revision
            || authority.name != entry.template.name
            || authority.expression != entry.expr
            || !authority.definition_matches
            || authority.misfire_policy != policy
            || authority.grace_ms != grace_ms
        {
            return Err(Error::Config(format!(
                "cron {:?} revision {} conflicts with the stored definition",
                entry.dedupe_key, revision
            )));
        }
        Ok(DatabaseCronAuthority::Active)
    }

    pub(crate) async fn cron_schedules(&self) -> Result<Vec<CronScheduleInfo>, Error> {
        let rows = self
            .fetch_rows(|| {
                sqlx::query(
                    "SELECT name, dedupe_key, expression, next_run_at, last_success_at,
                            GREATEST(last_success_at, tracked_since) AS counted_from
                     FROM pgqueue.cron_schedules
                     WHERE queue = $1
                     ORDER BY name, dedupe_key",
                )
                .bind(&self.name)
            })
            .await?;
        rows.into_iter()
            .map(|row: StoredCron| {
                let next_success_due_at = parse_cron(&row.expression)
                    .and_then(|cron| cron.next_occurrence(row.counted_from))
                    .map_err(|error| Error::Config(format!("stored cron {:?}: {error}", row.dedupe_key)))?;
                Ok(CronScheduleInfo {
                    name: row.name,
                    dedupe_key: row.dedupe_key,
                    expression: row.expression,
                    next_run_at: row.next_run_at,
                    last_success_at: row.last_success_at,
                    next_success_due_at,
                })
            })
            .collect()
    }

    pub(crate) async fn remove_cron_schedule(&self, dedupe_key: &str) -> Result<bool, Error> {
        let deleted = self
            .run_statement(&Patience::default(), || {
                let delete = sqlx::query("DELETE FROM pgqueue.cron_schedules WHERE queue = $1 AND dedupe_key = $2")
                    .bind(&self.name)
                    .bind(dedupe_key);
                async move |connection: &mut PgConnection| delete.execute(connection).await
            })
            .await?;
        Ok(deleted.rows_affected() != 0)
    }

    /// The subset of `dedupe_keys` a scheduling pass has anything to do for:
    /// the schedules due by `through`, missing rows, and revisions that have changed since reconciliation.
    /// A newer revision supersedes a worker immediately, even if its next occurrence is months away.
    /// `None` uses the database's current time.
    /// A missing row is not skippable — [`Database::schedule_cron`] is where it
    /// becomes the error that degrades the worker's health and queues the key
    /// for reconciliation.
    ///
    /// One pooled statement per tick stands in for one transaction per cron per
    /// tick: `schedule_cron` opens a transaction and, on the overwhelmingly
    /// common `NotDue` path, rolls it straight back, so an idle registry spent
    /// `BEGIN`/`SELECT`/`ROLLBACK` per cron per worker per tick to learn
    /// nothing. This is only a pre-filter — `schedule_cron` re-reads the row
    /// under `FOR UPDATE SKIP LOCKED` and decides for itself, so a key that
    /// stops being due in between is refused there exactly as before.
    pub(crate) async fn due_crons(
        &self,
        connection: &mut PoolConnectionGuard,
        dedupe_keys: &[&str],
        revisions: &[i64],
        through: Option<Timestamp>,
    ) -> Result<std::collections::HashSet<String>, Error> {
        let query = sqlx::query_scalar::<_, String>(
            r#"
            SELECT k.dedupe_key
            FROM unnest($2::text[], $4::bigint[]) AS k(dedupe_key, revision)
            LEFT JOIN pgqueue.cron_schedules s
                ON s.queue = $1 AND s.dedupe_key = k.dedupe_key
            WHERE s.revision IS DISTINCT FROM k.revision OR s.next_run_at <= COALESCE($3, now())
            "#,
        )
        .bind(&self.name)
        .bind(dedupe_keys)
        .bind(through.map(|timestamp| timestamp.to_sqlx()))
        .bind(revisions);
        let begin = sqlx::AssertSqlSafe(self.begin_worker_sql());
        let keys = connection.guarded_query(begin, async move |conn| query.fetch_all(conn).await).await?;
        Ok(keys.into_iter().collect())
    }

    /// Publishes the cron's occurrence if it is due by now or, in a burst, by its boundary `through`. The server ends
    /// each wait for a lock after `lock_wait`, or after the session's own `lock_timeout` if that is shorter. The caller
    /// drops the call at `pass_ends`.
    pub(crate) async fn schedule_cron(
        &self,
        mut connection: PoolConnectionGuard,
        entry: &JobCronEntry,
        through: Option<Timestamp>,
        lock_wait: Duration,
        pass_ends: tokio::time::Instant,
    ) -> Result<DatabaseCronScheduleResult, Error> {
        let revision = i64::try_from(entry.options.revision)
            .map_err(|_| Error::Config("cron revision must fit PostgreSQL bigint".into()))?;
        let policy = entry.options.misfire.kind();
        let grace_ms = entry.options.misfire.grace_ms();
        let mut tx = connection.begin_transaction().await?;
        // What became of the occurrence and, if that is to be committed, the transaction it happened in.
        let outcome: Result<(DatabaseCronScheduleResult, Option<String>), Error> = async {
            // A direct SQL writer can hold either unique index without taking the advisory lock.
            let session_lock_timeout = limit_transaction_lock_wait(tx.as_transaction_mut(), lock_wait).await?;
            let observed = sqlx::query_as::<_, ObservedCron>(
                r#"
                SELECT name, expression, revision, misfire_policy, grace_ms,
                       next_run_at, now() AS now,
                       definition = $3::jsonb AS definition_matches
                FROM pgqueue.cron_schedules
                WHERE queue = $1 AND dedupe_key = $2
                "#,
            )
            .bind(&self.name)
            .bind(&entry.dedupe_key)
            .bind(&entry.definition)
            .fetch_optional(&mut *tx)
            .await?;
            // An older revision's row, which a restored backup or a failover to a lagging replica can bring back, is
            // rewritten by reconciliation just as a missing one is.
            let Some(observed) = observed.filter(|observed| observed.revision >= revision) else {
                return Err(Error::Config(format!("cron schedule {:?} was not reconciled", entry.dedupe_key)));
            };
            if observed.revision > revision {
                return Ok((DatabaseCronScheduleResult::Inactive { revision: observed.revision }, None));
            }
            // Everything else that does not match is a definition conflict at this
            // worker's own revision — a deploy mistake, not a deploy in progress.
            if observed.name != entry.template.name
                || observed.expression != entry.expr
                || !observed.definition_matches
                || observed.misfire_policy != policy
                || observed.grace_ms != grace_ms
            {
                return Ok((DatabaseCronScheduleResult::Conflicting, None));
            }
            if observed.next_run_at > through.unwrap_or(observed.now) {
                return Ok((DatabaseCronScheduleResult::NotDue, None));
            }

            // A continuous scheduler must not let one locked row stall every cron,
            // so it skips contention and tries again on its next tick. A burst has
            // a finite scheduling boundary and no later tick: wait for rows that
            // were due at that boundary, then re-check the predicate after the lock
            // is acquired. If another scheduler advanced the cursor while we
            // waited, PostgreSQL re-evaluates the predicate and returns no row.
            let due = if let Some(through) = through {
                sqlx::query_scalar::<_, jiff_sqlx::Timestamp>(
                    r#"
                    SELECT next_run_at
                    FROM pgqueue.cron_schedules
                    WHERE queue = $1 AND dedupe_key = $2
                      AND revision = $3 AND definition = $4
                      AND next_run_at <= $5
                    FOR UPDATE
                    "#,
                )
                .bind(&self.name)
                .bind(&entry.dedupe_key)
                .bind(revision)
                .bind(&entry.definition)
                .bind(through.to_sqlx())
                .fetch_optional(&mut *tx)
                .await?
                .map(jiff_sqlx::Timestamp::to_jiff)
            } else {
                sqlx::query_scalar::<_, jiff_sqlx::Timestamp>(
                    r#"
                    SELECT next_run_at
                    FROM pgqueue.cron_schedules
                    WHERE queue = $1 AND dedupe_key = $2
                      AND revision = $3 AND definition = $4
                      AND next_run_at <= now()
                    FOR UPDATE SKIP LOCKED
                    "#,
                )
                .bind(&self.name)
                .bind(&entry.dedupe_key)
                .bind(revision)
                .bind(&entry.definition)
                .fetch_optional(&mut *tx)
                .await?
                .map(jiff_sqlx::Timestamp::to_jiff)
            };
            let Some(due) = due else {
                // An empty `SKIP LOCKED` claim cannot say why it is empty: the row is locked, or a peer already
                // published this occurrence and advanced the cursor between the read above and the claim. The second
                // is the ordinary outcome of every multi-worker race for a due cron, and reporting it as contention
                // logged "locked by another transaction; occurrence deferred" for an occurrence that had just been
                // published, on most occurrences of every cron with more than one worker. A fresh statement sees the
                // peer's commit, so a row still due here is one somebody holds: a peer still publishing it, or an
                // outside holder, which the scheduler tells apart by how many passes in a row find the row held.
                // A burst waited for the lock instead, so its empty claim is not due.
                let contended = through.is_none()
                    && sqlx::query_scalar::<_, bool>(
                        r#"
                        SELECT EXISTS (
                            SELECT 1 FROM pgqueue.cron_schedules
                            WHERE queue = $1 AND dedupe_key = $2
                              AND revision = $3 AND definition = $4
                              AND next_run_at <= now()
                        )
                        "#,
                    )
                    .bind(&self.name)
                    .bind(&entry.dedupe_key)
                    .bind(revision)
                    .bind(&entry.definition)
                    .fetch_one(&mut *tx)
                    .await?;
                return Ok((
                    if contended { DatabaseCronScheduleResult::Contended } else { DatabaseCronScheduleResult::NotDue },
                    None,
                ));
            };

            let stored_occurrence = due;
            if through.is_some() {
                sqlx::query("SELECT pg_advisory_xact_lock($1, hashtext(length($2)::text || ':' || $2 || $3))")
                    .bind(self.dedupe_enqueue_lock_key)
                    .bind(&self.name)
                    .bind(&entry.dedupe_key)
                    .execute(&mut *tx)
                    .await?;
            } else {
                // A caller's enqueue transaction can hold this key indefinitely. Like the schedule-row claim above,
                // continuous scheduling skips it so unrelated crons still run and no abandoned wait keeps a pool slot.
                // A burst has no later tick, so it keeps the blocking acquisition and its fixed publication boundary.
                let locked = sqlx::query_scalar::<_, bool>(
                    "SELECT pg_try_advisory_xact_lock($1, hashtext(length($2)::text || ':' || $2 || $3))",
                )
                .bind(self.dedupe_enqueue_lock_key)
                .bind(&self.name)
                .bind(&entry.dedupe_key)
                .fetch_one(&mut *tx)
                .await?;
                if !locked {
                    return Ok((DatabaseCronScheduleResult::Contended, None));
                }
            }
            // The dedupe-key lock may have been held by a long caller-owned
            // transaction. Use wall-clock database time after that wait so an
            // occurrence cannot be published after its grace or successor.
            let current = sqlx::query_scalar::<_, jiff_sqlx::Timestamp>("SELECT clock_timestamp()")
                .fetch_one(&mut *tx)
                .await?
                .to_jiff();
            // Burst scheduling chooses an occurrence at its fixed boundary. The
            // actual clock still decides whether lock waiting made that occurrence
            // stale; importantly, it never moves the burst forward into a later
            // recurrence.
            let scheduling_time = through.unwrap_or(current);
            let (occurrence, successor, publish) = match entry.options.misfire {
                CronMisfirePolicy::Skip { .. } => self.skip_catch_up(entry, stored_occurrence, scheduling_time)?,
                CronMisfirePolicy::FireOnce => {
                    let occurrence = entry.previous_occurrence(scheduling_time)?;
                    let successor = entry.next_occurrence(occurrence)?;
                    (occurrence, successor, true)
                }
            };
            let publication_deadline = entry.publication_deadline(occurrence, successor);
            let publish = publish && current < publication_deadline;
            let next_run_at = if publish { successor } else { entry.next_occurrence(scheduling_time)? };
            let claim_expires_at = successor.max(current + SignedDuration::from_secs(1));

            let claimed = sqlx::query_scalar::<_, bool>(
                r#"
                INSERT INTO pgqueue.cron_occurrences (
                    queue, dedupe_key, scheduled_at, expires_at
                ) VALUES ($1, $2, $3, $4)
                ON CONFLICT DO NOTHING
                RETURNING true
                "#,
            )
            .bind(&self.name)
            .bind(&entry.dedupe_key)
            .bind(occurrence.to_sqlx())
            .bind(claim_expires_at.to_sqlx())
            .fetch_optional(&mut *tx)
            .await?
            .unwrap_or(false);

            let result = if !claimed {
                DatabaseCronScheduleResult::AlreadyPublished { occurrence }
            } else if !publish {
                DatabaseCronScheduleResult::SkippedStale { occurrence }
            } else if let Some(holder) = self.live_dedupe_holder(&entry.dedupe_key, tx.as_transaction_mut()).await? {
                DatabaseCronScheduleResult::SkippedHeld { occurrence, existing: holder }
            } else {
                let job = entry.job_for(occurrence);
                let inserted = sqlx::query_scalar::<_, Uuid>(
                    r#"
                    WITH inserted AS (
                        INSERT INTO pgqueue.jobs (
                            queue, name, payload, dedupe_key, priority,
                            max_attempts, timeout_ms, retry_delay_ms,
                            backoff, result_ttl_ms, failed_ttl_ms, scheduled_at, enqueued_at, meta, kind,
                            cron_expr
                        )
                        VALUES ($1, $2, $3, $4, $5, $6, $7, $8,
                                $9, $10, $15, $11, clock_timestamp(), $12, 'cron', $13)
                        ON CONFLICT (queue, dedupe_key) WHERE dedupe_key IS NOT NULL
                            AND status IN ('queued', 'running', 'aborting') DO NOTHING
                        RETURNING id
                    )
                    SELECT id, pg_notify($14, 'enqueue') IS NULL AS notified
                    FROM inserted
                    "#,
                )
                .bind(&self.name)
                .bind(&job.name)
                .bind(&job.payload)
                .bind(&job.dedupe_key)
                .bind(job.config.priority)
                .bind(job.config.max_attempts as i32)
                .bind(job.config.timeout.map(duration_to_ms))
                .bind(duration_to_ms(job.config.retry_delay))
                .bind(sqlx::types::Json(job.config.backoff))
                .bind(job.config.retention.as_result_ttl_ms())
                .bind(occurrence.to_sqlx())
                .bind(&job.meta)
                .bind(&entry.expr)
                .bind(&self.notify_channel)
                .bind(job.config.failed_retention.as_result_ttl_ms())
                .fetch_optional(&mut *tx)
                .await?;
                // The only conflict target is the partial dedupe-key index over
                // `queued`/`running`/`aborting`, and the query just above found no
                // such row — but the two are separate statements in one READ
                // COMMITTED transaction, and the advisory lock they run under binds
                // only writers that take it. Anything writing `pgqueue.jobs`
                // directly (application SQL, a backfill, an ops script) can commit a
                // conflicting row in between, leaving `DO NOTHING` nothing to
                // return. Re-read the holder and report it, exactly as the branch
                // above does: this runs in the worker's schedule loop, where a panic
                // takes the whole worker down instead of degrading the scheduler.
                // Reporting it as `SkippedStale` would point the operator at misfire
                // grace instead of at the live holder, and unlike `SkippedHeld` that
                // warning is not de-duplicated, so it would repeat every tick.
                match inserted {
                    Some(id) => DatabaseCronScheduleResult::Published { id, occurrence },
                    None => match self.live_dedupe_holder(&entry.dedupe_key, tx.as_transaction_mut()).await? {
                        Some(holder) => DatabaseCronScheduleResult::SkippedHeld { occurrence, existing: holder },
                        // The row that blocked the insert left the live statuses
                        // again before it could be named. Rolling back releases this
                        // occurrence's claim too, so the next tick republishes it —
                        // and `DedupeRace`, not `Config`, keeps the scheduler's
                        // "`Config` is permanent" taxonomy intact.
                        None => {
                            return Err(Error::DedupeRace(format!(
                                "cron {:?} lost its dedupe key to a writer that did not take the \
                                 enqueue lock; the occurrence will be retried",
                                entry.dedupe_key
                            )));
                        }
                    },
                }
            };

            // `FOR UPDATE` above pinned this row for the rest of the transaction,
            // and it already matched this revision and definition, so the primary
            // key alone identifies it and the update always lands. Re-stating the
            // revision/definition guards here would only add an outcome that cannot
            // occur and so can never be tested.
            //
            // It also ends a continuous pass's share of lock waits. The commit waits its turn behind every other
            // transaction that notifies, so it gets as long as any other write of a worker. With less, such as a share
            // of a few milliseconds when many crons were due at once, a server whose commits queued for longer rolled
            // back every publication, pass after pass, until the occurrence was past its grace.
            let (timely, transaction) = sqlx::query_as::<_, (bool, String)>(
                r#"
                UPDATE pgqueue.cron_schedules
                SET next_run_at = $3, updated_at = now()
                WHERE queue = $1 AND dedupe_key = $2
                RETURNING clock_timestamp() < $4
                    AND ($5::text IS NULL
                         OR set_config('lock_timeout',
                                       CASE WHEN $5::interval BETWEEN interval '1 millisecond' AND $6::interval
                                            THEN $5 ELSE $6 END, true) IS NOT NULL),
                    pg_current_xact_id()::text
                "#,
            )
            .bind(&self.name)
            .bind(&entry.dedupe_key)
            .bind(next_run_at.to_sqlx())
            .bind(publication_deadline.to_sqlx())
            .bind(session_lock_timeout.as_ref().filter(|_| through.is_none()))
            .bind(format!("{}ms", duration_to_ms(self.worker_lock_timeout())))
            .fetch_one(&mut *tx)
            .await?;
            // An index wait can run past grace even after the advisory lock is ours. Roll
            // back the job, its notification and the claim together and reconsider the cursor.
            if !timely && matches!(result, DatabaseCronScheduleResult::Published { .. }) {
                return Ok((DatabaseCronScheduleResult::RecheckStale, None));
            }
            Ok((result, Some(transaction)))
        }
        .await;
        match outcome {
            Ok((result, Some(transaction))) => {
                match answer_within(self.commit_patience(pass_ends), tx.commit()).await.map_err(Error::from) {
                    Ok(()) => Ok(result),
                    // The wait for PostgreSQL's notification lock, refused before anything was committed.
                    Err(error) if is_lock_refusal(&error) => Ok(DatabaseCronScheduleResult::Contended),
                    Err(error) if !leaves_in_doubt(&error) => Err(error),
                    Err(error) => {
                        // The commit may have gone through and lost its reply with the connection. No later pass would
                        // find the occurrence due, so nothing would ever log that it was published, which alerts wait
                        // for.
                        drop(connection);
                        if was_committed(&self.pool, self.io_timeout(), &transaction).await {
                            Ok(result)
                        } else {
                            Err(error)
                        }
                    }
                }
            }
            Ok((result, None)) => {
                tx.rollback().await?;
                Ok(result)
            }
            Err(error) if is_lock_refusal(&error) => {
                tx.rollback().await?;
                Ok(DatabaseCronScheduleResult::Contended)
            }
            Err(error) => {
                if !leaves_in_doubt(&error)
                    && matches!(&error, Error::Db(sqlx::Error::Database(_)) | Error::Config(_) | Error::DedupeRace(_))
                {
                    let _ = tx.rollback().await;
                }
                Err(error)
            }
        }
    }

    /// Which occurrence a [`CronMisfirePolicy::Skip`] schedule publishes now:
    /// `(occurrence, its successor, whether to publish it)`.
    ///
    /// The durable cursor is the first candidate. When it is more than one
    /// period stale — a restart, a leader handover, or a deploy gap — refusing
    /// it and jumping straight to the next occurrence silently threw away the
    /// *most recent* occurrence even while it was still well inside its own
    /// grace, so every catch-up cost one extra occurrence with no job row, no
    /// claim, and no `SkippedStale` warning. So fall back to that occurrence
    /// when its own publication deadline has not passed.
    ///
    /// This terminates: the fallback is strictly newer than the stored cursor
    /// and its successor is strictly after `current`, and the claim row keeps a
    /// concurrent scheduler from publishing it twice.
    fn skip_catch_up(
        &self,
        entry: &JobCronEntry,
        stored_occurrence: Timestamp,
        current: Timestamp,
    ) -> Result<(Timestamp, Timestamp, bool), Error> {
        let successor = entry.next_occurrence(stored_occurrence)?;
        if current < entry.publication_deadline(stored_occurrence, successor) {
            return Ok((stored_occurrence, successor, true));
        }
        let recent = entry.previous_occurrence(current)?;
        if recent > stored_occurrence {
            let recent_successor = entry.next_occurrence(recent)?;
            if current < entry.publication_deadline(recent, recent_successor) {
                return Ok((recent, recent_successor, true));
            }
        }
        Ok((stored_occurrence, successor, false))
    }

    /// [`Database::call_enqueue`] for a batch: one statement over unnested
    /// arrays, with client-generated ids so the caller can tell which rows
    /// landed, and at most one wakeup for the whole batch — emitted when any
    /// inserted row is due, and evaluated once because the subquery is
    /// uncorrelated. Returns the ids that were inserted, with the wakeup for
    /// them if there are any; a keyed row `DO NOTHING` swallowed is absent.
    ///
    /// Payloads and metadata travel as `text[]` and are cast to `jsonb` row by row. Bound as `jsonb[]`, each column was
    /// one array datum, which PostgreSQL caps at 1 GiB, and `jsonb` stores an array of small numbers in six times its
    /// JSON text: a batch well inside [`crate::MAX_ENQUEUE_BATCH_BYTES`] failed with `54000` after the server parsed
    /// all of it into memory at once.
    async fn insert_jobs(
        &self,
        rows: &[(Uuid, &JobRequest, Option<Duration>)],
        connection: &mut PgConnection,
    ) -> Result<(HashSet<Uuid>, Option<WakeupGuard<'_>>), Error> {
        if rows.is_empty() {
            return Ok((HashSet::new(), None));
        }
        let mut ids = Vec::with_capacity(rows.len());
        let mut names = Vec::with_capacity(rows.len());
        let mut payloads = Vec::with_capacity(rows.len());
        let mut dedupe_keys = Vec::with_capacity(rows.len());
        let mut priorities = Vec::with_capacity(rows.len());
        let mut max_attempts = Vec::with_capacity(rows.len());
        let mut timeouts = Vec::with_capacity(rows.len());
        let mut retry_delays = Vec::with_capacity(rows.len());
        let mut backoffs = Vec::with_capacity(rows.len());
        let mut result_ttls = Vec::with_capacity(rows.len());
        let mut failed_ttls = Vec::with_capacity(rows.len());
        let mut scheduled_ats = Vec::with_capacity(rows.len());
        let mut delays = Vec::with_capacity(rows.len());
        let mut metas: Vec<Cow<'static, str>> = Vec::with_capacity(rows.len());
        for (id, job, delay) in rows {
            ids.push(*id);
            names.push(job.name.as_str());
            payloads.push(match &job.payload {
                Value::Null => Cow::Borrowed("null"),
                Value::Object(map) if map.is_empty() => Cow::Borrowed("{}"),
                payload => Cow::Owned(serde_json::to_string(payload)?),
            });
            dedupe_keys.push(job.dedupe_key.as_deref());
            priorities.push(job.config.priority);
            max_attempts.push(job.config.max_attempts as i32);
            timeouts.push(job.config.timeout.map(duration_to_ms));
            retry_delays.push(duration_to_ms(job.config.retry_delay));
            backoffs.push(sqlx::types::Json(job.config.backoff));
            result_ttls.push(job.config.retention.as_result_ttl_ms());
            failed_ttls.push(job.config.failed_retention.as_result_ttl_ms());
            scheduled_ats.push(job.scheduled_at.map(|at| at.to_sqlx()));
            delays.push(delay.map(duration_to_ms));
            metas.push(match &job.meta {
                Value::Object(map) if map.is_empty() => Cow::Borrowed("{}"),
                Value::Null => Cow::Borrowed("null"),
                meta => Cow::Owned(serde_json::to_string(meta)?),
            });
        }
        let payload_refs = payloads.iter().map(Cow::as_ref).collect::<Vec<_>>();
        let meta_refs = metas.iter().map(Cow::as_ref).collect::<Vec<_>>();
        let wakeup = self.authorize_wakeup(rows.iter().any(|(_, job, delay)| is_due_now(job, *delay)));
        let inserted = sqlx::query_scalar::<_, Uuid>(
            r#"
            WITH input AS (
                SELECT *
                FROM unnest($3::uuid[], $4::text[], $5::text[], $6::text[], $7::smallint[], $8::integer[],
                            $9::bigint[], $10::bigint[], $11::jsonb[], $12::bigint[], $13::bigint[],
                            $14::timestamptz[], $15::bigint[], $16::text[])
                    AS t(id, name, payload, dedupe_key, priority, max_attempts,
                         timeout_ms, retry_delay_ms, backoff, result_ttl_ms, failed_ttl_ms,
                         scheduled_at, delay_ms, meta)
            ),
            inserted AS (
                INSERT INTO pgqueue.jobs (
                    id, queue, name, payload, dedupe_key, priority, max_attempts,
                    timeout_ms, retry_delay_ms, backoff, result_ttl_ms, failed_ttl_ms,
                    scheduled_at, enqueued_at, meta, kind, cron_expr, awaited
                )
                SELECT id, $1, name, payload::jsonb, dedupe_key, priority, max_attempts,
                       timeout_ms, retry_delay_ms, backoff, result_ttl_ms, failed_ttl_ms,
                       COALESCE(
                           scheduled_at,
                           statement_timestamp() + (delay_ms::float8 * interval '1 millisecond'),
                           statement_timestamp()
                       ),
                       statement_timestamp(), meta::jsonb, 'job', NULL, false
                FROM input
                ON CONFLICT (queue, dedupe_key) WHERE dedupe_key IS NOT NULL
                    AND status IN ('queued', 'running', 'aborting') DO NOTHING
                RETURNING id, scheduled_at
            )
            SELECT inserted.id,
                   (SELECT CASE WHEN $17::boolean AND bool_or(due.scheduled_at <= statement_timestamp())
                                THEN pg_notify($2, 'enqueue') END
                    FROM inserted due) IS NULL AS notified
            FROM inserted
            "#,
        )
        .bind(&self.name)
        .bind(&self.notify_channel)
        .bind(&ids)
        .bind(&names)
        .bind(&payload_refs)
        .bind(&dedupe_keys)
        .bind(&priorities)
        .bind(&max_attempts)
        .bind(&timeouts)
        .bind(&retry_delays)
        .bind(&backoffs)
        .bind(&result_ttls)
        .bind(&failed_ttls)
        .bind(&scheduled_ats)
        .bind(&delays)
        .bind(&meta_refs)
        .bind(wakeup.notify)
        .fetch_all(connection)
        .await?;
        let wakeup = (!inserted.is_empty()).then_some(wakeup);
        Ok((inserted.into_iter().collect(), wakeup))
    }
}

/// Whether a request will be due the moment it is inserted, as far as the
/// client clock can tell. Only a throttled handle's slot accounting reads
/// this; the statement decides on the server clock whether to notify.
fn is_due_now(job: &JobRequest, delay: Option<Duration>) -> bool {
    delay.is_none_or(|delay| delay.is_zero()) && job.scheduled_at.is_none_or(|at| at <= Timestamp::now())
}

/// The holder of one dedupe key as a batch records it: a live row read under
/// the batch's locks, or the first job of the batch to claim the key. Every
/// later job of the batch carrying that key is reported as deduplicated
/// against it.
struct BatchKeyHolder {
    id: Uuid,
    name: String,
    retentions: JobRetentions,
}

impl BatchKeyHolder {
    fn deduplicated(&self) -> DatabaseEnqueueResult {
        DatabaseEnqueueResult::Deduplicated { id: self.id, name: self.name.clone(), retentions: self.retentions }
    }
}

/// The abort poll [`Database::aborting_of`] runs. It reads its rows by primary
/// key alone, for the reason [`FINISH_GUARDED_SQL`] gives — and it is the
/// statement where that matters most: a worker runs it once a second for as long
/// as it has attempts in flight, and each run is planned from the statistics as
/// they are, so a queue-leading index would be read on every poll until an
/// `ANALYZE` sampled the queue.
pub(crate) const ABORT_POLL_SQL: &str = r#"
    SELECT j.id, j.status, j.attempts, j.worker_id,
           -- Running attempts can carry a large error from the previous try. Only a user abort needs its reason.
           CASE WHEN j.status = 'aborting' THEN j.error END AS error,
           CASE WHEN j.status = 'aborting'
                THEN j.error IS NOT DISTINCT FROM $3 AND j.result IS NOT DISTINCT FROM $4
                ELSE false END AS swept
    FROM pgqueue.jobs j
    WHERE j.id = ANY($1)
      -- Spelled so that only `id` can reach an index; see `FINISH_GUARDED_SQL`.
      AND j.queue IS NOT DISTINCT FROM $2
"#;

macro_rules! job_rows_sql {
    () => {
        r#"SELECT id, dedupe_key, queue, name, payload,
                  status, priority, attempts, refunds,
                  max_attempts, timeout_ms, retry_delay_ms,
                  backoff, result_ttl_ms, failed_ttl_ms, scheduled_at,
                  enqueued_at, started_at, touched_at, completed_at, expires_at,
                  result, error, meta, worker_id, kind, cron_expr, retried_at
           FROM pgqueue.jobs "#
    };
}

// An unconditional cursor comparison keeps the cursor in the index condition under a generic plan.
// The schema requires finite timestamps, so the sentinel includes every row on page one.
pub(crate) const JOBS_PAGE_SQL: &str = concat!(
    job_rows_sql!(),
    r#"WHERE queue = $1
         AND (enqueued_at, id) < (COALESCE($2::timestamptz, 'infinity'),
                                  COALESCE($3::uuid, '00000000-0000-0000-0000-000000000000'))
       ORDER BY enqueued_at DESC, id DESC
       LIMIT $4"#
);

// Merge a bounded run for each kind and status before fetching any documents. With just one status in
// the statistics, PostgreSQL can drop an equality-constrained status from the sort order and choose
// jobs_page_idx, scanning the entire queue for an absent status. A closed, single-value range keeps status
// in the ordering, matching the kind-qualified index even in a generic plan. A name filter needs the same, but
// not as a range: PostgreSQL assumes a range matches 0.5% of rows however many names there are, and with a thousand
// names over many queues it chose an index that reads the queue's whole history for each status. A one-element
// array keeps the name in the ordering too, and is estimated from the real number of names.
macro_rules! job_page_keys_sql {
    ($kinds:literal, $statuses:literal, $name:literal, $order:literal, $at:literal, $id:literal, $limit:literal) => {
        concat!(
            "WITH keys AS (
                SELECT k.enqueued_at, k.id
                FROM pg_catalog.unnest(",
            $kinds,
            ") AS kinds(kind)
                CROSS JOIN pg_catalog.unnest(",
            $statuses,
            "::text[]) AS requested(status)
                CROSS JOIN LATERAL (
                    SELECT j.enqueued_at, j.id FROM pgqueue.jobs AS j
                    WHERE j.queue = $1 AND j.kind = kinds.kind ",
            $name,
            "
                      AND j.status BETWEEN requested.status AND requested.status
                      AND (j.enqueued_at, j.id) < (COALESCE(",
            $at,
            "::timestamptz, 'infinity'),
                                                   COALESCE(",
            $id,
            "::uuid, '00000000-0000-0000-0000-000000000000'))
                    ORDER BY ",
            $order,
            "j.status, j.enqueued_at DESC, j.id DESC LIMIT ",
            $limit,
            "
                ) k
                ORDER BY k.enqueued_at DESC, k.id DESC LIMIT ",
            $limit,
            "
            ) "
        )
    };
}
#[cfg(feature = "dashboard")]
pub(crate) use job_page_keys_sql;

// LIMIT 1 keeps the planner from joining the keys to a sequential scan of the jobs table.
macro_rules! filtered_jobs_page_sql {
    ($name:literal, $order:literal) => {
        concat!(
            job_page_keys_sql!("ARRAY['job','cron']", "$5", $name, $order, "$2", "$3", "$4"),
            "SELECT jobs.* FROM keys CROSS JOIN LATERAL (",
            job_rows_sql!(),
            "WHERE id = keys.id LIMIT 1) AS jobs ORDER BY keys.enqueued_at DESC, keys.id DESC"
        )
    };
}

pub(crate) const JOBS_BY_STATUS_SQL: &str = filtered_jobs_page_sql!("", "");
pub(crate) const JOBS_BY_NAME_SQL: &str = filtered_jobs_page_sql!("AND j.name = ANY(ARRAY[$6])", "j.name, ");

macro_rules! workers_page_sql {
    ($columns:literal, $limit:literal) => {
        concat!(
            "SELECT id, queue, ",
            $columns,
            r#", started_at, heartbeat_at, expires_at
             FROM pgqueue.workers
             WHERE queue = $1 AND expires_at > now()
               AND (started_at, id) > (COALESCE($2::timestamptz, '-infinity'),
                                       COALESCE($3::uuid, '00000000-0000-0000-0000-000000000000'))
             ORDER BY started_at, id LIMIT "#,
            $limit
        )
    };
}
pub(crate) const WORKERS_PAGE_SQL: &str = workers_page_sql!("stats, metadata", "$4");
#[cfg(feature = "dashboard")]
pub(crate) const DASHBOARD_WORKERS_PAGE_SQL: &str =
    workers_page_sql!("left(stats::text, $4 + 1) AS stats, left(metadata::text, $4 + 1) AS metadata", "$5");

/// The purge. The delete matches the doomed rows by id alone, for the reasons
/// the claim's update does (see [`DEQUEUE_CLAIM_SQL`]). Nothing can claim a row
/// between the two steps: `doomed` holds each row it returns `FOR UPDATE` until
/// this statement commits, having re-verified `queued` on its latest version
/// first. Re-checking `status = 'queued'` in the delete only gave the planner
/// the queued-only partial indexes to read its target through, and under
/// statistics that put the queued set at about a row — the moment a runaway
/// producer's backlog lands is exactly that moment — it scanned every queued
/// row of every queue and compared each against the whole doomed batch, on
/// every call of the loop that empties a queue.
pub(crate) const PURGE_QUEUED_JOBS_SQL: &str = r#"
            WITH doomed AS (
                SELECT id FROM pgqueue.jobs
                WHERE queue = $1 AND status = 'queued'
                  AND ($2::text IS NULL OR name = $2)
                ORDER BY scheduled_at, id
                LIMIT $3
                FOR UPDATE SKIP LOCKED
            ),
            deleted AS (
                DELETE FROM pgqueue.jobs j
                WHERE j.id = ANY (ARRAY(SELECT id FROM doomed))
                RETURNING j.id
            )
            SELECT count(*) FROM deleted
            "#;

/// When the oldest job ready in queue `$1` last became ready, as a scalar
/// subquery. [`Database::counts`] and the dashboard's queue signals both report
/// it, so they share it.
///
/// Its due time is not that. A requeue without a delay — a retry under the
/// default zero `retry_delay`, a shutdown, the sweeper taking back an abandoned
/// attempt, an unacknowledged claim resolved — keeps the row's `scheduled_at` on
/// purpose, because that is its place at the head of the queue, and stamps
/// `touched_at` instead. Read as readiness, the due time made a job that failed
/// after a 45-minute attempt and was ready again a moment ago report 45 minutes
/// of backlog latency, and every deploy that put in-flight work back look like a
/// stall. Every insert leaves `touched_at` NULL, the claim stamps it, and both
/// requeue statements stamp it again, so for a `queued` row the later of the two
/// is when it last became ready.
///
/// No index orders a queue by that, and a `min()` over every ready row costs the
/// whole backlog. So this walks `jobs_dashboard_ready_idx` in `(scheduled_at,
/// id)` order carrying the running minimum, and stops at the first row due no
/// earlier than it: no row is ready before it is due, so nothing further on can
/// lower the answer. That reads the requeued rows waiting ahead of the answer and
/// one more — normally a handful, since a requeued row is first in line and
/// claimed next. Never more than 1,001: the last row read stands in with its due
/// time for everything after it, which can only make the answer earlier than the
/// truth, so a queue holding more requeued rows than that reports its latency
/// high rather than hiding a backlog, and the statement stays bounded however the
/// rows are shaped.
macro_rules! oldest_ready_at_sql {
    () => {
        r#"(
                WITH RECURSIVE walk AS (
                    -- `GREATEST` skips a NULL, so a row never put back is ready when it is due.
                    (SELECT j.scheduled_at, j.id, 1 AS rows_read,
                            GREATEST(j.scheduled_at, j.touched_at) AS ready_at
                     FROM pgqueue.jobs j
                     WHERE j.queue = $1 AND j.status = 'queued' AND j.scheduled_at <= now()
                     ORDER BY j.scheduled_at, j.id
                     LIMIT 1)
                    UNION ALL
                    SELECT n.scheduled_at, n.id, walk.rows_read + 1,
                           LEAST(walk.ready_at, CASE WHEN walk.rows_read < 1000
                                                     THEN GREATEST(n.scheduled_at, n.touched_at)
                                                     ELSE n.scheduled_at END)
                    FROM walk
                    CROSS JOIN LATERAL (
                        SELECT j.scheduled_at, j.id, j.touched_at
                        FROM pgqueue.jobs j
                        WHERE j.queue = $1 AND j.status = 'queued' AND j.scheduled_at <= now()
                          AND (j.scheduled_at, j.id) > (walk.scheduled_at, walk.id)
                          AND j.scheduled_at < walk.ready_at
                        ORDER BY j.scheduled_at, j.id
                        LIMIT 1
                    ) n
                    WHERE walk.ready_at > walk.scheduled_at
                )
                SELECT min(ready_at) FROM walk
            )"#
    };
}
// For the dashboard's statement; `counts` below reaches the macro textually.
#[cfg(feature = "dashboard")]
pub(crate) use oldest_ready_at_sql;

impl Database {
    pub(crate) async fn jobs_page(
        &self,
        status: Option<&str>,
        name: Option<&str>,
        limit: i64,
        before: Option<JobCursor>,
    ) -> Result<Vec<JobRow>, Error> {
        let (before_enqueued_at, before_id) = before.map(|cursor| (cursor.enqueued_at.to_sqlx(), cursor.id)).unzip();
        let sql = match (status, name) {
            (_, Some(_)) => JOBS_BY_NAME_SQL,
            (Some(_), None) => JOBS_BY_STATUS_SQL,
            (None, None) => JOBS_PAGE_SQL,
        };
        let all = JobStatus::ALL.map(JobStatus::as_str);
        self.fetch_rows(|| {
            let mut query = sqlx::query(sql).bind(&self.name).bind(before_enqueued_at).bind(before_id).bind(limit);
            if status.is_some() {
                query = query.bind(status.as_slice());
            } else if name.is_some() {
                query = query.bind(all.as_slice());
            }
            if let Some(name) = name {
                query = query.bind(name);
            }
            query
        })
        .await
    }

    /// Five independent scalar aggregates, not five `FILTER`s over one scan.
    /// A shared `FROM pgqueue.jobs WHERE queue = $1` is a sequential scan of
    /// the queue's whole retained history — overwhelmingly `complete` rows,
    /// which no counter here reports — so its cost grew with throughput times
    /// retention, and was unbounded under `JobRetention::Forever`. Split, each
    /// counter carries its own status predicate and every one of them is served
    /// by an existing index rather than by that scan. Which index is the
    /// planner's choice, not this statement's; measured on PostgreSQL 18.4
    /// under `force_generic_plan` over 150,000 retained rows in one queue
    /// (140,000 `complete`, 6,000 `queued` split evenly between due and future,
    /// 500 `running`, 2,000 `failed`, 1,500 `aborted`, across 50 job names), it
    /// picks `jobs_dequeue_idx` for the ready `queued` half, `jobs_active_idx`
    /// for `running`, `jobs_dashboard_ready_idx` for the future-scheduled half,
    /// `jobs_dashboard_terminal_idx` for both `failed` and `aborted`. One
    /// statement is one snapshot and one `now()`, so the halves still partition
    /// the `queued` rows exactly as the single scan did. `oldest_ready_at` is
    /// [`oldest_ready_at_sql!`]'s bounded walk of `jobs_dashboard_ready_idx`.
    ///
    /// Its transaction has it planned for each call. A plan cached while the table was nearly empty scans it, and that
    /// walk then scanned it once a step: eleven seconds with 1,000 requeued rows ahead of a 100,000-row burst.
    pub(crate) async fn counts(&self) -> Result<QueueCounts, Error> {
        const COUNTS_SQL: &str = concat!(
            r#"
            SELECT
                (SELECT COUNT(*) FROM pgqueue.jobs
                  WHERE queue = $1 AND status = 'queued'
                    AND scheduled_at <= now()) AS queued,
                (SELECT COUNT(*) FROM pgqueue.jobs
                  WHERE queue = $1 AND status IN ('running', 'aborting')) AS running,
                (SELECT COUNT(*) FROM pgqueue.jobs
                  WHERE queue = $1 AND status = 'queued'
                    AND scheduled_at > now()) AS scheduled,
                (SELECT COUNT(*) FROM pgqueue.jobs
                  WHERE queue = $1 AND status = 'failed') AS failed,
                (SELECT COUNT(*) FROM pgqueue.jobs
                  WHERE queue = $1 AND status = 'aborted') AS aborted,
                "#,
            oldest_ready_at_sql!(),
            r#" AS oldest_ready_at
            "#
        );
        self.run_statement(&Patience::default(), || {
            let query = sqlx::query_as::<_, QueueCounts>(COUNTS_SQL).bind(&self.name);
            async move |connection: &mut PgConnection| query.fetch_one(connection).await
        })
        .await
    }

    /// Deletes up to `limit` queued jobs of this queue, oldest due first, and
    /// returns how many went. `name` narrows the purge to one job name.
    /// Rows another transaction holds locked — a claim in flight — are skipped
    /// rather than waited for; see [`PURGE_QUEUED_JOBS_SQL`] for why the delete
    /// itself matches by id alone.
    pub(crate) async fn purge_queued_jobs(&self, name: Option<&str>, limit: u32) -> Result<u64, Error> {
        if limit == 0 {
            return Err(Error::Config("purge limit must be at least one job".into()));
        }
        // An hour, for a purge of many millions of rows.
        let patience = Patience { work: self.io_timeout() * 360, ..Patience::default() };
        let deleted = self
            .run_statement(&patience, || {
                let purge = sqlx::query_scalar::<_, i64>(PURGE_QUEUED_JOBS_SQL)
                    .bind(&self.name)
                    .bind(name)
                    .bind(i64::from(limit));
                async move |connection: &mut PgConnection| purge.fetch_one(connection).await
            })
            .await?;
        Ok(u64::try_from(deleted).unwrap_or_default())
    }

    pub(crate) async fn workers_page(&self, limit: i64, after: Option<WorkerCursor>) -> Result<Vec<WorkerInfo>, Error> {
        let (after_started_at, after_id) = after.map(|cursor| (cursor.started_at, cursor.id)).unzip();
        self.fetch_rows(|| {
            sqlx::query(WORKERS_PAGE_SQL)
                .bind(&self.name)
                .bind(after_started_at.map(|timestamp| timestamp.to_sqlx()))
                .bind(after_id)
                .bind(limit)
        })
        .await
    }

    pub(crate) async fn write_worker_info(
        &self,
        worker_id: Uuid,
        stats: Value,
        metadata: Option<Value>,
        ttl: Duration,
        intake: LeaseIntake,
    ) -> Result<(), Error> {
        validate_worker_info(&stats, metadata.as_ref(), ttl)?;
        let written = self
            .run_statement(&Patience::default(), || {
                let query = self.worker_info_query(worker_id, stats.clone(), metadata.clone(), ttl, intake);
                async move |connection: &mut PgConnection| upsert_lease(connection, query).await
            })
            .await?;
        worker_info_written(worker_id, written)
    }

    /// [`Database::write_worker_info`] as a worker writes its own lease on the pool — at startup, through its
    /// shutdown, and for a heartbeat that could not open a connection of its own (see
    /// [`Database::renew_worker_lease`]): the write is held to `deadline` once it has a connection — on the client,
    /// and on the server for its wait on the lease row's lock (see [`WriteDeadline`]).
    ///
    /// Each part of that answers a way a lease write kept a heartbeat from landing. A deadline counted from before
    /// the pool handed a connection over abandoned a write that was merely queued, and the pool is fair, so the retry
    /// went to the back of the queue: with every acquire waiting longer than the deadline but within the acquire
    /// timeout every other worker operation tolerates, no heartbeat ever landed — so a connection is still waited for
    /// under the pool's `acquire_timeout` alone. And a write abandoned on the client alone, behind an operator's
    /// transaction holding the lease row, kept its connection until that transaction ended, so a retrying loop parked
    /// one more pooled connection per retry until none was left. A write that does not come back closes its connection
    /// rather than leaving sqlx to ping it on the way back into the pool.
    pub(crate) async fn write_worker_lease_within(
        &self,
        worker_id: Uuid,
        stats: Value,
        metadata: Option<Value>,
        ttl: Duration,
        intake: LeaseIntake,
        deadline: Duration,
    ) -> Result<(), Error> {
        validate_worker_info(&stats, metadata.as_ref(), ttl)?;
        let query = self.worker_info_query(worker_id, stats, metadata, ttl, intake);
        let mut connection = match intake {
            LeaseIntake::Closed => self.acquire_for_shutdown().await?,
            LeaseIntake::Open | LeaseIntake::Reopen => self.acquire().await?,
        };
        let deadline =
            WriteDeadline { at: tokio::time::Instant::now() + deadline, exceeded: LEASE_WRITE_DEADLINE_EXCEEDED };
        let written = tokio::time::timeout_at(deadline.at, write_lease_on(connection.connection(), deadline, query))
            .await
            .unwrap_or(Err(Error::WorkerTask(deadline.exceeded)));
        // Pooled again only once the write has committed. After any other outcome, the connection may still be inside
        // its transaction, or never answer the ping sqlx runs before pooling it.
        if written.is_ok() {
            connection.disarm();
        }
        worker_info_written(worker_id, written?)
    }

    /// One periodic heartbeat of a worker's lease: [`Database::write_worker_lease_within`] on `lease`, a connection of
    /// the heartbeat loop's own outside the pool, with opening it counted against `deadline` as well. A heartbeat that
    /// does not land discards the connection, and the next opens a fresh one; see `worker::heartbeat_deadline` for why
    /// the pool could not hold a heartbeat to its deadline. The connection is also replaced once it has been open for
    /// [`lease_connection_lifetime`], so the lease outlives the pool's ability to connect by at most that long.
    ///
    /// Only a connection that cannot be opened — a server or role out of connections, a proxy refusing one more, or
    /// queueing it — or whose write the server refuses sends the heartbeat to the pool instead. The refusal is a pool's
    /// whose `after_connect` hook sets up its sessions, with a `SET ROLE` for one: the hook does not run on this
    /// connection. The lease is what keeps this worker's attempts its own,
    /// and a worker whose pool still works has to keep it whatever happens to one more connection; the next heartbeat
    /// tries to open one again. On the pool, the heartbeat is the pool path's own: it waits its turn for a connection,
    /// and its write then gets a whole `deadline`, whatever opening the refused connection took.
    #[expect(clippy::too_many_arguments, reason = "the lease write's own arguments, and the connection to make it on")]
    pub(crate) async fn renew_worker_lease(
        &self,
        lease: &mut LeaseConnection,
        worker_id: Uuid,
        stats: Value,
        metadata: Option<Value>,
        ttl: Duration,
        intake: LeaseIntake,
        deadline: Duration,
    ) -> Result<(), Error> {
        validate_worker_info(&stats, metadata.as_ref(), ttl)?;
        // The lease's connection is opened from the pool's options rather than taken from it, so it would go on
        // renewing a lease a closed pool can no longer do any work under.
        if self.pool.is_closed() {
            lease.discard();
            return Err(Error::Db(sqlx::Error::PoolClosed));
        }
        let bound =
            WriteDeadline { at: tokio::time::Instant::now() + deadline, exceeded: LEASE_WRITE_DEADLINE_EXCEEDED };
        if std::mem::take(&mut lease.writing)
            || lease.opened_at.is_some_and(|opened| opened.elapsed() >= lease_connection_lifetime(&self.pool))
        {
            lease.discard();
        }
        let connection = match lease.connection.take() {
            Some(connection) => connection,
            // Half the deadline, so that one the server will not serve leaves the pool the rest.
            None => match self.open_connection(deadline / 2).await {
                Ok(connection) => {
                    lease.opened_at = Some(tokio::time::Instant::now());
                    connection
                }
                Err(error) => {
                    lease.refused(&self.name, worker_id, &error);
                    return self.write_worker_lease_within(worker_id, stats, metadata, ttl, intake, deadline).await;
                }
            },
        };
        let query = self.worker_info_query(worker_id, stats.clone(), metadata.clone(), ttl, intake);
        // Back in `lease` while it writes, so that a heartbeat dropped mid-write leaves it for `writing` to find, and
        // for dropping `lease` to close gracefully.
        let connection = lease.connection.insert(connection);
        lease.writing = true;
        let written = tokio::time::timeout_at(bound.at, write_lease_on(connection, bound, query))
            .await
            .unwrap_or(Err(Error::WorkerTask(bound.exceeded)));
        lease.writing = false;
        match written {
            Ok(written) => {
                lease.used(&self.name, worker_id);
                worker_info_written(worker_id, written)
            }
            Err(error @ Error::Db(sqlx::Error::Database(_))) => {
                lease.discard();
                lease.refused(&self.name, worker_id, &error);
                self.write_worker_lease_within(worker_id, stats, metadata, ttl, intake, deadline).await
            }
            Err(error) => {
                lease.discard();
                Err(error)
            }
        }
    }

    /// Opens a connection of the worker's own from the pool's connect options, for its heartbeats
    /// ([`Database::renew_worker_lease`]) or its shutdown's refunds, and has it answer once, all within `within`.
    /// Accepting a connection is not serving it: a session-mode proxy out of server connections logs a client in and
    /// then queues it at its first statement, which a heartbeat must not find out only by waiting out its whole
    /// deadline.
    pub(crate) async fn open_connection(&self, within: Duration) -> Result<PgConnection, Error> {
        let open = async {
            // Whoever closed the pool is done with the database.
            if self.pool.is_closed() {
                return Err(sqlx::Error::PoolClosed);
            }
            let mut connection = self.pool.connect_options().connect().await?;
            connection.ping().await?;
            Ok::<_, sqlx::Error>(connection)
        };
        match tokio::time::timeout(within, open).await {
            Ok(opened) => Ok(opened?),
            Err(_) => Err(Error::WorkerTask("opening a connection of the worker's own exceeded its deadline")),
        }
    }

    /// The lease upsert both lease writers bind.
    fn worker_info_query(
        &self,
        worker_id: Uuid,
        stats: Value,
        metadata: Option<Value>,
        ttl: Duration,
        intake: LeaseIntake,
    ) -> LeaseUpsert<'_> {
        // ON CONFLICT evaluates its SET list after taking the row lock. An insert can also wait
        // for a concurrent delete to commit or a competing insert to roll back, after VALUES
        // has already evaluated its timestamps. Refresh a delayed insert under the same lock
        // before making it visible. Lease durations are stored at millisecond precision.
        sqlx::query_as(
            r#"
            INSERT INTO pgqueue.workers (id, queue, stats, metadata, expires_at, accepting, heartbeat_at)
            VALUES ($1, $2, $3, $5, clock_timestamp() + ($4::float8 * interval '1 millisecond'), $7, clock_timestamp())
            ON CONFLICT (id) DO UPDATE SET
                stats = $3, metadata = $5, heartbeat_at = clock_timestamp(),
                expires_at = clock_timestamp() + ($4::float8 * interval '1 millisecond'),
                accepting = CASE WHEN $6 THEN true ELSE pgqueue.workers.accepting END
            WHERE pgqueue.workers.queue = EXCLUDED.queue
            RETURNING id, CASE WHEN old.id IS NULL AND clock_timestamp() - heartbeat_at >= interval '1 millisecond'
                               THEN $4::bigint END
            "#,
        )
        .bind(worker_id)
        .bind(&self.name)
        .bind(stats)
        .bind(duration_to_ms(ttl))
        .bind(metadata)
        .bind(intake.reopens())
        .bind(intake.accepts_when_created())
    }

    /// When a pool has a free slot but no idle session, SQLx tries to open a new connection. A refusal can then
    /// lose both the intake close and the final expiry while healthy sessions are still finishing their work.
    /// Give those sessions up to half a second to return, without opening more connections or extending the
    /// caller's shutdown deadline.
    async fn acquire_for_shutdown(&self) -> Result<PoolConnectionGuard, sqlx::Error> {
        let wait = self.pool.options().get_acquire_timeout().min(Duration::from_millis(500));
        let until = tokio::time::Instant::now() + wait;
        let error = match self.acquire().await {
            Ok(connection) => return Ok(connection),
            Err(error) => error,
        };
        while self.pool.size() > 0 && !self.pool.is_closed() && tokio::time::Instant::now() < until {
            if let Some(idle) = self.pool.try_acquire() {
                return Ok(PoolConnectionGuard::new(idle));
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        Err(error)
    }

    /// Closes `worker_id`'s lease to new work, as a [`bounded_write`] whose wait for the lease row's lock ends on the
    /// server at `deadline`. Its callers give up on it at the same moment, and a write abandoned on the client alone
    /// stayed queued behind an outside lock on the row — an operator's `SELECT ... FOR UPDATE` — holding a pooled
    /// connection, and a server backend past the process's exit, for as long as the lock was held.
    pub(crate) async fn stop_worker_intake(
        &self,
        worker_id: Uuid,
        deadline: tokio::time::Instant,
    ) -> Result<(), Error> {
        let query = sqlx::query(
            r#"
            UPDATE pgqueue.workers SET accepting = false, heartbeat_at = now()
            WHERE id = $1 AND queue = $2
            "#,
        )
        .bind(worker_id)
        .bind(&self.name);
        let bound = WriteDeadline { at: deadline, exceeded: INTAKE_CLOSE_DEADLINE_EXCEEDED };
        let mut connection = self.acquire_for_shutdown().await?;
        bounded_write(&mut connection, bound, None, async move |connection| query.execute(connection).await).await?;
        Ok(())
    }

    /// Reads the rows behind `worker_id`'s in-flight attempts and sorts them
    /// into the three states that end an attempt early.
    ///
    /// A row whose `(attempts, worker_id)` no longer match the claim is
    /// reported as superseded: recovery took the attempt away — by requeueing
    /// the row, which clears `worker_id`, or by letting a later dequeue claim
    /// it with `attempts + 1` — so the row is queued or running for someone
    /// else. That state is neither `aborting` nor missing, and every write the
    /// displaced attempt could still make is guarded out by the same pair, so
    /// it has to be cancelled here or it keeps its processor slot until it
    /// returns on its own — never, when its timeout is disabled.
    ///
    /// Claims are matched against the rows without consuming them: the same id
    /// can arrive under two attempt numbers when this worker re-claimed a row
    /// recovery had taken from it, and the second claim must be answered from
    /// the same row as the first rather than reported missing.
    pub(crate) async fn aborting_of(
        &self,
        connection: &mut PoolConnectionGuard,
        claims: &[DatabaseAbortClaim],
        worker_id: Uuid,
    ) -> Result<DatabaseAbortPoll, Error> {
        let ids = claims.iter().map(|claim| claim.id).collect::<Vec<_>>();
        let query = sqlx::query_as::<_, AbortPollRow>(ABORT_POLL_SQL)
            .bind(&ids)
            .bind(&self.name)
            .bind(SWEPT)
            .bind(swept_marker());
        let begin = sqlx::AssertSqlSafe(self.begin_worker_sql());
        let rows = connection.guarded_query(begin, async move |conn| query.fetch_all(conn).await).await?;
        if rows.is_empty() {
            return Ok(DatabaseAbortPoll { aborting: Vec::new(), missing: claims.to_vec(), superseded: Vec::new() });
        }
        let mut aborting = Vec::new();
        let mut missing = Vec::new();
        let mut superseded = Vec::new();
        let present = rows.into_iter().map(|row| (row.id, row)).collect::<std::collections::HashMap<_, _>>();
        for claim in claims {
            match present.get(&claim.id) {
                None => missing.push(*claim),
                Some(row) if row.attempts != claim.attempts || row.worker_id != Some(worker_id) => {
                    superseded.push(*claim);
                }
                Some(row) if matches!(row.status, JobStatus::Aborting | JobStatus::Aborted) => {
                    aborting.push(DatabaseAbortingAttempt {
                        // A row already *finished* `aborted` under a live attempt was finished by recovery, not by its
                        // owner, and finishing clears the marker pair: read as a user abort, it
                        // bought the handler a cooperative grace on a row that is no longer its own.
                        swept: row.status == JobStatus::Aborted || row.swept,
                        id: row.id,
                        attempts: row.attempts,
                        reason: row.error.clone(),
                    });
                }
                // Still running as claimed: nothing to signal.
                Some(_) => {}
            }
        }
        Ok(DatabaseAbortPoll { aborting, missing, superseded })
    }

    pub(crate) async fn now(&self) -> Result<Timestamp, Error> {
        // No relation to lock, so this read needs only the cancellation guard.
        let mut connection = self.acquire().await?;
        Self::now_on(&mut connection).await
    }

    pub(crate) async fn now_on(connection: &mut PoolConnectionGuard) -> Result<Timestamp, Error> {
        let now =
            sqlx::query_scalar::<_, jiff_sqlx::Timestamp>("SELECT now()").fetch_one(connection.connection()).await?;
        connection.disarm();
        Ok(now.to_jiff())
    }
}

impl Database {
    /// Requeues an attempt the sweeper marked for abort, on behalf of the
    /// worker that still owns it. The sweeper's own recovery of an abandoned
    /// attempt goes through [`Database::retry_swept_abandoned_batch`], which
    /// carries the extra dead-owner and cooperative-window guards that path needs.
    ///
    /// The row keeps the sweeper's `swept` marker as its error, which is the
    /// accurate reason: the sweeper is what ended this attempt. A handler
    /// failure that raced it goes through [`Database::retry`], which stores that.
    ///
    /// See [`Database::finish`] for the lock policy.
    pub(crate) async fn retry_swept(&self, job: &JobRow, deadline: FinalizeMode) -> Result<bool, Error> {
        self.ensure_owns(job)?;
        let guards = DatabaseRequeueGuards {
            allow_running: false,
            allow_swept_abort: true,
            refund_attempt: false,
            close_intake: false,
        };
        let updated =
            self.requeue_guarded(AttemptGuard::from(job), None, job.next_retry_delay(), guards, deadline).await?;
        if updated {
            self.counters.record_retry();
        }
        Ok(updated)
    }

    /// Only read the body the waiter will consume. A scheduled retry can retain a large error for hours,
    /// and an unrelated JSON result from a SQL writer may be too deeply nested to decode.
    ///
    /// Without an imminent `deadline`, the read fails once it has gone unanswered for `patience`. That doubles then, in
    /// case the connection is not gone but slow to deliver a large result, until a read is answered.
    pub(crate) async fn job_outcome(
        &self,
        id: Uuid,
        for_waiter: bool,
        deadline: Option<tokio::time::Instant>,
        patience: &mut Duration,
    ) -> Result<Option<DatabaseJobOutcome>, Error> {
        // A fixed-slice refusal is a failed poll. Let wait_inner apply its usual backoff.
        let waiter_timeout = self.waiter_lock_timeout();
        let deadline = waiter_lock_deadline(deadline, waiter_timeout);
        if deadline.is_none() {
            let mut connection = self.acquire().await?;
            let query = sqlx::query_as::<_, DatabaseJobOutcome>(
                "SELECT status, attempts, awaited, result, error FROM pgqueue.job_outcome($1, $2, $3, $4)",
            )
            .bind(id)
            .bind(&self.name)
            .bind(for_waiter)
            .bind(waiter_timeout.as_millis() as i32);
            return match answer_within(*patience, query.fetch_optional(connection.connection())).await {
                Ok(outcome) => {
                    connection.disarm();
                    *patience = self.io_timeout();
                    Ok(outcome)
                }
                Err(error) => {
                    const MAX_WAIT_READ_PATIENCE: Duration = Duration::from_secs(300);
                    match &error {
                        error if is_statement_refusal(error) => connection.disarm(),
                        sqlx::Error::Io(io) if io.kind() == std::io::ErrorKind::TimedOut => {
                            *patience = patience.saturating_mul(2).min(MAX_WAIT_READ_PATIENCE.max(self.io_timeout()));
                        }
                        _ => {}
                    }
                    Err(error.into())
                }
            };
        }
        let query = sqlx::query_as::<_, DatabaseJobOutcome>(
            r#"
            SELECT status, attempts, awaited,
                   CASE WHEN $3 AND status = 'complete' THEN result END AS result,
                   CASE WHEN status = 'aborted' OR ($3 AND status = 'failed') THEN error END AS error
            FROM pgqueue.jobs WHERE id = $1 AND queue IS NOT DISTINCT FROM $2
            "#,
        )
        .bind(id)
        .bind(&self.name)
        .bind(for_waiter);
        self.query_with_deadline(deadline, async move |conn| query.fetch_optional(conn).await).await
    }

    pub(crate) async fn job(&self, id: Uuid) -> Result<Option<JobRow>, Error> {
        self.run_statement(&Patience::default(), || {
            let query = sqlx::query_as::<_, JobRow>(concat!(
                job_rows_sql!(),
                "WHERE id = $1 AND queue IS NOT DISTINCT FROM $2"
            ))
            .bind(id)
            .bind(&self.name);
            async move |connection: &mut PgConnection| query.fetch_optional(connection).await
        })
        .await
    }

    /// A sweeper-marked `aborting` row is claimed too: the sweeper's pending
    /// retry would otherwise run the job again with the abort silently
    /// dropped. Storing the reason and clearing the marker is what converts
    /// that retry intent into a user abort — every downstream requeue guard
    /// keys on the marker pair, so the row can only finish `aborted` from
    /// here. A row already `aborting` for a user abort carries no marker and
    /// is left alone.
    pub(crate) async fn abort(&self, id: Uuid, reason: &str) -> Result<bool, Error> {
        self.abort_within(id, reason, None).await
    }

    /// [`Database::abort`], with its wait for the job's row lock ended on the server at `deadline` when one is given
    /// (see [`Database::attempt_by`]), for a caller that abandons the call there — the dashboard's Abort, cut off at
    /// its request deadline. Refused the lock, or past the deadline, it leaves the job as it was.
    pub(crate) async fn abort_within(
        &self,
        id: Uuid,
        reason: &str,
        deadline: Option<tokio::time::Instant>,
    ) -> Result<bool, Error> {
        // The reason lands in the `error` column, which `text` bounds exactly
        // as `validate_finalization` describes: a NUL raises `22021` there, an
        // `Error::Db` indistinguishable from a transient failure, where every
        // other writer of the column answers `Error::Config`.
        validate_finalization(None, Some(reason))?;
        let reason = truncate_stored_error(reason);
        const ABORT_SQL: &str = r#"
            WITH candidate AS (
                SELECT id FROM pgqueue.jobs
                WHERE id = $1
                  -- Spelled so that only `id` can reach an index; see `FINISH_GUARDED_SQL`.
                  AND queue IS NOT DISTINCT FROM $3
                  AND (status IN ('queued', 'running')
                       OR (status = 'aborting' AND error = $5 AND result = $6))
                FOR UPDATE
            ), updated AS (
                UPDATE pgqueue.jobs j
                SET status = CASE WHEN status = 'queued' THEN 'aborted' ELSE 'aborting' END,
                    error = $2, touched_at = clock_timestamp(),
                    -- Unconditionally, so a `result` this abort did not write can
                    -- never be half of the sweeper's marker pair. Left in place
                    -- for a `running` row, a foreign SQL writer that had planted
                    -- `"pgqueue:swept"` there let any caller complete the pair
                    -- with `abort_job(id, "swept")` — and the sweeper then read
                    -- the operator's abort as its own recovery request and
                    -- requeued the job to run again. No library path leaves a
                    -- meaningful `result` on a `queued` or `running` row: the
                    -- insert leaves it NULL and every requeue clears it, so
                    -- clearing it here costs nothing.
                    result = NULL,
                    completed_at = CASE WHEN status = 'queued' THEN clock_timestamp() ELSE completed_at END,
                    expires_at = CASE WHEN status = 'queued' AND failed_ttl_ms IS NOT NULL
                        THEN clock_timestamp() + (failed_ttl_ms::float8 * interval '1 millisecond') ELSE expires_at END
                FROM candidate c
                WHERE j.id = c.id
                RETURNING j.id, status, awaited
            )
            SELECT status,
                   (CASE WHEN status = 'aborted' AND awaited
                         THEN pg_notify($4, '{"id":"' || id::text || '","status":"aborted"}') END) IS NULL
                       AS notify_skipped
            FROM updated
            "#;
        let row = self
            .attempt_by(deadline, || {
                let abort = sqlx::query_as::<_, AbortResult>(ABORT_SQL)
                    .bind(id)
                    .bind(reason.as_ref())
                    .bind(&self.name)
                    .bind(&self.done_channel)
                    .bind(SWEPT)
                    .bind(swept_marker());
                async move |connection: &mut PoolConnectionGuard, lock_limit| {
                    let begin = sqlx::AssertSqlSafe(begin_sql(IDLE_TRANSACTION_TIMEOUT, Some(lock_limit)));
                    let abort = async move |connection: &mut PgConnection| abort.fetch_optional(connection).await;
                    Ok(connection.guarded_query(begin, abort).await?)
                }
            })
            .await?;

        let Some(row) = row else {
            return Ok(false);
        };
        if row.status == "aborted" {
            self.counters.record_abort();
        }
        tracing::debug!(job.id = %id, status = %row.status, queue = %self.name, "abort requested");
        Ok(true)
    }

    pub(crate) async fn retry_job_occurrence(&self, id: Uuid, reason: &str) -> Result<Option<Uuid>, Error> {
        self.retry_job_occurrence_within(id, reason, None).await
    }

    /// [`Database::retry_job_occurrence`], with its lock waits ended on the server at `deadline` when one is given, as
    /// [`Database::abort_within`] ends the abort's and with the same reports. Besides the source row's lock, the retry
    /// waits for its dedupe key's, which a caller transaction that enqueued the same key holds until it ends.
    pub(crate) async fn retry_job_occurrence_within(
        &self,
        id: Uuid,
        reason: &str,
        deadline: Option<tokio::time::Instant>,
    ) -> Result<Option<Uuid>, Error> {
        // The reason is stored in the fresh occurrence's `error` column; see
        // `Database::abort` for why a NUL is refused here rather than left to
        // become a `22021`.
        validate_finalization(None, Some(reason))?;
        let reason = truncate_stored_error(reason);
        // A cron occurrence's dedupe key belongs to the schedule loop's
        // dedupe: carrying it onto a manual retry would collide with the
        // next scheduled occurrence and silently refuse the retry, so cron
        // retries run as keyless one-offs.
        const RETRY_SQL: &str = r#"
            WITH source AS MATERIALIZED (
                UPDATE pgqueue.jobs SET retried_at = now()
                WHERE id = $1
                  -- Spelled so that only `id` can reach an index; see `FINISH_GUARDED_SQL`.
                  AND queue IS NOT DISTINCT FROM $3
                  AND status IN ('complete', 'failed', 'aborted') AND retried_at IS NULL
                  -- The fresh occurrence is inserted with `max_attempts =
                  -- attempts + 1`, and `jobs_attempts_range_check` caps
                  -- `max_attempts` at 2147483646: a source already at that
                  -- ceiling has no room for the one extra attempt a retry
                  -- grants, so it is refused like any other unretryable row.
                  AND attempts < 2147483646
                RETURNING queue, name, payload,
                          CASE WHEN kind = 'cron' THEN NULL
                               ELSE dedupe_key END AS dedupe_key,
                          priority, attempts, refunds, timeout_ms, retry_delay_ms, backoff,
                          result_ttl_ms, failed_ttl_ms, meta, kind, cron_expr
            ), locked AS MATERIALIZED (
                SELECT pg_advisory_xact_lock($4,
                    hashtext(length(queue)::text || ':' || queue || dedupe_key))
                FROM source WHERE dedupe_key IS NOT NULL
            ), wall_clock AS MATERIALIZED (
                SELECT clock_timestamp() AS current
                FROM source LEFT JOIN locked ON true
            ), inserted AS (
                INSERT INTO pgqueue.jobs (
                    queue, name, payload, dedupe_key, priority, attempts, refunds,
                    max_attempts, timeout_ms, retry_delay_ms, backoff,
                    result_ttl_ms, failed_ttl_ms, scheduled_at, enqueued_at, meta, error, kind, cron_expr
                )
                -- The refunds come along with the counter they discount, so the
                -- fresh occurrence's backoff and `JobContext::attempt` continue
                -- from the attempts the source actually spent.
                SELECT queue, name, payload, dedupe_key, priority, attempts, refunds,
                       attempts + 1, timeout_ms, retry_delay_ms, backoff,
                       result_ttl_ms, failed_ttl_ms, wall_clock.current, wall_clock.current, meta, $2, kind,
                       cron_expr
                FROM source JOIN wall_clock ON true
                ON CONFLICT (queue, dedupe_key) WHERE dedupe_key IS NOT NULL
                    AND status IN ('queued', 'running', 'aborting') DO NOTHING
                RETURNING id
            )
            SELECT id, pg_notify($5, 'enqueue') IS NULL AS notified
            FROM inserted
            "#;
        let new_id = self
            .attempt_by(deadline, || {
                let retry = sqlx::query_scalar::<_, Uuid>(RETRY_SQL)
                    .bind(id)
                    .bind(reason.as_ref())
                    .bind(&self.name)
                    .bind(self.dedupe_enqueue_lock_key)
                    .bind(&self.notify_channel);
                async move |connection: &mut PoolConnectionGuard, lock_limit| {
                    let begin = begin_sql(IDLE_TRANSACTION_TIMEOUT, Some(lock_limit));
                    let mut transaction = connection.begin_transaction_with(sqlx::AssertSqlSafe(begin)).await?;
                    let new_id = retry.fetch_optional(&mut *transaction).await;
                    match &new_id {
                        Ok(Some(_)) => transaction.commit().await?,
                        // A session the server ended cannot roll back, and `new_id` says why it was ended.
                        Ok(None) => {
                            let _ = transaction.rollback().await;
                        }
                        Err(error) if is_statement_refusal(error) => {
                            let _ = transaction.rollback().await;
                        }
                        Err(_) => {}
                    }
                    Ok(new_id?)
                }
            })
            .await?;
        if new_id.is_some() {
            self.counters.record_retry();
        }
        Ok(new_id)
    }
}

impl Database {
    /// Claims jobs for a custom consumer. Like the worker path, this requires a
    /// live, accepting `pgqueue.workers` lease for `worker_id`: without one the
    /// sweeper would treat the claim as abandoned and hand the job to someone
    /// else while it is still running.
    ///
    /// The worker holds its own dequeues to a deadline. Nothing but the bound here ends a consumer's on a connection
    /// that went silent.
    pub(crate) async fn dequeue_consumer(&self, limit: i64, worker_id: Uuid) -> Result<Vec<JobRow>, Error> {
        let patience = Patience::default();
        let dequeue = self.dequeue_inner(limit, worker_id, true, false, &patience, None::<fn(Vec<JobRow>, usize)>);
        let mut dequeue = std::pin::pin!(dequeue);
        // The wait for a place in the pool is not one for an answer, and the pool ends it by itself.
        tokio::select! {
            refused = dequeue.as_mut() => return Ok(refused?.jobs),
            () = patience.progress.notified() => {}
        }
        Ok(patience.answer_within(self.answer_timeout(), dequeue).await?.jobs)
    }

    /// Claims jobs without requiring a lease. Only [`crate::__test_support`]
    /// reaches this; every supported entry point goes through a lease-checked
    /// path.
    #[cfg(feature = "_test")]
    pub(crate) async fn dequeue_unleased(&self, limit: i64, worker_id: Uuid) -> Result<Vec<JobRow>, Error> {
        let patience = Patience::default();
        Ok(self.dequeue_inner(limit, worker_id, false, false, &patience, None::<fn(Vec<JobRow>, usize)>).await?.jobs)
    }

    #[cfg(feature = "_test")]
    pub(crate) async fn dequeue_worker(&self, limit: i64, worker_id: Uuid) -> Result<DatabaseDequeueBatch, Error> {
        self.dequeue_inner(limit, worker_id, true, true, &Patience::default(), None::<fn(Vec<JobRow>, usize)>).await
    }

    /// Claims jobs for a worker and hands committed rows to `handoff` before running any post-commit availability
    /// probe, so processors start executing immediately without waiting for the probe round trip.
    pub(crate) async fn dequeue_worker_with_handoff(
        &self,
        limit: i64,
        worker_id: Uuid,
        handoff: impl FnOnce(Vec<JobRow>, usize),
    ) -> Result<DatabaseDequeueBatch, Error> {
        self.dequeue_inner(limit, worker_id, true, true, &Patience::default(), Some(handoff)).await
    }

    /// Fails the claimed rows [`decode_claimed_rows`] set aside, in the claim's transaction, so they leave the queue
    /// together with the claim that took them. A row whose document cannot be read can never run, so it is failed
    /// rather than retried, whatever attempts it has left, and its stored JSON is kept for an operator to inspect.
    async fn fail_unreadable_claims(
        &self,
        transaction: &mut Transaction<'_, Postgres>,
        worker_id: Uuid,
        unreadable: &[UnreadableClaim],
    ) -> Result<FailedClaims, sqlx::Error> {
        for claim in unreadable {
            // Public contract: production alerts match this line exactly; see `tests/log_contract_test.rs`.
            tracing::warn!(
                queue = %self.name,
                job.id = %claim.id,
                reason = %claim.reason,
                "failed a claimed job whose stored JSON this client cannot read"
            );
        }
        sqlx::query(FAIL_UNREADABLE_CLAIMS_SQL)
            .bind(unreadable.iter().map(|claim| claim.id).collect::<Vec<_>>())
            .bind(unreadable.iter().map(|claim| claim.attempts).collect::<Vec<_>>())
            .bind(unreadable.iter().map(|claim| claim.reason.as_str()).collect::<Vec<_>>())
            .bind(worker_id)
            .bind(&self.name)
            .bind(&self.done_channel)
            .execute(&mut **transaction)
            .await?;
        let transaction_id = current_transaction_id(transaction).await?;
        Ok(FailedClaims { jobs: unreadable.len(), transaction_id })
    }

    async fn dequeue_inner(
        &self,
        limit: i64,
        worker_id: Uuid,
        require_open_intake: bool,
        probe_on_underfill: bool,
        patience: &Patience,
        handoff: Option<impl FnOnce(Vec<JobRow>, usize)>,
    ) -> Result<DatabaseDequeueBatch, Error> {
        if limit <= 0 {
            return Err(Error::Config("dequeue limit must be greater than zero".into()));
        }

        let mut connection = self.acquire().await?;
        patience.progress.notify_one();
        let begin_claim_sql = self.begin_claim_sql();
        let mut transaction = connection.begin_transaction_with(sqlx::AssertSqlSafe(begin_claim_sql.clone())).await?;
        let claim = sqlx::query(DEQUEUE_CLAIM_SQL)
            .bind(&self.name)
            .bind(self.priorities.0)
            .bind(self.priorities.1)
            .bind(limit)
            .bind(worker_id)
            .bind(require_open_intake)
            .bind(self.claim_resolution_lock_key)
            // A large batch can take a slow link longer than one answer may take.
            .map(|row: PgRow| {
                patience.progress.notify_one();
                row
            })
            .fetch_all(&mut *transaction)
            .await;
        let claim = match claim {
            Ok(rows) => decode_claimed_rows(&rows),
            Err(error) => Err(error),
        };
        let claim = match claim {
            Ok((jobs, unreadable)) if unreadable.is_empty() => Ok((jobs, None)),
            Ok((jobs, unreadable)) => self
                .fail_unreadable_claims(transaction.as_transaction_mut(), worker_id, &unreadable)
                .await
                .map(|failed| (jobs, Some(failed))),
            Err(error) => Err(error),
        };
        let (mut jobs, failed) = match claim {
            Ok(claim) => claim,
            Err(error) => {
                // Return the claim failure, not the rollback's. A claim that
                // failed because the connection broke fails the rollback the
                // same way, and that second error names only the teardown —
                // propagating it would replace the one diagnostic the operator
                // needs with "connection closed". Dropping the transaction
                // rolls it back regardless, so nothing leaks by ignoring this.
                if let Err(rollback) = transaction.rollback().await {
                    tracing::debug!(queue = %self.name, error = %rollback, "dequeue rollback failed");
                }
                return Err(error.into());
            }
        };
        // When nothing was claimed, no row locks are held, so the availability probe can run in the same transaction
        // before commit and save two round trips on every empty poll.
        if probe_on_underfill && jobs.is_empty() && failed.is_none() {
            let probe = sqlx::query_as::<_, DatabaseDequeueProbe>(DEQUEUE_PROBE_SQL)
                .bind(&self.name)
                .bind(worker_id)
                .bind(self.priorities.0)
                .bind(self.priorities.1)
                .fetch_one(&mut *transaction)
                .await;
            let probe = match probe {
                Ok(probe) => probe,
                Err(error) => {
                    if let Err(rollback) = transaction.rollback().await {
                        tracing::debug!(queue = %self.name, error = %rollback, "dequeue rollback failed");
                    }
                    return Err(error.into());
                }
            };
            transaction.commit().await?;
            drop(connection);
            return Ok(DatabaseDequeueBatch {
                jobs,
                intake_open: probe.intake_open,
                work_available: probe.work_available,
                quarantined: 0,
            });
        }

        // From the moment the COMMIT is sent until these rows are returned, the
        // claim can be *ours without us knowing it*: the server may commit
        // before its acknowledgement is lost, and the decoded rows here are the
        // only record of which rows that covers. Losing them left rows owned by
        // a live, heartbeating worker that never learned of them — beyond its
        // abort loop (they are in no in-flight registry) and beyond the
        // sweeper's live-owner cooperative window alike, until the process
        // exited. The guard hands the claims to the resolver however that loss
        // happens: a commit that *returns* an error, and equally a future
        // dropped mid-commit or mid-probe — the worker's own operation deadline
        // cancels a wedged dequeue exactly there, and a custom consumer may
        // drop its dequeue future at any await. Only the return or handoff of
        // the batch, after which no await remains before callers own the jobs,
        // disarms it.
        let quarantined = failed.as_ref().map_or(0, |failed| failed.jobs);
        let mut guard = UnacknowledgedClaimGuard {
            database: self,
            worker_id,
            failed,
            claims: jobs
                .iter()
                .map(|job| DatabaseUnacknowledgedClaim {
                    id: job.id,
                    attempts: job.attempts,
                    started_at: job.started_at,
                })
                .collect(),
        };
        transaction.commit().await?;
        guard.failed = None;
        for _ in 0..quarantined {
            self.counters.record_failed();
        }
        let claimed_jobs = jobs.len();
        jobs.sort_by_key(|job| (job.priority, job.scheduled_at, job.id));
        if let Some(handoff) = handoff {
            handoff(std::mem::take(&mut jobs), quarantined);
            guard.disarm();
        }

        // The underfilled-batch probe is its own statement, run after the
        // decoded claim commits. It needs no consistency with the batch, and
        // folding it into the statement above would keep its transaction —
        // and the `FOR UPDATE` row locks it holds — open across two more scans
        // before the claim commits.
        //
        // Only the worker fetch loop consumes the probe: it drives demand from
        // `intake_open` and `work_available`. The custom-consumer path would
        // pay a second round trip per dequeue for values it never reads — and,
        // on an empty batch, turn a failure of this purely diagnostic query
        // into a hard error.
        let batch_underfilled = i64::try_from(claimed_jobs).is_ok_and(|fetched| fetched < limit);
        let probe = if probe_on_underfill && batch_underfilled {
            let probe = sqlx::query_as::<_, DatabaseDequeueProbe>(DEQUEUE_PROBE_SQL)
                .bind(&self.name)
                .bind(worker_id)
                .bind(self.priorities.0)
                .bind(self.priorities.1);
            // Keep the same slot through the probe. Returning it between transactions lets
            // a stalled pool release ping block both the probe and recovery of these claims.
            let probe = connection
                .guarded_query(sqlx::AssertSqlSafe(begin_claim_sql), async move |conn| probe.fetch_one(conn).await)
                .await;
            // The claim, or the failure of the rows it could not read, is already durable. A probe that fails now must
            // not turn it into an error: that would orphan the jobs in hand and leave the failures out of the stats.
            probe.unwrap_or_else(|error| {
                tracing::warn!(
                    queue = %self.name,
                    worker.id = %worker_id,
                    job.count = claimed_jobs + quarantined,
                    %error,
                    "post-commit dequeue probe failed; returning the committed batch"
                );
                DatabaseDequeueProbe { intake_open: true, work_available: true }
            })
        } else {
            DatabaseDequeueProbe { intake_open: true, work_available: false }
        };

        drop(connection);
        // No await remains between here and the caller receiving the batch, so
        // the committed claim can no longer be lost to a dropped future.
        guard.disarm();
        Ok(DatabaseDequeueBatch {
            jobs,
            intake_open: probe.intake_open,
            work_available: probe.work_available,
            quarantined,
        })
    }

    /// Finishes the attempt `job` names, if it still owns its row.
    ///
    /// Worker writes bound table locks before dispatch and shorten the row wait on the first attempt. A custom consumer
    /// waits as [`Database::in_lock_slices`] does. Before that, its finish goes out like a worker's in a batch of its
    /// own: one statement in place of the transaction the guarded finish needs, which nearly halves its cost on a slow
    /// link. The batch leaves out a row it would have to wait for.
    pub(crate) async fn finish(
        &self,
        job: &JobRow,
        status: JobStatus,
        result: Option<&Value>,
        error: Option<&str>,
        deadline: FinalizeMode,
    ) -> Result<bool, Error> {
        self.ensure_owns(job)?;
        validate_finalization(result, error)?;
        if let (FinalizeMode::Consumer { .. }, Some(worker_id)) = (deadline, job.worker_id) {
            let item = DatabaseFinishBatchItem {
                id: job.id,
                attempts: job.attempts,
                status,
                result_json: result.map(serde_json::to_string).transpose()?.map(Cow::Owned),
                error: error.map(str::to_owned),
            };
            match self.finish_batch(worker_id, &[item]).await {
                Ok(finished) if !finished.is_empty() => {
                    self.count_outcome(status);
                    return Ok(true);
                }
                Err(error) if leaves_in_doubt(&error) => return Err(error),
                Ok(_) | Err(Error::Db(sqlx::Error::Database(_))) => {}
                Err(error) => return Err(error),
            }
        }
        let error = error.map(truncate_stored_error);
        self.finish_with_guards(job, status, result, error.as_deref(), deadline).await
    }

    /// [`Database::finish`] for a worker result that was already validated by `validate_json_document`.
    pub(crate) async fn finish_validated(
        &self,
        job: &JobRow,
        status: JobStatus,
        result: Option<&Value>,
        error: Option<&str>,
        deadline: FinalizeMode,
    ) -> Result<bool, Error> {
        self.ensure_owns(job)?;
        validate_finalization(None, error)?;
        let error = error.map(truncate_stored_error);
        self.finish_with_guards(job, status, result, error.as_deref(), deadline).await
    }

    /// Finishes a batch of validated attempts in one statement under `SKIP LOCKED`, returning the
    /// `(id, attempts)` pairs that transitioned. Any locked or superseded row is omitted so its caller can fall back
    /// to single-row guarded finalization. Each attempt counts its own outcome once it hears of it (see
    /// [`Database::count_outcome`]).
    pub(crate) async fn finish_batch(
        &self,
        worker_id: Uuid,
        items: &[DatabaseFinishBatchItem],
    ) -> Result<Vec<(Uuid, i32)>, Error> {
        if items.is_empty() {
            return Ok(Vec::new());
        }
        let mut ids = Vec::with_capacity(items.len());
        let mut statuses = Vec::with_capacity(items.len());
        let mut results = Vec::with_capacity(items.len());
        let mut errors: Vec<Option<Cow<'_, str>>> = Vec::with_capacity(items.len());
        let mut attempts = Vec::with_capacity(items.len());
        for item in items {
            if !item.status.is_terminal() {
                return Err(Error::Config("finish requires a terminal job status".into()));
            }
            validate_finalization(None, item.error.as_deref())?;
            ids.push(item.id);
            statuses.push(item.status.as_str());
            results.push(item.result_json.as_deref());
            errors.push(item.error.as_deref().map(truncate_stored_error));
            attempts.push(item.attempts);
        }
        let error_refs = errors.iter().map(|error| error.as_deref()).collect::<Vec<_>>();
        let rows = sqlx::query_as::<_, (Uuid, i32, String)>(
            "SELECT id, attempts, status \
             FROM pgqueue.finish_batch($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11)",
        )
        .bind(&ids)
        .bind(&statuses)
        .bind(&results)
        .bind(&error_refs)
        .bind(&attempts)
        .bind(worker_id)
        .bind(&self.name)
        .bind(SWEPT)
        .bind(swept_marker())
        .bind(&self.done_channel)
        .bind(self.worker_lock_timeout().as_millis() as i32);
        let mut connection = self.acquire().await?;
        let rows = match answer_within(self.answer_timeout(), rows.fetch_all(connection.connection())).await {
            Ok(rows) => {
                connection.disarm();
                rows
            }
            Err(error) => {
                if is_statement_refusal(&error) {
                    connection.disarm();
                }
                return Err(error.into());
            }
        };
        let mut finished = Vec::with_capacity(rows.len());
        for (id, attempt, status) in rows {
            tracing::debug!(job.id = %id, status = %status, queue = %self.name, "finished");
            finished.push((id, attempt));
        }
        Ok(finished)
    }

    /// Requeues a batch of abandoned, sweeper-marked attempts in one statement.
    /// The per-row attempt and worker guards and retry delays ride along
    /// through `unnest`, exactly as phase one's abort marking does — stuckness
    /// is the marker pair itself, not re-derived here — and so does
    /// its `SKIP LOCKED`: a row another transaction holds locked waits for a
    /// later pass rather than stalling the whole batch (see the sweeper's
    /// `recover_stuck_jobs`).
    pub(crate) async fn retry_swept_abandoned_batch(
        &self,
        jobs: &[&DatabaseStuckJob],
        pass_ends: tokio::time::Instant,
    ) -> Result<Vec<Uuid>, Error> {
        if jobs.is_empty() {
            return Ok(Vec::new());
        }
        let ids = jobs.iter().map(|job| job.id).collect::<Vec<_>>();
        let attempts = jobs.iter().map(|job| job.attempts).collect::<Vec<_>>();
        let worker_ids = jobs.iter().map(|job| job.worker_id).collect::<Vec<_>>();
        let delays = jobs.iter().map(|job| duration_to_ms(job.next_retry_delay())).collect::<Vec<_>>();
        let query = sqlx::query_scalar::<_, Uuid>(
            r#"
            WITH requested AS (
                SELECT *
                FROM unnest($1::uuid[], $2::integer[], $3::uuid[], $4::bigint[])
                    AS t(id, attempts, worker_id, delay_ms)
            ),
            candidate AS (
                SELECT j.id, r.delay_ms
                FROM pgqueue.jobs j
                JOIN requested r ON r.id = j.id
                WHERE j.queue = $5
                  AND j.status = 'aborting' AND j.error = $6 AND j.result = $7
                  AND j.attempts = r.attempts
                  AND j.worker_id IS NOT DISTINCT FROM r.worker_id
                  AND j.attempts < j.max_attempts
                  -- No `pgqueue.job_is_stuck` here, deliberately: the marker
                  -- pair this WHERE already requires *is* the stuckness
                  -- adjudication, made by the pass that marked the row — and
                  -- that mark stamped `touched_at`, the clock the function's
                  -- second trigger reads, so re-deriving stuckness would hold
                  -- an untimed marked row for a further grace even after its
                  -- owner's lease row was purged. Liveness is the live-lease
                  -- exclusion below; timing is the window clause after it.
                  AND NOT EXISTS (
                      SELECT 1 FROM pgqueue.workers w
                      WHERE w.id = j.worker_id AND w.queue = j.queue
                        AND w.expires_at > now())
                  -- The cooperative window, measured from the abort mark phase
                  -- one stamped into `touched_at`: an owner whose lease row is
                  -- still on disk — lapsed is not gone — keeps the whole
                  -- `sweep_grace` from the mark to end the attempt itself,
                  -- however quickly a drain of a full batch repeats this pass.
                  -- Only a lease row the purge removed (expired at least twice
                  -- the grace ago) or that never existed skips the wait, which
                  -- is the documented owner-gone path.
                  AND (NOT EXISTS (
                          SELECT 1 FROM pgqueue.workers gone
                          WHERE gone.id = j.worker_id AND gone.queue = j.queue)
                       OR COALESCE(j.touched_at, j.started_at) + ($8::float8 * interval '1 millisecond') <= now())
                FOR UPDATE OF j SKIP LOCKED
            ),
            requeued AS (
                UPDATE pgqueue.jobs j
                SET status = 'queued',
                    scheduled_at = CASE WHEN c.delay_ms = 0 THEN j.scheduled_at
                        ELSE clock_timestamp() + (c.delay_ms::float8 * interval '1 millisecond') END,
                    completed_at = NULL, started_at = NULL,
                    -- The attempt is nobody's from here on. Clearing the owner
                    -- is what tells a presumed-dead worker that is in fact
                    -- still running the handler that the attempt was taken
                    -- from it: `attempts` is unchanged, so `aborting_of` has
                    -- nothing else to see the loss by, and the attempt would
                    -- keep its processor slot — and keep producing side
                    -- effects — until it returned on its own. A queued row
                    -- advertising an owner is wrong for the dashboard too.
                    worker_id = NULL,
                    touched_at = clock_timestamp(), expires_at = NULL, result = NULL
                -- By id alone: `candidate` holds every row it returns,
                -- re-checked on the row's latest version, so none can change
                -- before this writes it.
                FROM candidate c
                WHERE j.id = c.id
                RETURNING j.id, j.scheduled_at
            )
            -- The subquery keeps the wakeup inside this statement's
            -- transaction, so it is emitted exactly when the requeue commits,
            -- and only when a requeued row is due now — a row retried with a
            -- delay wakes nobody, as in `call_enqueue`. One wakeup is enough,
            -- because every idle fetcher re-polls on it. An uncorrelated
            -- subquery in the select list runs once for the whole batch; as a
            -- lateral join, the planner re-ran it for every requeued row.
            SELECT requeued.id,
                   (SELECT CASE WHEN bool_or(due.scheduled_at <= clock_timestamp()) THEN pg_notify($9, 'enqueue') END
                    FROM requeued due) IS NULL AS notified
            FROM requeued
            "#,
        )
        .bind(&ids)
        .bind(&attempts)
        .bind(&worker_ids as &[Option<Uuid>])
        .bind(&delays)
        .bind(&self.name)
        .bind(SWEPT)
        .bind(swept_marker())
        .bind(duration_to_ms(self.sweep_grace))
        .bind(&self.notify_channel);
        let requeued = self.end_abandoned(query, pass_ends).await?;
        for _ in &requeued {
            self.counters.record_retry();
        }
        Ok(requeued)
    }

    /// Aborts a batch of abandoned attempts in one statement. Rows whose
    /// retention deletes immediately are removed instead of updated, matching
    /// the single-row finish path. A row another transaction holds locked is
    /// skipped for a later pass, as [`Database::retry_swept_abandoned_batch`]
    /// skips one.
    pub(crate) async fn abort_stuck_abandoned_batch(
        &self,
        jobs: &[&DatabaseStuckJob],
        pass_ends: tokio::time::Instant,
    ) -> Result<Vec<Uuid>, Error> {
        if jobs.is_empty() {
            return Ok(Vec::new());
        }
        let ids = jobs.iter().map(|job| job.id).collect::<Vec<_>>();
        let attempts = jobs.iter().map(|job| job.attempts).collect::<Vec<_>>();
        let worker_ids = jobs.iter().map(|job| job.worker_id).collect::<Vec<_>>();
        let query = sqlx::query_scalar::<_, Uuid>(finish_rows_sql!(
            r#"requested AS (
                SELECT *
                FROM unnest($1::uuid[], $2::integer[], $3::uuid[])
                    AS t(id, attempts, worker_id)
            ),
            candidate AS (
                SELECT j.id, j.failed_ttl_ms AS ttl_ms
                FROM pgqueue.jobs j
                JOIN requested r ON r.id = j.id
                WHERE j.queue = $4
                  AND j.status = 'aborting'
                  AND j.attempts = r.attempts
                  AND j.worker_id IS NOT DISTINCT FROM r.worker_id
                  -- A subquery rather than a join, like the sibling batch
                  -- statements: one index lookup per row of a batch already
                  -- keyed by id, and no outer join for `FOR UPDATE OF j` to
                  -- interact with. A row carrying the sweeper's marker pair
                  -- passes on the marker alone: the mark *is* the stuckness
                  -- adjudication, and it stamped `touched_at` — the clock the
                  -- function's second trigger reads — so re-deriving stuckness
                  -- would hold an untimed marked row for a further grace even
                  -- after its owner's lease row was purged.
                  AND (pgqueue.job_is_stuck(j, $5::bigint, (
                          SELECT lease.expires_at FROM pgqueue.workers AS lease
                          WHERE lease.id = j.worker_id AND lease.queue = j.queue))
                       OR (j.error IS NOT DISTINCT FROM $7 AND j.result IS NOT DISTINCT FROM $8))
                  AND (
                      j.dedupe_key IS NULL
                      OR NOT EXISTS (
                          SELECT 1 FROM pgqueue.workers w
                          WHERE w.id = j.worker_id AND w.queue = j.queue
                            AND w.expires_at > now())
                  )
                  -- The same cooperative window the retry batch grants,
                  -- measured from the abort request in `touched_at` — the
                  -- sweeper's phase-one mark and `Queue::abort_job` both stamp
                  -- it — so an owner whose lease row is still on disk keeps the
                  -- whole `sweep_grace` to finish the abort itself before the
                  -- row is taken away.
                  AND (NOT EXISTS (
                          SELECT 1 FROM pgqueue.workers gone
                          WHERE gone.id = j.worker_id AND gone.queue = j.queue)
                       OR COALESCE(j.touched_at, j.started_at) + ($5::float8 * interval '1 millisecond') <= now())
                -- Skipped rather than waited for, as in the requeue batch.
                FOR UPDATE OF j SKIP LOCKED
            )"#,
            // Clear the sweeper's marker pair, as every terminal abort does.
            r#"status = 'aborted', result = NULL"#,
            notify_each_finished_sql!("$6", "aborted")
        ))
        .bind(&ids)
        .bind(&attempts)
        .bind(&worker_ids as &[Option<Uuid>])
        .bind(&self.name)
        .bind(duration_to_ms(self.sweep_grace))
        .bind(&self.done_channel)
        .bind(SWEPT)
        .bind(swept_marker());
        let finished = self.end_abandoned(query, pass_ends).await?;
        for id in &finished {
            self.counters.record_abort();
            tracing::debug!(job.id = %id, status = "aborted", queue = %self.name, "finished");
        }
        Ok(finished)
    }

    /// Runs `batch`, which recovers abandoned jobs, and returns their ids.
    ///
    /// The batch can commit and lose its reply with its connection. No later pass finds those jobs stuck, so nothing
    /// would ever log that they were swept, which alerts wait for.
    async fn end_abandoned(
        &self,
        batch: sqlx::query::QueryScalar<'_, Postgres, Uuid, sqlx::postgres::PgArguments>,
        pass_ends: tokio::time::Instant,
    ) -> Result<Vec<Uuid>, Error> {
        let mut connection = self.acquire().await?;
        let mut tx = connection.begin_transaction_with(sqlx::AssertSqlSafe(self.begin_worker_sql())).await?;
        let ending = async {
            let ended = batch.fetch_all(&mut *tx).await?;
            let transaction = if ended.is_empty() { None } else { Some(current_transaction_id(&mut tx).await?) };
            Ok::<_, sqlx::Error>((ended, transaction))
        };
        let (ended, transaction) = match ending.await {
            Ok(ending) => ending,
            Err(error) => {
                if is_statement_refusal(&error) {
                    let _ = tx.rollback().await;
                }
                return Err(error.into());
            }
        };
        let Some(transaction) = transaction else {
            answer_within(self.commit_patience(pass_ends), tx.commit()).await?;
            return Ok(ended);
        };
        let error = match answer_within(self.commit_patience(pass_ends), tx.commit()).await.map_err(Error::from) {
            Err(error) if leaves_in_doubt(&error) => error,
            answered => return answered.map(|()| ended),
        };
        // The question needs a place in the pool, which may have no other.
        drop(connection);
        if was_committed(&self.pool, self.io_timeout(), &transaction).await { Ok(ended) } else { Err(error) }
    }

    /// How long a pass that is cut off at `pass_ends` waits for an answer to its `COMMIT`. A connection that goes
    /// silent leaves it as long again to ask on another one what became of the transaction.
    fn commit_patience(&self, pass_ends: tokio::time::Instant) -> Duration {
        (self.io_timeout() * 3).min(pass_ends.saturating_duration_since(tokio::time::Instant::now()) / 2)
    }

    async fn finish_with_guards(
        &self,
        job: &JobRow,
        status: JobStatus,
        result: Option<&Value>,
        error: Option<&str>,
        deadline: FinalizeMode,
    ) -> Result<bool, Error> {
        if !status.is_terminal() {
            return Err(Error::Config("finish requires a terminal job status".into()));
        }
        let attempt = AttemptGuard::from(job);
        let mut unrecorded = None;
        if status == JobStatus::Complete && job.kind == "cron" {
            match self.finish_cron(attempt, result, error, deadline).await {
                // It may have been recorded all the same, which only another try can tell.
                Err(error @ Error::Db(_)) if leaves_in_doubt(&error) => return Err(error),
                // The job's outcome matters more than the record of its success, so finish the job without it when
                // there is no time to try again for a schedule somebody holds. A hurried worker has none. Neither has a
                // run retried by hand, for which `finish_cron` does not even wait once. A timeout of the session's own
                // can end the wait before the worker's bound does, and that is a database error.
                Err(error @ (Error::WorkerTask(_) | Error::Db(sqlx::Error::Database(_))))
                    if job.dedupe_key.is_none() || deadline.hurried() =>
                {
                    unrecorded = Some(error);
                }
                finished => return finished,
            }
        }
        // An owner may still finish an attempt the sweeper marked `aborting`
        // underneath it, so the guard accepts that row too: unconditionally
        // when the owner is itself reporting the abort, and otherwise only
        // while it still carries the sweeper's markers. Folding both into one
        // predicate lets the worker finish a swept attempt with one update.
        let owner_reports_abort = status == JobStatus::Aborted;

        let query = || {
            sqlx::query_as::<_, FinishResult>(FINISH_GUARDED_SQL)
                .bind(attempt.id)
                .bind(status.as_str())
                .bind(result)
                .bind(error)
                .bind(attempt.attempts)
                .bind(attempt.worker_id)
                .bind(&self.name)
                .bind(owner_reports_abort)
                .bind(SWEPT)
                .bind(swept_marker())
                .bind(&self.done_channel)
                .bind(deadline.own_bound())
        };
        let row = self.fetch_one_write(query, deadline, None).await?;
        if !row.finished && !self.recorded_before(attempt, status, error, deadline).await? {
            return Ok(false);
        }
        if let Some(error) = unrecorded {
            tracing::warn!(
                job.id = %job.id, job.name = %job.name, queue = %self.name, %error,
                "worker could not update a cron's schedule in time; its success was not recorded"
            );
        }

        self.count_outcome(status);
        tracing::debug!(job.id = %attempt.id, status = status.as_str(), queue = %self.name, "finished");
        Ok(true)
    }

    /// Counts an attempt that left its row in `status`, once the attempt hears that this was recorded.
    pub(crate) fn count_outcome(&self, status: JobStatus) {
        self.counters.record_outcome(status);
    }

    /// Whether an earlier try already left the row in `status`, the write this attempt was just `refused`. A try can
    /// commit and lose its reply with its connection. Taken for a refusal, its outcome was never counted, and a failed
    /// job never logged the line alerts match.
    ///
    /// Only a requeue clears the job's owner. Another worker may have claimed the job since, or an operator aborted it.
    ///
    /// The sweeper's marker in the place of this attempt's own `error` says that the sweeper ended the attempt, and
    /// counted that. The row does not always tell the two apart, and the outcome then counts twice: a write without an
    /// error, such as the retry of an attempt the sweeper marked, leaves the row as the sweeper does, and what became
    /// of the job since may have replaced the marker.
    async fn recorded_before(
        &self,
        attempt: AttemptGuard,
        status: JobStatus,
        error: Option<&str>,
        refused: FinalizeMode,
    ) -> Result<bool, Error> {
        if !refused.in_doubt() {
            return Ok(false);
        }
        self.query_with_deadline(refused.read_deadline(), async move |connection| {
            left_row_in(connection, &self.name, attempt, status, error.is_some()).await
        })
        .await
    }

    /// Completes a cron job and records its success on its schedule; see `pgqueue.finish_cron`.
    async fn finish_cron(
        &self,
        attempt: AttemptGuard,
        result: Option<&Value>,
        error: Option<&str>,
        deadline: FinalizeMode,
    ) -> Result<bool, Error> {
        let query = || {
            sqlx::query_as::<_, FinishResult>(FINISH_CRON_SQL)
                .bind(attempt.id)
                .bind(result)
                .bind(error)
                .bind(attempt.attempts)
                .bind(attempt.worker_id)
                .bind(&self.name)
                .bind(SWEPT)
                .bind(swept_marker())
                .bind(&self.done_channel)
                .bind(deadline.own_bound())
        };
        let finished = self.fetch_one_write(query, deadline, None).await?.finished
            || self.recorded_before(attempt, JobStatus::Complete, error, deadline).await?;
        if finished {
            self.counters.record_complete();
            tracing::debug!(job.id = %attempt.id, status = "complete", queue = %self.name, "finished");
        }
        Ok(finished)
    }

    /// See [`Database::finish`] for the lock policy.
    pub(crate) async fn retry(&self, job: &JobRow, error: &str, deadline: FinalizeMode) -> Result<bool, Error> {
        self.ensure_owns(job)?;
        validate_finalization(None, Some(error))?;
        let error = truncate_stored_error(error);
        if !job.is_retryable() {
            return Ok(false);
        }
        let delay = job.next_retry_delay();
        // `allow_swept_abort` makes this the whole retry story for a consumer
        // holding the attempt capability: a row the sweeper marked for
        // stuck-recovery mid-attempt is requeued exactly as a running one is,
        // converting the recovery request into this retry with the caller's
        // error — the same conversion the worker's own finalization performs.
        // The marker pair is what keeps a *user* abort out of reach: an
        // `aborting` row without it matches nothing here, so a cancellation is
        // never resurrected as a retry.
        let guards = DatabaseRequeueGuards {
            allow_running: true,
            allow_swept_abort: true,
            refund_attempt: false,
            close_intake: false,
        };
        let retried =
            self.requeue_guarded(AttemptGuard::from(job), Some(error.as_ref()), delay, guards, deadline).await?;
        if retried {
            self.counters.record_retry();
            // `attempt` is the spent count `delay` grew from — the number
            // `JobContext::attempt` and the worker's `job.run` span report —
            // and `claim` the raw counter the requeue was fenced on.
            tracing::debug!(
                job.id = %job.id,
                attempt = crate::job::spent_attempts(job.attempts, job.refunds),
                claim = job.attempts,
                delay_ms = duration_to_ms(delay), queue = %self.name,
                "retry scheduled"
            );
        }
        Ok(retried)
    }

    /// Requeues an attempt the worker gave up on at shutdown, refunding the
    /// attempt. `error` is stored so the reason the attempt ended stays visible.
    /// See [`Database::finish`] for the lock policy.
    pub(crate) async fn requeue_shutdown(
        &self,
        job: &JobRow,
        error: &str,
        deadline: FinalizeMode,
    ) -> Result<bool, Error> {
        // As in `retry`: refuse a reason PostgreSQL can never store here, at the
        // boundary, rather than let it become a `22021` that the shutdown drain
        // then retries until its budget runs out.
        self.ensure_owns(job)?;
        validate_finalization(None, Some(error))?;
        let error = truncate_stored_error(error);
        let guards = DatabaseRequeueGuards {
            allow_running: true,
            allow_swept_abort: true,
            refund_attempt: true,
            close_intake: true,
        };
        let retried = self
            .requeue_guarded(AttemptGuard::from(job), Some(error.as_ref()), Duration::ZERO, guards, deadline)
            .await?;
        if retried {
            self.counters.record_retry();
        }
        Ok(retried)
    }

    /// Requeues a batch of `worker_id`'s claims at shutdown in one statement, under the guards and with the refund of
    /// [`Database::requeue_shutdown`], and returns the id and attempt of each it requeued, for the caller to count as
    /// in [`Database::finish_batch`]. A row another transaction holds locked, and one the guards refuse, is left out,
    /// for the caller to give back one at a time. `own` is as in [`Database::fetch_one_write`].
    ///
    /// Of the refunds in doubt, those made already are returned as well, as in [`Database::recorded_before`]. Asked
    /// about one by one, hundreds of them outlasted the shutdown.
    pub(crate) async fn requeue_shutdown_batch(
        &self,
        refunds: &[DatabaseRefund],
        worker_id: Uuid,
        deadline: FinalizeMode,
        own: Option<&mut PgConnection>,
    ) -> Result<std::collections::HashSet<(Uuid, i32)>, Error> {
        for refund in refunds {
            validate_finalization(None, Some(&refund.error))?;
        }
        let query = || {
            sqlx::query_as::<_, (Vec<Uuid>, Vec<i32>)>(REQUEUE_SHUTDOWN_BATCH_SQL)
                .bind(refunds.iter().map(|refund| refund.id).collect::<Vec<_>>())
                .bind(refunds.iter().map(|refund| refund.attempts).collect::<Vec<_>>())
                .bind(worker_id)
                .bind(&self.name)
                .bind(refunds.iter().map(|refund| truncate_stored_error(&refund.error)).collect::<Vec<_>>())
                .bind(SWEPT)
                .bind(swept_marker())
                .bind(&self.notify_channel)
                .bind(refunds.iter().map(|refund| refund.in_doubt).collect::<Vec<_>>())
        };
        let (requeued, attempts) = self.fetch_one_write(query, deadline, own).await?;
        Ok(requeued.into_iter().zip(attempts).collect())
    }

    /// Requeues an attempt claimed by a worker with no handler for the job's
    /// name, refunding the attempt: a worker handles every job name in its
    /// queue, so a claim landing here is a contract violation — most often a
    /// rolling deploy, where a new binary enqueues a job type the not-yet
    /// replaced workers do not register. The refund keeps the bounce from
    /// spending the job's attempts (at the default `max_attempts = 1` a burnt
    /// attempt would fail the job outright), and the delay keeps the same
    /// worker from reclaiming the row in a tight loop while the fleet catches
    /// up. The stored error keeps the reason visible on the row until a worker
    /// that registers the handler picks it up. `deadline` is a worker's retried
    /// finalization's; see [`Database::finish`].
    pub(crate) async fn requeue_unhandled(&self, job: &JobRow, deadline: FinalizeMode) -> Result<bool, Error> {
        self.ensure_owns(job)?;
        // Never NUL: `JobRequest::validate` refuses NUL in names before any
        // row is written, so this error is storable by construction.
        let error = format!("no handler registered for job {:?}", job.name);
        let guards = DatabaseRequeueGuards {
            allow_running: true,
            allow_swept_abort: true,
            refund_attempt: true,
            close_intake: false,
        };
        // The job's own retry delay is not usable here: it defaults to zero,
        // which would respin the claim as fast as the fetch loop can run.
        let delay = UNHANDLED_REQUEUE_DELAY + UNHANDLED_REQUEUE_JITTER.mul_f64(rand::random::<f64>());
        self.requeue_guarded(AttemptGuard::from(job), Some(&error), delay, guards, deadline).await
    }

    /// Puts the job back to `queued` under the given guards, as one
    /// statement: the guarded update, the shutdown intake close, and the
    /// enqueue notification travel together. `error` replaces the stored error
    /// when given; a `None` keeps the sweeper's marker in place.
    ///
    /// `refund_attempt` raises `max_attempts` rather than lowering `attempts`,
    /// because `attempts` is what every guard here and in recovery matches a
    /// claim on: decrementing it would let a displaced attempt's writes land on
    /// the row again. The refund is therefore permanent and cumulative, and it
    /// shows. A job configured with three attempts that four rolling restarts
    /// caught mid-flight carries `attempts = 4, max_attempts = 7` afterwards,
    /// where an untouched job of the same configuration carries 0 and 3. What
    /// the pair *means* is unchanged — the difference is still the three tries
    /// the job was given, none of them spent on a shutdown — but neither numeral
    /// is the one it was enqueued with. The row's `refunds = 4` is what tells
    /// the two apart wherever the attempts *spent* matter: the dashboard, which
    /// shows `0/3` for both, the retry backoff and `JobContext::attempt`.
    async fn requeue_guarded(
        &self,
        attempt: AttemptGuard,
        error: Option<&str>,
        delay: Duration,
        guards: DatabaseRequeueGuards,
        deadline: FinalizeMode,
    ) -> Result<bool, Error> {
        let query = || {
            sqlx::query_as::<_, RequeueResult>(REQUEUE_GUARDED_SQL)
                .bind(attempt.id)
                .bind(duration_to_ms(delay))
                .bind(error)
                .bind(attempt.attempts)
                .bind(attempt.worker_id)
                .bind(&self.name)
                .bind(guards.refund_attempt)
                .bind(guards.allow_running)
                .bind(guards.allow_swept_abort)
                .bind(SWEPT)
                .bind(swept_marker())
                .bind(&self.notify_channel)
                .bind(guards.close_intake)
                .bind(None::<jiff_sqlx::Timestamp>)
                .bind(deadline.own_bound())
        };
        Ok(self.fetch_one_write(query, deadline, None).await?.requeued
            || self.recorded_before(attempt, JobStatus::Queued, error, deadline).await?)
    }

    pub(crate) async fn acquire(&self) -> Result<PoolConnectionGuard, sqlx::Error> {
        acquire_guarded(&self.pool, None).await
    }

    /// [`Database::acquire`] for a call with a deadline. A pool in full use until then fails it with
    /// [`Error::WaitTimeout`], as a lock does, also when the pool's own limit runs out at the same time.
    async fn acquire_by(&self, at: tokio::time::Instant) -> Result<PoolConnectionGuard, Error> {
        match acquire_guarded(&self.pool, Some(at)).await {
            Err(sqlx::Error::PoolTimedOut) if at <= tokio::time::Instant::now() => Err(Error::WaitTimeout),
            acquired => Ok(acquired?),
        }
    }

    /// Makes `attempt`, and makes it again for as long as another transaction holds a lock it needs.
    ///
    /// For the callers outside this crate, who can drop a call at any time. Its connection is closed then: returned to
    /// the pool, it would keep its slot until the dropped statement has ended, which a connection that went silent
    /// never reports. The server does not notice that while the statement waits for a lock (see
    /// [`GuardedTransaction`]), so `attempt` has it end each lock wait at the limit it is given. Between two attempts,
    /// the slot is free.
    ///
    /// An attempt that is refused a lock loses its place in the queue for it. Under one fixed limit, a call that waited
    /// for a dedupe key which others kept locked in turn never got it. So the limit doubles with each refusal, and a
    /// dropped call's statement waits on for about as long as the call itself had waited, at most.
    ///
    /// A timeout of the session's own still ends the wait as a whole, with the last refusal, and so does `deadline`,
    /// with [`Error::WaitTimeout`].
    async fn in_lock_slices<T, A>(
        &self,
        deadline: Option<tokio::time::Instant>,
        patience: &Patience,
        attempt: impl Fn() -> A,
    ) -> Result<T, Error>
    where
        A: AsyncFnOnce(&mut PoolConnectionGuard, Duration) -> Result<T, Error>,
    {
        let mut session_budget = Duration::MAX;
        let mut longest_wait = self.waiter_lock_timeout();
        loop {
            if deadline.is_some_and(|at| at <= tokio::time::Instant::now()) {
                return Err(Error::WaitTimeout);
            }
            let mut connection = match deadline {
                Some(at) => self.acquire_by(at).await?,
                None => self.acquire().await?,
            };
            let now = tokio::time::Instant::now();
            let remaining = deadline.map_or(Duration::MAX, |at| at.saturating_duration_since(now));
            if remaining.is_zero() {
                connection.disarm();
                return Err(Error::WaitTimeout);
            }
            let slice = remaining.min(session_budget).min(longest_wait);
            // The server is told whole milliseconds, and reads zero as "wait forever".
            let limit = Duration::from_millis(duration_to_ms(slice).clamp(1, i64::from(i32::MAX)) as u64);
            // An attempt can wait for several locks, one after the other.
            let silence = self.answer_timeout().max(limit.saturating_mul(6)).saturating_add(patience.work);
            let error = match patience.answer_within(silence, attempt()(&mut connection, limit)).await {
                Ok(result) => return Ok(result),
                Err(error) => error,
            };
            if leaves_in_doubt(&error)
                || !matches!(&error, Error::Db(sqlx::Error::Database(_)) | Error::Config(_) | Error::DedupeRace(_))
            {
                return Err(error);
            }
            // A trigger's NOWAIT can also report 55P03, even after a long delay. PostgreSQL
            // raises lock timeouts from ProcessInterrupts. Fail closed if a proxy omits the
            // source routine rather than guessing from elapsed time or a translated message.
            let timed_out = matches!(&error, Error::Db(sqlx::Error::Database(refusal)) if refusal
                .try_downcast_ref::<PgDatabaseError>()
                .is_some_and(|pg| pg.code() == LOCK_NOT_AVAILABLE && pg.routine() == Some("ProcessInterrupts")));
            if !timed_out {
                return Err(error);
            }
            // A COMMIT-time lock timeout or failed rollback leaves the connection armed; close it and read the
            // session's settings on a fresh connection instead of returning the slice timeout immediately.
            if connection.close_on_drop {
                drop(connection);
                connection = match deadline {
                    Some(at) => self.acquire_by(at).await?,
                    None => self.acquire().await?,
                };
            }
            // The attempt's own limit ended with its transaction, so reading `lock_timeout` back on this same
            // connection reports the session's setting. The other two each time only one attempt.
            connection.close_on_drop = true;
            let shortest = sqlx::query_scalar::<_, Option<i64>>(
                "SELECT min(ms) FILTER (WHERE ms > 0)
                 FROM pg_catalog.unnest(ARRAY['lock_timeout', 'statement_timeout', 'transaction_timeout']) AS name
                 CROSS JOIN LATERAL (
                     SELECT (extract(epoch FROM current_setting(name)::interval) * 1000.0)::bigint AS ms
                 ) AS setting",
            );
            let shortest = answer_within(self.answer_timeout(), shortest.fetch_one(connection.connection())).await?;
            connection.disarm();
            if let Some(ms) = shortest {
                session_budget = session_budget.min(Duration::from_millis(ms as u64));
            }
            if limit >= session_budget {
                return Err(error);
            }
            if slice == remaining {
                return Err(Error::WaitTimeout);
            }
            if session_budget != Duration::MAX {
                session_budget = session_budget.saturating_sub(limit);
            }
            longest_wait = longest_wait.saturating_mul(2);
        }
    }

    /// [`Database::in_lock_slices`] for one statement of a caller without a deadline. It runs in a transaction of its
    /// own, which also has it planned for the tables as they are now (see [`BEGIN_BOUNDED_TRANSACTION_SQL`]).
    async fn run_statement<T, S>(&self, patience: &Patience, statement: impl Fn() -> S) -> Result<T, Error>
    where
        S: AsyncFnOnce(&mut PgConnection) -> Result<T, sqlx::Error>,
    {
        self.in_lock_slices(None, patience, || {
            let statement = statement();
            async move |connection: &mut PoolConnectionGuard, lock_limit| {
                let begin = begin_sql(IDLE_TRANSACTION_TIMEOUT, Some(lock_limit));
                Ok(connection.guarded_query(sqlx::AssertSqlSafe(begin), statement).await?)
            }
        })
        .await
    }

    /// [`Database::run_statement`] for a query that can return many rows. A large page takes a slow link longer than
    /// [`Database::answer_timeout`], so each row that arrives gives the rest as long again.
    async fn fetch_rows<'q, T>(
        &self,
        query: impl Fn() -> sqlx::query::Query<'q, Postgres, sqlx::postgres::PgArguments>,
    ) -> Result<Vec<T>, Error>
    where
        T: for<'r> sqlx::FromRow<'r, PgRow> + Send + Unpin,
    {
        let patience = Patience::default();
        self.run_statement(&patience, || {
            let rows = query().try_map(|row| {
                patience.progress.notify_one();
                T::from_row(&row)
            });
            async move |connection: &mut PgConnection| rows.fetch_all(connection).await
        })
        .await
    }

    /// Makes `attempt` once, with each of its lock waits ended by the server at `deadline`. A lock still held then is
    /// reported as the refusal it is, and a deadline already behind the call as [`Error::WaitTimeout`], without the
    /// attempt. A connection that goes silent reports neither, so the call ends by itself some time after the last of
    /// its two lock waits could have. Without a deadline, this is [`Database::in_lock_slices`].
    async fn attempt_by<T, A>(
        &self,
        deadline: Option<tokio::time::Instant>,
        attempt: impl Fn() -> A,
    ) -> Result<T, Error>
    where
        A: AsyncFnOnce(&mut PoolConnectionGuard, Duration) -> Result<T, Error>,
    {
        let Some(at) = deadline else {
            return self.in_lock_slices(None, &Patience::default(), attempt).await;
        };
        let mut connection = self.acquire_by(at).await?;
        let remaining = at.saturating_duration_since(tokio::time::Instant::now());
        if remaining.is_zero() {
            connection.disarm();
            return Err(Error::WaitTimeout);
        }
        let silence = remaining.saturating_mul(2).saturating_add(self.io_timeout());
        answer_within(silence, attempt()(&mut connection, remaining)).await
    }

    /// A row-lock skip cannot skip a table lock. Timed reads and registrations must also end
    /// those waits on the server, even if their client has already abandoned the connection.
    pub(crate) async fn query_with_deadline<T>(
        &self,
        deadline: Option<tokio::time::Instant>,
        query: impl AsyncFnOnce(&mut PgConnection) -> Result<T, sqlx::Error>,
    ) -> Result<T, Error> {
        // Long read deadlines can outlive a disconnected client by tens of seconds. Bound
        // dashboard reads like worker queries. A waiter without an imminent deadline uses
        // a shorter slice and can retry. Neither fixed bound needs an extra round trip.
        let Some(at) = deadline else {
            let mut connection = self.acquire().await?;
            let begin = sqlx::AssertSqlSafe(self.begin_waiter_sql());
            return Ok(answer_within(self.io_timeout(), connection.guarded_query(begin, query)).await?);
        };
        let mut connection = self.acquire_by(at).await?;
        let remaining = at.saturating_duration_since(tokio::time::Instant::now());
        if remaining.is_zero() {
            connection.disarm();
            return Err(Error::WaitTimeout);
        }
        if remaining >= self.worker_lock_timeout() {
            // A connection that went silent reports no end of a lock wait.
            let read = connection.guarded_query(sqlx::AssertSqlSafe(self.begin_worker_sql()), query);
            return Ok(tokio::time::timeout_at(at, read).await.map_err(|_| Error::WaitTimeout)??);
        }
        let bound = WriteDeadline { at, exceeded: "query exceeded its lock deadline" };
        match tokio::time::timeout_at(at, bounded_write(&mut connection, bound, None, query)).await {
            Ok(Err(Error::WorkerTask(_))) | Err(_) => Err(Error::WaitTimeout),
            Ok(result) => result,
        }
    }

    /// Keep the pool slot recoverable on a silent socket and end the backend's lock waits
    /// even when the worker drops its future before receiving a reply.
    pub(crate) async fn worker_query<T>(
        &self,
        query: impl AsyncFnOnce(&mut PgConnection) -> Result<T, sqlx::Error>,
    ) -> Result<T, sqlx::Error> {
        let mut connection = self.acquire().await?;
        connection.guarded_query(sqlx::AssertSqlSafe(self.begin_worker_sql()), query).await
    }

    /// A custom consumer waits for as long as a lock is held, or its session allows. Worker retries and shutdown
    /// have a per-write deadline that may be shorter than the worker's usual lock bound,
    /// and such a write can go out on `own`, a connection from outside the pool.
    async fn fetch_one_write<'q, O>(
        &self,
        query: impl Fn() -> sqlx::query::QueryAs<'q, Postgres, O, sqlx::postgres::PgArguments>,
        deadline: FinalizeMode,
        own: Option<&mut PgConnection>,
    ) -> Result<O, Error>
    where
        O: Send + Unpin + for<'r> sqlx::FromRow<'r, PgRow>,
    {
        let write = || {
            let query = query();
            async move |connection: &mut PgConnection| query.fetch_one(connection).await
        };
        match deadline {
            FinalizeMode::Consumer { .. } => self.run_statement(&Patience::default(), write).await,
            FinalizeMode::First { .. } => Ok(self.worker_query(write()).await?),
            FinalizeMode::Bounded { deadline, lock_limit, .. } => {
                let write = write();
                if let Some(own) = own {
                    if deadline.at <= tokio::time::Instant::now() {
                        return Err(Error::WorkerTask(deadline.exceeded));
                    }
                    let transaction = own.begin_with(BEGIN_BOUNDED_TRANSACTION_SQL.as_str()).await?;
                    return bounded_write_in(transaction, deadline, Some(lock_limit), write).await.0;
                }
                let mut connection = self.acquire().await?;
                bounded_write(&mut connection, deadline, Some(lock_limit), write).await
            }
        }
    }
}

/// The dequeue claim. Every ready row of the queue is a candidate — a worker
/// handles every job name in its queue, and a claimed row with no handler is
/// given back by [`Database::requeue_unhandled`] — so one ordered walk of
/// `jobs_dequeue_idx` under `FOR UPDATE ... SKIP LOCKED` is optimal: it steps
/// over rows another claim currently holds and keeps going until the batch is
/// full. With no name predicate in the statement and no name-leading dequeue
/// index in the schema, this walk is the only *index-ordered* plan, and
/// [`BEGIN_CLAIM_TRANSACTION_SQL`] rules out the plans that sort. A plan cached
/// while the table was nearly empty would still be a sequential scan, so the
/// claim's transaction plans it afresh; see [`BEGIN_BOUNDED_TRANSACTION_SQL`].
///
/// The `UPDATE` is keyed by the batch's ids alone, as an array the primary key
/// is probed with. Repeating the walk's predicates there re-checked nothing:
/// `candidates` holds every row it returns `FOR UPDATE`, READ COMMITTED's
/// EvalPlanQual already re-verified them on the row's latest version, and no
/// other transaction can change a locked row before this statement writes it —
/// `queue` is never updated at all. What the repetition did do was hand the
/// planner the queued-only partial indexes, and `queue = $1` alone the
/// queue-leading dashboard ones, as a way to read the update's target. Whenever
/// the statistics put that set at about a row — a healthy queue's steady state,
/// a queue the last `ANALYZE` never sampled, a table never analyzed — it drove
/// the update from a scan of the whole ready backlog and re-scanned the batch
/// once per ready row, O(backlog × batch) for every claim until an `ANALYZE`
/// happened to run. An array rather than a join on `candidates`, because the
/// planner sizes an array parameter at a fixed handful of elements instead of
/// following the `LIMIT`, so a large batch cannot tip the update into hashing a
/// sequential scan of the table. `RETURNING` then yields id order, which costs
/// nothing: [`Database::dequeue_inner`] sorts the batch.
pub(crate) const DEQUEUE_CLAIM_SQL: &str = r#"
    WITH claim_lock AS MATERIALIZED (
        -- Transaction-scoped, and evaluated before any candidate row can qualify: the unacknowledged-claim resolver
        -- takes the same `(namespace, hashtext(worker_id))` pair exclusively at the top of its own transaction, so a
        -- resolver racing this statement's COMMIT is ordered behind the transaction instead of reading the pre-commit
        -- snapshot, matching nothing, and settling claims that commit then makes real — rows `running` under a worker
        -- that never learned of them.
        --
        -- Shared, because claims only need ordering against resolvers, not against each other: `SKIP LOCKED` already
        -- keeps concurrent claims apart. And tried rather than waited for, because a claim that waited here waited on
        -- whatever held the lock. A claim whose session sits idle in transaction after its COMMIT was lost holds it
        -- until the server ends that session — half a minute on, under the bound every transaction of the queue's own
        -- carries (see `BEGIN_BOUNDED_TRANSACTION_SQL`), and hours without it; the resolver for that claim queues
        -- behind it, and PostgreSQL queues every later request behind a waiting one. So every later claim of this
        -- worker waited too, was abandoned at its deadline, and kept its pooled connection, because sqlx pings a
        -- connection before pooling it again and the ping waits out the blocked statement. Refused instead, a claim
        -- takes nothing and reports an empty batch, which every caller already retries — and a resolver's queued
        -- request refusing the claims that would otherwise keep arriving is what lets it in at all; see
        -- `take_claim_resolution_lock`.
        -- Check the worker's intake lease before taking the advisory lock or locking candidate rows, so a closed or
        -- expired worker neither contends on the advisory lock nor takes transient `FOR UPDATE` locks that make
        -- healthy workers' `SKIP LOCKED` scans skip queued jobs.
        SELECT CASE
            WHEN NOT $6 OR EXISTS (
                SELECT 1 FROM pgqueue.workers worker
                WHERE worker.id = $5 AND worker.queue = $1
                  AND worker.accepting AND worker.expires_at > clock_timestamp()
            ) THEN pg_try_advisory_xact_lock_shared($7, hashtext($5::text))
            -- False, and tells the probe that follows in this transaction why the claim took nothing.
            ELSE set_config('pgqueue.claim_refused', 'lease', true) IS NULL
        END AS locked
    ),
    candidates AS (
        SELECT job.id FROM pgqueue.jobs job
        WHERE job.queue = $1 AND job.status = 'queued'
          AND job.scheduled_at <= now()
          AND job.priority BETWEEN $2 AND $3
          -- Forces `claim_lock` before the scan, and claims nothing while a resolver of this worker holds or awaits it.
          AND (SELECT locked FROM claim_lock)
        ORDER BY job.priority, job.scheduled_at, job.id
        LIMIT $4
        FOR UPDATE OF job SKIP LOCKED
    )
    UPDATE pgqueue.jobs job
    SET status = 'running', attempts = job.attempts + 1,
        -- A table lock can stall this statement after BEGIN. Start the attempt clock only
        -- when updating the locked candidates, with one timestamp for the whole claim.
        (started_at, touched_at) = (SELECT stamp, stamp FROM (SELECT clock_timestamp() AS stamp) AS claimed),
        worker_id = $5
    -- By id alone; see the statement's documentation for why nothing else is repeated here.
    WHERE job.id = ANY (ARRAY(SELECT id FROM candidates))
    RETURNING job.id, job.dedupe_key, job.queue, job.name,
              job.payload, job.status, job.priority,
              job.attempts, job.refunds, job.max_attempts, job.timeout_ms,
              job.retry_delay_ms, job.backoff,
              job.result_ttl_ms, job.failed_ttl_ms, job.scheduled_at, job.enqueued_at,
              job.started_at, job.touched_at, job.completed_at,
              job.expires_at, job.result, job.error, job.meta,
              job.worker_id, job.kind, job.cron_expr, job.retried_at
"#;

/// Checks whether a worker's intake lease is still open and whether matching queued work remains
/// ready after an empty or underfilled dequeue.
///
/// A claim that found the lease closed says so itself (`pgqueue.claim_refused`), and counts as closed whatever the
/// lease looks like here. Judged only here, a lease that lapsed between `BEGIN` and the claim, or was renewed right
/// after it, passed for open. The ready work then looked locked by someone else, and a burst gave it up as such and
/// reported a drained queue.
///
/// The claim's `ORDER BY` keeps the job read on the claim's own index, in a transaction that rules out a sort
/// ([`BEGIN_CLAIM_TRANSACTION_SQL`]), and an `EXISTS` would strip it. With no order to keep, statistics that promise
/// ready work make a scan that stops at the first match look cheapest, and with nothing ready, that scan reads the
/// whole table on every poll of an idle worker.
const DEQUEUE_PROBE_SQL: &str = r#"
    SELECT
        EXISTS (
            SELECT 1 FROM pgqueue.workers
            WHERE id = $2 AND queue = $1
              AND accepting AND expires_at > now()
        ) AND current_setting('pgqueue.claim_refused', true) IS DISTINCT FROM 'lease' AS intake_open,
        (
            SELECT job.id FROM pgqueue.jobs job
            WHERE job.queue = $1 AND job.status = 'queued'
              AND job.scheduled_at <= now()
              AND job.priority BETWEEN $3 AND $4
            ORDER BY job.priority, job.scheduled_at, job.id
            LIMIT 1
        ) IS NOT NULL AS work_available
"#;

// An uncorrelated condition evaluated before the candidate can be locked. Give the first worker write
// a short row-lock budget without another round trip. Preserve any shorter operator timeout.
macro_rules! first_write_lock_bound {
    ($first:literal) => {
        concat!(
            " AND (SELECT CASE WHEN ",
            $first,
            r#"::boolean AND
                    (current_setting('lock_timeout')::interval = interval '0'
                     OR current_setting('lock_timeout')::interval > interval '250 milliseconds')
                THEN set_config('lock_timeout', '250ms', true) IS NOT NULL
                ELSE true END)
            "#
        )
    };
}

// A column that gives a stopping worker's write one second, not the transaction's usual half minute, to be followed by
// its COMMIT. Cut off in between, it otherwise kept its rows locked past every later try, until the shutdown was over,
// and a shared refund lost hundreds of attempts that way. Set by the write itself: a session counts as idle until its
// next message has arrived in full, so in force any earlier, the second also ran while the write was sent, and a job
// whose result took longer than that to upload was never recorded. A worker that is not stopping has the time to wait
// for the rows, and handlers that block its runtime for over a second must not fail its every try.
macro_rules! stopping_commit_bound {
    ($first:literal) => {
        concat!(
            "(SELECT CASE WHEN NOT ",
            $first,
            r#"::boolean AND (idle = interval '0' OR idle > interval '1 second')
                      THEN set_config('idle_in_transaction_session_timeout', '1s', true) END
             FROM (SELECT current_setting('idle_in_transaction_session_timeout')::interval AS idle) AS setting)
                IS NULL AS commit_bound_kept"#
        )
    };
}

/// The guarded finish [`Database::finish_with_guards`] binds. One statement: the
/// guarded candidate is locked once, rows with an immediate-delete retention are
/// removed instead of updated, and the done notification fires only when a row
/// actually finished.
///
/// The candidate is found by primary key and by nothing else, so `id` is the
/// only guard written in a form an index can serve. The status guard used to be
/// written as plain comparisons, which imply `jobs_active_idx`'s predicate, and
/// whenever the statistics put the queue's in-flight rows at about one — the
/// last `ANALYZE` ran while the queue was idle, or never sampled it — that small
/// partial index was costed below the probe of a unique key, under the generic
/// plan as well as a custom one. The finish then read every in-flight row of
/// the queue and filtered on `id`: 128 buffers against the probe's 4 with 5,000
/// jobs running, on every completion until an `ANALYZE` happened to run. So
/// `status` is tested inside a `CASE`, from which the planner proves nothing.
/// And `queue` is compared with `IS NOT DISTINCT FROM` — `=`, on a column that is
/// never NULL, but in a form no index serves — because with the partial index
/// out of reach, `queue = $7` handed a custom plan for a queue the statistics
/// never sampled to whichever queue-leading index costed lowest, which read
/// every row the queue has. [`REQUEUE_GUARDED_SQL`],
/// [`ABORT_UNSETTLED_CLAIM_SQL`] and the abort poll, [`ABORT_POLL_SQL`], guard
/// the same way, for the same reason.
pub(crate) const FINISH_GUARDED_SQL: &str = finish_rows_sql!(
    // The retention that applies is the outcome's: the result clock
    // for `complete`, the failure clock for `failed` and `aborted`.
    concat!(
        r#"candidate AS (
        SELECT j.id,
               CASE WHEN $2 = 'complete' THEN j.result_ttl_ms ELSE j.failed_ttl_ms END AS ttl_ms
        FROM pgqueue.jobs j
        WHERE j.id = $1
          -- Spelled so that only `id` can reach an index; see `FINISH_GUARDED_SQL`.
          AND j.queue IS NOT DISTINCT FROM $7
          AND CASE j.status WHEN 'running' THEN true
                            WHEN 'aborting' THEN $8 OR (j.error = $9 AND j.result = $10)
                            ELSE false END
          AND j.attempts = $5 AND j.worker_id IS NOT DISTINCT FROM $6
        "#,
        first_write_lock_bound!("$12"),
        "FOR UPDATE)"
    ),
    r#"status = $2, result = $3,
            error = CASE WHEN $2 = 'complete' THEN $4 ELSE COALESCE($4, j.error) END"#,
    // The notification goes out only for a row somebody is waiting on, with the
    // JSON payload assembled inside SQL so non-awaited completions skip
    // formatting it on the client.
    concat!(
        r#"SELECT EXISTS (SELECT 1 FROM finished) AS finished,
           (SELECT pg_notify($11, '{"id":"' || finished.id::text || '","status":"' || $2 || '"}')
            FROM finished WHERE finished.awaited) IS NULL
               AS notify_skipped,
           "#,
        stopping_commit_bound!("$12")
    )
);

/// The statement [`Database::finish_cron`] binds, under the bounds of [`FINISH_GUARDED_SQL`].
const FINISH_CRON_SQL: &str = concat!(
    "SELECT pgqueue.finish_cron($1, $2, $3, $4, $5, $6, $7, $8, $9) AS finished, ",
    stopping_commit_bound!("$10"),
    " WHERE true",
    first_write_lock_bound!("$10")
);

/// The guarded requeue of one attempt, which [`Database::requeue_guarded`] and
/// the resolvers of unacknowledged claims and dropped attempts share so that
/// they cannot disagree about the guards; [`REQUEUE_SHUTDOWN_BATCH_SQL`] repeats
/// them for a batch, and has to be kept in step. It reaches the row by primary key alone, for the reason
/// [`FINISH_GUARDED_SQL`] gives.
pub(crate) const REQUEUE_GUARDED_SQL: &str = concat!(
    r#"
            WITH requeued AS (
                UPDATE pgqueue.jobs target
                SET status = 'queued',
                    -- The cap is 2147483646 (`i32::MAX - 1`), the bound
                    -- `JobConfig::validate` and the schema's
                    -- `jobs_attempts_range_check` hold every writer to, so a
                    -- refunded row still satisfies `attempts < max_attempts`
                    -- while it is queued.
                    max_attempts = CASE WHEN $7
                        THEN LEAST(max_attempts::bigint + 1, 2147483646)::integer
                        ELSE max_attempts END,
                    -- Counted only when it raised `max_attempts`: a refund at
                    -- the ceiling grants nothing, so that claim stays spent.
                    -- `attempts - refunds` is what the retry backoff and
                    -- `JobContext::attempt` count, rather than every claim.
                    refunds = CASE WHEN $7 AND max_attempts < 2147483646
                        THEN refunds + 1
                        ELSE refunds END,
                    scheduled_at = CASE WHEN $2::bigint = 0 THEN scheduled_at
                        ELSE clock_timestamp() + ($2::float8 * interval '1 millisecond') END,
                    error = COALESCE($3, target.error),
                    completed_at = NULL, started_at = NULL,
                    -- The guard below reads the pre-update row, so clearing the
                    -- owner here is safe — and required: a `queued` row that
                    -- still names the worker that gave the attempt up is wrong
                    -- for `JobRow::worker_id` and for the dashboard, which
                    -- renders it as the job's owner. Matches
                    -- `retry_swept_abandoned_batch`.
                    worker_id = NULL,
                    touched_at = clock_timestamp(), expires_at = NULL, result = NULL
                -- Lock before evaluating the delay. UPDATE alone can compute its target
                -- expressions before it waits, consuming the retry delay under contention.
                WHERE target.id = (
                    SELECT j.id FROM pgqueue.jobs j
                    WHERE j.id = $1
                      -- Spelled so that only `id` can reach an index; see `FINISH_GUARDED_SQL`.
                      AND j.queue IS NOT DISTINCT FROM $6
                      AND CASE j.status WHEN 'running' THEN $8
                                        WHEN 'aborting' THEN $9 AND j.error = $10 AND j.result = $11
                                        ELSE false END
                      AND j.attempts = $4 AND j.worker_id IS NOT DISTINCT FROM $5
                      -- The claim's own stamp, for a resolver whose claim may never have committed; see
                      -- `DatabaseUnacknowledgedClaim::started_at`. NULL for an attempt known to be committed, which the
                      -- three guards above already name uniquely.
                      AND ($14::timestamptz IS NULL OR j.started_at = $14)
                      -- A refund at the `max_attempts` ceiling cannot raise it, so
                      -- an attempt counter already there is refused rather than
                      -- requeued as a row whose next claim would violate the range
                      -- check; the callers' abort fallbacks finish such a row.
                      AND (CASE WHEN $7 THEN j.attempts < 2147483646
                           ELSE j.attempts < j.max_attempts END)
                "#,
    first_write_lock_bound!("$15"),
    r#"
                    FOR UPDATE
                )
                RETURNING target.id, target.scheduled_at
            ),
            intake_closed AS (
                UPDATE pgqueue.workers w
                SET accepting = false, heartbeat_at = now()
                -- Passed over while another session holds the lease row: waiting for it would time out the refund too.
                WHERE $13 AND w.id = (
                    SELECT lease.id FROM pgqueue.workers lease
                    WHERE lease.id = $5 AND lease.queue = $6 AND lease.accepting
                    FOR NO KEY UPDATE SKIP LOCKED
                )
                RETURNING w.id
            )
            -- A retry scheduled for later wakes nobody: the fetch loop polls on
            -- its own interval for scheduled work, and every `NOTIFY` is a
            -- cluster-wide commit serialization point (see `call_enqueue`).
            SELECT EXISTS (SELECT 1 FROM requeued) AS requeued,
                   (SELECT pg_notify($12, 'enqueue') FROM requeued WHERE requeued.scheduled_at <= clock_timestamp())
                       IS NULL AS notify_skipped,
                   EXISTS (SELECT 1 FROM intake_closed) AS intake_closed,
                   "#,
    stopping_commit_bound!("$15")
);

/// Whether an earlier write already left the job as the refused one was to leave it; see [`Database::recorded_before`].
pub(crate) const RECORDED_BEFORE_SQL: &str = r#"
    SELECT ($6 OR error IS DISTINCT FROM $5)
       AND CASE $4 WHEN 'queued' THEN attempts > $3 OR attempts = $3 AND worker_id IS NULL
                   ELSE status = $4 AND attempts = $3 AND worker_id IS NOT DISTINCT FROM $7 END
    FROM pgqueue.jobs WHERE id = $1 AND queue IS NOT DISTINCT FROM $2
"#;

/// [`REQUEUE_GUARDED_SQL`] as a stopping worker uses it, for the jobs it claimed and never started and the attempts it
/// stopped: the same guards, refund and intake close. One at a time, each in a transaction of its own, a few
/// milliseconds from PostgreSQL left hundreds of them `running` when the shutdown ran out of time, and the sweeper then
/// aborted those with no attempt to spare.
pub(crate) const REQUEUE_SHUTDOWN_BATCH_SQL: &str = concat!(
    r#"
            WITH candidate AS (
                SELECT j.id, r.error
                FROM unnest($1::uuid[], $2::integer[], $5::text[]) AS r(id, attempts, error)
                JOIN pgqueue.jobs j ON j.id = r.id
                WHERE j.queue IS NOT DISTINCT FROM $4
                  AND CASE j.status WHEN 'running' THEN true
                                    WHEN 'aborting' THEN j.error = $6 AND j.result = $7
                                    ELSE false END
                  AND j.attempts = r.attempts AND j.worker_id IS NOT DISTINCT FROM $3
                  AND j.attempts < 2147483646
                FOR UPDATE OF j SKIP LOCKED
            ),
            requeued AS (
                UPDATE pgqueue.jobs target
                SET status = 'queued',
                    max_attempts = LEAST(max_attempts::bigint + 1, 2147483646)::integer,
                    refunds = CASE WHEN max_attempts < 2147483646 THEN refunds + 1 ELSE refunds END,
                    error = candidate.error, completed_at = NULL, started_at = NULL, worker_id = NULL,
                    touched_at = clock_timestamp(), expires_at = NULL, result = NULL
                FROM candidate
                WHERE target.id = candidate.id
                RETURNING target.id, target.attempts, target.scheduled_at
            ),
            -- What an earlier write requeued before its reply was lost, as in `Database::recorded_before`.
            requeued_before AS (
                SELECT j.id, r.attempts
                FROM unnest($1::uuid[], $2::integer[], $9::boolean[]) AS r(id, attempts, in_doubt)
                JOIN pgqueue.jobs j ON j.id = r.id
                WHERE r.in_doubt AND j.queue IS NOT DISTINCT FROM $4 AND j.error IS DISTINCT FROM $6
                  AND (j.attempts > r.attempts OR j.attempts = r.attempts AND j.worker_id IS NULL)
            ),
            settled AS (
                SELECT id, attempts FROM requeued UNION ALL SELECT id, attempts FROM requeued_before
            ),
            intake_closed AS (
                UPDATE pgqueue.workers w
                SET accepting = false, heartbeat_at = now()
                WHERE w.id = (
                    SELECT lease.id FROM pgqueue.workers lease
                    WHERE lease.id = $3 AND lease.queue = $4 AND lease.accepting
                    FOR NO KEY UPDATE SKIP LOCKED
                )
            )
            SELECT ARRAY(SELECT id FROM settled ORDER BY id) AS requeued,
                   ARRAY(SELECT attempts FROM settled ORDER BY id) AS attempts,
                   (SELECT pg_notify($8, 'enqueue') FROM requeued WHERE scheduled_at <= clock_timestamp() LIMIT 1)
                       IS NULL AS notify_skipped,
                   "#,
    stopping_commit_bound!("false")
);

/// Finishes `aborted` a claim the guarded requeue refused while the row still
/// belongs to it. Two resolvers share it: the unacknowledged-commit resolver
/// reaches it at the `attempts = max_attempts = 2147483646` ceiling, where the
/// refund has nothing left to grant, and the dropped-attempt resolver reaches
/// it for an exhausted final attempt or an abort awaiting acknowledgment. The
/// sweeper's exhausted recovery finishes such rows the same way and for the
/// same reason: nothing here ever saw a handler report an error, so `failed`
/// would be a lie, and leaving the row `running` under a live owner is the
/// exact orphan both resolvers exist to prevent. The guards make it a no-op
/// for every other refusal — a row that is terminal, someone else's, or was
/// never committed matches nothing.
///
/// Every `aborting` row the claim still owns is accepted, not only one bearing
/// the sweeper's marker pair. `REQUEUE_GUARDED_SQL` runs first and takes the
/// marked ones, so what reaches here `aborting` is overwhelmingly a
/// [`Queue::abort_job`](crate::Queue::abort_job) that landed while the claim was
/// unsettled — and restricting this fallback to the marker left exactly that row
/// unreachable. Nothing settled it: the requeue refuses it by design (a user
/// abort must never come back as a retry), this abort refused it too, and the
/// sweeper cannot take it while the owner's lease is live, so it sat `aborting`
/// under a heartbeating worker that never learned it owned it — holding its
/// dedupe key against every re-enqueue and cron occurrence, answering `false` to
/// every further `abort_job`, and hanging every waiter on it, until the process
/// exited.
///
/// The stored reason survives that case. A row the sweeper marked is finished
/// under `reason`, because its marker is internal bookkeeping rather than
/// anything an operator asked for; a row an operator aborted keeps the reason
/// they gave. That is the rule
/// [`Database::finish_with_guards`] already applies to
/// `finish(Aborted, None, None)`.
async fn abort_unsettled_claim(
    transaction: &mut sqlx::PgTransaction<'_>,
    queue: &str,
    done_channel: &str,
    worker_id: Option<Uuid>,
    claim: &DatabaseUnacknowledgedClaim,
    reason: &str,
) -> Result<bool, sqlx::Error> {
    let aborted = sqlx::query_scalar::<_, Uuid>(ABORT_UNSETTLED_CLAIM_SQL)
        .bind(claim.id)
        .bind(queue)
        .bind(claim.attempts)
        .bind(worker_id)
        .bind(SWEPT)
        .bind(swept_marker())
        .bind(reason)
        .bind(done_channel)
        .bind(claim.started_at.map(|started_at| started_at.to_sqlx()))
        .fetch_optional(&mut **transaction)
        .await?;
    Ok(aborted.is_some())
}

/// The statement [`abort_unsettled_claim`] binds. Its candidate is found by
/// primary key alone, for the reason [`FINISH_GUARDED_SQL`] gives.
pub(crate) const ABORT_UNSETTLED_CLAIM_SQL: &str = finish_rows_sql!(
    r#"candidate AS (
        SELECT j.id, j.failed_ttl_ms AS ttl_ms FROM pgqueue.jobs j
        WHERE j.id = $1
          -- Spelled so that only `id` can reach an index; see `FINISH_GUARDED_SQL`.
          AND j.queue IS NOT DISTINCT FROM $2
          AND CASE j.status WHEN 'running' THEN true WHEN 'aborting' THEN true ELSE false END
          AND j.attempts = $3 AND j.worker_id IS NOT DISTINCT FROM $4
          AND ($9::timestamptz IS NULL OR j.started_at = $9)
        FOR UPDATE
    )"#,
    r#"status = 'aborted', result = NULL,
            -- The pre-update row, so this reads the reason as it stands: an
            -- operator's abort keeps it, the sweeper's marker gives way.
            error = CASE WHEN j.status = 'running' OR (j.error = $5 AND j.result = $6)
                         THEN $7 ELSE j.error END"#,
    notify_each_finished_sql!("$8", "aborted")
);

/// The statement [`Database::fail_unreadable_claims`] binds: fails the rows `$1` at the attempts `$2` they were just
/// claimed with, each with its reason in `$3`, provided worker `$4` of queue `$5` still holds them, and notifies the
/// done channel `$6` for every one somebody is waiting on.
pub(crate) const FAIL_UNREADABLE_CLAIMS_SQL: &str = finish_rows_sql!(
    r#"requested AS (
        SELECT * FROM unnest($1::uuid[], $2::integer[], $3::text[]) AS t(id, attempts, reason)
    ),
    candidate AS (
        SELECT j.id, j.failed_ttl_ms AS ttl_ms, r.reason
        FROM pgqueue.jobs j
        JOIN requested r ON r.id = j.id
        WHERE j.queue = $5 AND j.status = 'running' AND j.attempts = r.attempts AND j.worker_id = $4
        FOR UPDATE OF j
    )"#,
    r#"status = 'failed', result = NULL, error = c.reason"#,
    notify_each_finished_sql!("$6", "failed")
);

/// How long a resolver whose first try at its lock was refused waits for it
/// before giving up the attempt. Claims commit in milliseconds, and once the
/// resolver is queued no new one starts; behind a claim stuck idle in
/// transaction, this is how long each attempt refuses the worker's claims.
const CLAIM_RESOLUTION_LOCK_WAIT: Duration = Duration::from_millis(250);

/// Takes `(key, hashtext(worker_id))` exclusively for `transaction`, ordering
/// the resolver strictly after every claim transaction of `worker_id` in
/// flight. Returns `false`, holding nothing, if they have not all resolved
/// within [`CLAIM_RESOLUTION_LOCK_WAIT`].
///
/// Why strictly after: the dequeue takes this pair shared and
/// transaction-scoped inside its claiming statement, so it can be taken
/// exclusively here only once an in-flight COMMIT has resolved either way. A
/// pass that skipped this and raced the COMMIT read the pre-commit snapshot,
/// matched neither guarded statement — a snapshot row that fails a predicate is
/// skipped, not waited on — and settled claims the commit then made real: rows
/// `running` under a live worker that never learned of them. The uuid is hashed
/// as its canonical lowercase text, which is what `$5::text` yields in the
/// claim.
///
/// Why wait briefly instead of just trying the lock: both pure strategies
/// failed. Waiting without bound, the resolver queued behind a claim whose
/// session sat idle in transaction for as long as the server kept it — hours
/// under default TCP keepalives, and still half a minute under the bound every
/// transaction of the queue's own now carries (see
/// [`BEGIN_BOUNDED_TRANSACTION_SQL`]) — and PostgreSQL refuses every later
/// shared try that conflicts with a queued request, so the live worker took
/// nothing for all that time. Only ever trying, it had no
/// priority at all: it got the lock only at an instant when no claim of the
/// worker was in flight, and claims that overlap — a consumer shared between
/// tasks, against a backlog — left no such instant, so the claim it was
/// resolving sat `running` under a live lease that nothing else recovers. A
/// bounded wait has both halves: once queued, the resolver refuses new claims,
/// the ones in flight drain, and it holds the lock within milliseconds; behind
/// a stuck session it gives up after the bound, having held the worker's claims
/// off for at most that long per attempt.
async fn take_claim_resolution_lock(
    transaction: &mut sqlx::PgTransaction<'_>,
    key: i32,
    worker_id: Uuid,
) -> Result<bool, sqlx::Error> {
    match sqlx::query("SELECT pg_advisory_xact_lock($1, hashtext($2))")
        .bind(key)
        .bind(worker_id.to_string())
        .execute(&mut **transaction)
        .await
    {
        Ok(_) => Ok(true),
        Err(sqlx::Error::Database(error)) if error.code().as_deref() == Some(LOCK_NOT_AVAILABLE) => Ok(false),
        Err(error) => Err(error),
    }
}

/// How long an operation of a caller outside this crate may go unanswered, on top of [`Database::answer_timeout`].
#[derive(Default)]
struct Patience {
    /// What the operation can take before the server has anything to answer.
    work: Duration,
    /// Notified as parts of a long answer arrive. Each of them starts the wait for the rest anew.
    progress: tokio::sync::Notify,
}

impl Patience {
    /// [`answer_within`], for an answer that can arrive in parts.
    async fn answer_within<T, E: From<sqlx::Error>>(
        &self,
        timeout: Duration,
        operation: impl std::future::Future<Output = Result<T, E>>,
    ) -> Result<T, E> {
        let mut operation = std::pin::pin!(operation);
        loop {
            tokio::select! {
                // Goes around once more, to wait for as long again.
                () = self.progress.notified() => {}
                answered = answer_within(timeout, operation.as_mut()) => return answered,
            }
        }
    }
}

/// Bounds an operation on the client too: a silent connection cannot deliver the server's lock or idle timeout.
/// Callers discard failed connections through SQLx's bounded close-on-drop path instead of its potentially unbounded
/// rollback and ping cleanup.
///
/// Claim recovery resets the deadline between operations, so a large batch that keeps making progress can finish. It
/// needs the bound because a live worker's lease prevents the sweeper from recovering these claims instead.
async fn answer_within<T, E: From<sqlx::Error>>(
    timeout: Duration,
    operation: impl std::future::Future<Output = Result<T, E>>,
) -> Result<T, E> {
    match tokio::time::timeout(timeout, operation).await {
        Ok(result) => result,
        Err(_) => Err(E::from(sqlx::Error::Io(std::io::Error::new(
            std::io::ErrorKind::TimedOut,
            "the database connection stopped answering",
        )))),
    }
}

/// [`acquire_connection`], guarded.
async fn acquire_guarded(
    pool: &PgPool,
    deadline: Option<tokio::time::Instant>,
) -> Result<PoolConnectionGuard, sqlx::Error> {
    acquire_connection(pool, deadline).await.map(PoolConnectionGuard::new)
}

/// A pooled connection for one of the queue's own operations. The wait for it ends with [`sqlx::Error::PoolTimedOut`]
/// at `deadline`, if there is one, and at the pool's own limit.
pub(crate) async fn acquire_connection(
    pool: &PgPool,
    deadline: Option<tokio::time::Instant>,
) -> Result<PoolConnection<Postgres>, sqlx::Error> {
    let now = tokio::time::Instant::now();
    if deadline.is_some_and(|at| at <= now) {
        return Err(sqlx::Error::PoolTimedOut);
    }
    let pool_limit = now.checked_add(pool.options().get_acquire_timeout());
    let limit = match (deadline, pool_limit) {
        (Some(a), Some(b)) => Some(a.min(b)),
        (Some(at), None) | (None, Some(at)) => Some(at),
        (None, None) => None,
    };
    let acquire = async {
        if let Some(acquired) = acquire_unless_silent(pool).await {
            return acquired;
        }
        tracing::warn!(
            "a database connection was not ready within a second; replacing the idle ones that do not answer"
        );
        // A failover can leave all of them silent, and each cost another operation as much, so the rest are tested
        // together. They are taken first, since a sound one goes back to the pool. None gets longer than the first did,
        // because meanwhile all operations have to share the one place in the pool that the first one left.
        for idle in std::iter::from_fn(|| pool.try_acquire()).collect::<Vec<_>>() {
            return_if_sound(idle);
        }
        pool.acquire().await
    };
    match limit {
        Some(at) => tokio::time::timeout_at(at, acquire).await.unwrap_or(Err(sqlx::Error::PoolTimedOut)),
        None => acquire.await,
    }
}

/// Gives an idle connection [`SLOW_PING`] to answer a ping. It goes back to its pool if it does, and is closed if not.
fn return_if_sound(idle: PoolConnection<Postgres>) {
    let mut connection = PoolConnectionGuard::new(idle);
    tokio::spawn(async move {
        if answer_within(SLOW_PING, connection.connection().ping()).await.is_ok() {
            connection.disarm();
        }
    });
}

/// Whether `attempt` left its row in `status` (see [`Database::recorded_before`]). A row that carries the sweeper's
/// marker does not say so of an attempt that `wrote_error`.
async fn left_row_in(
    connection: &mut PgConnection,
    queue: &str,
    attempt: AttemptGuard,
    status: JobStatus,
    wrote_error: bool,
) -> Result<bool, sqlx::Error> {
    // The sweeper only writes `queued` or `aborted`, so its marker never conflicts with `complete` or `failed`.
    let skip_swept_check = !wrote_error || !matches!(status, JobStatus::Queued | JobStatus::Aborted);
    let recorded = sqlx::query_scalar::<_, bool>(RECORDED_BEFORE_SQL)
        .bind(attempt.id)
        .bind(queue)
        .bind(attempt.attempts)
        .bind(status.as_str())
        .bind(SWEPT)
        .bind(skip_swept_check)
        .bind(attempt.worker_id)
        .fetch_optional(connection)
        .await?;
    // Without a retention, finishing a job deletes its row. A requeued one may have ended either way since.
    let deletes_row = match status {
        JobStatus::Complete => attempt.retentions.result == JobRetention::DeleteImmediately,
        JobStatus::Queued => attempt.retentions.deletes_immediately(),
        _ => attempt.retentions.failed == JobRetention::DeleteImmediately,
    };
    Ok(recorded.unwrap_or(deletes_row))
}

/// `None` if the pool offered an idle connection that was not ready within [`SLOW_PING`]. A pool the application made
/// hands one out once it answers a ping, and that ping can use up the whole wait. Dropped with the wait, a silent
/// connection leaves its place to a new one.
async fn acquire_unless_silent(pool: &PgPool) -> Option<Result<PoolConnection<Postgres>, sqlx::Error>> {
    let mut acquire = std::pin::pin!(pool.acquire());
    // The second starts when this wait takes an idle connection, which leaves the pool with one fewer. Until then the
    // wait keeps its place in the queue, and a busy pool can take far longer than that to get to it. An idle connection
    // is not always there for the taking: one that was only just returned belongs to whoever has waited longest.
    let mut acquired = std::pin::pin!(std::future::poll_fn(|context| {
        let idle = pool.num_idle();
        match acquire.as_mut().poll(context) {
            Poll::Ready(acquired) => Poll::Ready(Some(acquired)),
            Poll::Pending if pool.num_idle() < idle => Poll::Ready(None),
            Poll::Pending => Poll::Pending,
        }
    }));
    loop {
        match tokio::time::timeout(SLOW_PING, &mut acquired).await {
            Ok(Some(acquired)) => return Some(acquired),
            Ok(None) => break,
            // A connection that another thread returns during the same poll hides that this wait took one. While
            // anybody is in the queue, though, the pool has none to spare. So if it has one, this wait has left the
            // queue, and what it got there is not ready yet.
            Err(_) => {
                if let Some(spare) = pool.try_acquire() {
                    return_if_sound(spare);
                    return None;
                }
            }
        }
    }
    match tokio::time::timeout(SLOW_PING, acquire).await {
        Err(_) => None,
        Ok(Err(sqlx::Error::PoolTimedOut)) if pool.options().get_acquire_timeout() <= SLOW_PING => {
            for idle in std::iter::from_fn(|| pool.try_acquire()).collect::<Vec<_>>() {
                return_if_sound(idle);
            }
            Some(Err(sqlx::Error::PoolTimedOut))
        }
        Ok(acquired) => Some(acquired),
    }
}

/// What the transaction in progress on `connection` is known by to [`was_committed`].
async fn current_transaction_id(connection: &mut PgConnection) -> Result<String, sqlx::Error> {
    sqlx::query_scalar("SELECT pg_current_xact_id()::text").fetch_one(connection).await
}

/// Whether `transaction`, whose `COMMIT` went unanswered, went through. What it wrote does not tell, because others may
/// have changed or deleted that since. Asks for as long as it takes to learn it, on one connection after another.
async fn was_committed(pool: &PgPool, io_timeout: Duration, transaction: &str) -> bool {
    let mut pause = Duration::from_millis(100);
    loop {
        let status = async {
            let mut connection = acquire_guarded(pool, None).await?;
            let status = sqlx::query_scalar::<_, Option<String>>("SELECT pg_xact_status($1::xid8)").bind(transaction);
            let status = answer_within(io_timeout, status.fetch_one(connection.connection())).await?;
            connection.disarm();
            Ok(status)
        };
        match status.await {
            // The server ends it once it has committed, noticed that its client is gone, or waited long enough.
            Ok(Some(status)) if status == "in progress" => {}
            Ok(status) => return status.is_some_and(|status| status == "committed"),
            // What cost the `COMMIT` its answer, a failover for example, can keep new connections from working too.
            // A promoting standby refuses `pg_xact_status` with 55000 until recovery ends.
            Err(Error::Db(sqlx::Error::PoolTimedOut)) => {}
            Err(Error::Db(sqlx::Error::Database(error))) if error.code().as_deref() == Some("55000") => {}
            Err(error) if leaves_in_doubt(&error) => {}
            Err(_) => return false,
        }
        tokio::time::sleep(pause).await;
        pause = (pause * 2).min(Duration::from_secs(1));
    }
}

/// Ends a pass of a recovery with the `answer` to its `COMMIT`, and returns its `connection` if there was one. If the
/// answer was lost, the server is asked whether the transaction went through, because another pass would take what this
/// one settled for what others did.
async fn end_recovery(
    context: &RecoveryContext,
    connection: PoolConnectionGuard,
    transaction_id: &str,
    answer: Result<(), sqlx::Error>,
) -> Result<Option<PoolConnectionGuard>, Error> {
    let Err(error) = answer.map_err(Error::Db) else { return Ok(Some(connection)) };
    // The pool may have no other place for a connection to ask on.
    drop(connection);
    if leaves_in_doubt(&error) && was_committed(&context.pool, context.io_timeout, transaction_id).await {
        return Ok(None);
    }
    Err(error)
}

/// Requeues, with an attempt refund, every claim in `claims` that the server
/// really did commit for `worker_id`. Only remove settled claims after commit, so an interrupted pass
/// retries intact. A retry may leave locked rows pending. Returns how many rows were
/// actually reclaimed — a claim whose commit never landed matches no row and
/// counts nothing, and a committed claim whose refund is refused at the
/// attempt ceiling is finished `aborted` instead of being abandoned.
///
/// Returns `None`, having settled nothing, while a claim transaction of
/// `worker_id` is still in flight after [`CLAIM_RESOLUTION_LOCK_WAIT`]: the
/// pass cannot run until it resolves, and the caller tries again.
async fn requeue_unacknowledged_claims(
    context: &RecoveryContext,
    worker_id: Uuid,
    claims: &mut Vec<DatabaseUnacknowledgedClaim>,
    skip_locked: bool,
    more_pending: bool,
    next_connection: &mut Option<PoolConnectionGuard>,
) -> Result<Option<u64>, Error> {
    if claims.is_empty() {
        return Ok(Some(0));
    }
    let mut requeued = 0;
    let mut aborted = 0;
    let mut connection = match next_connection.take() {
        Some(connection) => connection,
        None => acquire_guarded(&context.pool, None).await?,
    };
    let io_timeout = context.io_timeout;
    // Keep the connection guard armed through COMMIT, including cancellation after BEGIN succeeds.
    let mut transaction =
        answer_within(io_timeout, connection.connection().begin_with(BEGIN_BOUNDED_TRANSACTION_SQL.as_str())).await?;
    // Use the same bound for the advisory lock and each subsequent row lock. Holding the
    // exclusive gate while waiting for a locked job would also block this worker's claims.
    // A server can keep waiting after the client closes, so the bound has to be the transaction's.
    answer_within(io_timeout, limit_transaction_lock_wait(&mut transaction, CLAIM_RESOLUTION_LOCK_WAIT)).await?;
    if !answer_within(io_timeout, take_claim_resolution_lock(&mut transaction, context.claim_lock_key, worker_id))
        .await?
    {
        answer_within(io_timeout, transaction.rollback()).await?;
        // Claims remain pending. Even after a successful rollback, a silent release ping could retain the only pool
        // slot and prevent their next pass from starting, so keep this connection on the bounded close path too.
        return Ok(None);
    }
    // A rolled-back claim may already belong to another worker, or to a newer
    // attempt by this same worker. Never lock those rows while settling siblings.
    let mut skipped = HashSet::new();
    let mut available = HashSet::new();
    if skip_locked {
        let owned = answer_within(
            io_timeout,
            sqlx::query_as::<_, (Uuid, bool)>(
                "WITH owned AS MATERIALIZED (
                     SELECT j.id, j.attempts, j.started_at
                     FROM unnest($1::uuid[], $2::int[], $3::timestamptz[]) AS c(id, attempts, started_at)
                     JOIN pgqueue.jobs j USING (id, attempts)
                     WHERE j.queue = $4 AND j.worker_id = $5 AND j.status IN ('running', 'aborting')
                       AND (c.started_at IS NULL OR j.started_at = c.started_at)
                 ), available AS (
                     SELECT j.id FROM pgqueue.jobs j
                     JOIN owned ON j.id = owned.id
                       AND j.attempts = owned.attempts
                       AND j.started_at IS NOT DISTINCT FROM owned.started_at
                     WHERE j.queue = $4 AND j.worker_id = $5 AND j.status IN ('running', 'aborting')
                     FOR UPDATE OF j SKIP LOCKED
                 )
                 SELECT owned.id, available.id IS NOT NULL FROM owned LEFT JOIN available USING (id)",
            )
            .bind(claims.iter().map(|claim| claim.id).collect::<Vec<_>>())
            .bind(claims.iter().map(|claim| claim.attempts).collect::<Vec<_>>())
            .bind(claims.iter().map(|claim| claim.started_at.map(|at| at.to_sqlx())).collect::<Vec<_>>())
            .bind(&context.queue)
            .bind(worker_id)
            .fetch_all(&mut *transaction),
        )
        .await?;
        for (id, locked) in owned {
            if locked {
                available.insert(id);
            } else {
                skipped.insert(id);
            }
        }
    }
    for claim in claims.iter().filter(|claim| !skip_locked || available.contains(&claim.id)) {
        let row = answer_within(
            io_timeout,
            sqlx::query_as::<_, RequeueResult>(REQUEUE_GUARDED_SQL)
                .bind(claim.id)
                // The attempt never ran, so its original schedule stands.
                .bind(0i64)
                .bind(Some(UNACKNOWLEDGED_CLAIM_ERROR))
                .bind(claim.attempts)
                .bind(Some(worker_id))
                .bind(&context.queue)
                // Refund: nothing was executed, so nothing was spent.
                .bind(true)
                // The row is `running` if the commit landed, or `aborting` under
                // the sweeper's markers if recovery noticed it first; both are
                // this worker's to give back.
                .bind(true)
                .bind(true)
                .bind(SWEPT)
                .bind(swept_marker())
                .bind(&context.notify_channel)
                // The worker is alive and healthy — the lost acknowledgement was
                // the connection's, not the process's — so its intake stays open.
                .bind(false)
                .bind(claim.started_at.map(|started_at| started_at.to_sqlx()))
                .bind(None::<bool>)
                .fetch_one(&mut *transaction),
        )
        .await?;
        if row.requeued {
            requeued += 1;
        } else {
            // A refusal is settled only once it is *explained*: usually the
            // row is terminal, someone else's, or was never committed — all
            // no-ops below — but a refund refused at the attempt ceiling
            // leaves a row this claim still owns, which must finish rather
            // than sit `running` under an owner that never learned of it.
            if answer_within(
                io_timeout,
                abort_unsettled_claim(
                    &mut transaction,
                    &context.queue,
                    &context.done_channel,
                    Some(worker_id),
                    claim,
                    UNACKNOWLEDGED_CLAIM_ERROR,
                ),
            )
            .await?
            {
                aborted += 1;
            }
        }
    }
    let reusable = if requeued > 0 || aborted > 0 {
        let transaction_id = answer_within(io_timeout, current_transaction_id(&mut transaction)).await?;
        let answer = answer_within(io_timeout, transaction.commit()).await;
        end_recovery(context, connection, &transaction_id, answer).await?
    } else {
        answer_within(io_timeout, transaction.commit()).await?;
        Some(connection)
    };
    // A partial pass needs the pool again, just like a deferred pass above. A silent release
    // ping must not hold its last slot while the remaining claims still need recovery.
    if let Some(mut connection) = reusable
        && skipped.is_empty()
    {
        if more_pending {
            *next_connection = Some(connection);
        } else {
            connection.disarm();
        }
    }
    for _ in 0..aborted {
        context.counters.record_abort();
    }
    claims.retain(|claim| skipped.contains(&claim.id));
    Ok(Some(requeued))
}

/// Resolves claims whose dequeue COMMIT was sent but never acknowledged.
///
/// The commit outcome is indeterminate: the server may have made the rows
/// `running` under this worker before the acknowledgement was lost. Those rows
/// never reached the intake buffer or the in-flight registry, so the abort
/// loop never polls them — and while this worker keeps heartbeating, the
/// sweeper deliberately leaves an `aborting` row whose owner holds a live lease
/// to that owner. Unresolved, such a row waits for the worker *process* to
/// exit; with its timeout disabled it waits forever. The guarded requeue above
/// settles both outcomes: a committed claim is given back (attempt refunded —
/// it never ran), and one that never landed matches no row.
///
/// Detached, because the fetch loop that hit the commit error may itself be
/// cancelled by shutdown while this is still retrying; a resolver that dies
/// with the process is covered by lease expiry, which is the recovery path a
/// crashed worker already has.
fn spawn_unacknowledged_claim_resolver(
    context: RecoveryContext,
    worker_id: Uuid,
    claims: Vec<DatabaseUnacknowledgedClaim>,
) {
    if claims.is_empty() {
        return;
    }
    tracing::warn!(
        queue = %context.queue,
        worker.id = %worker_id,
        job.count = claims.len(),
        "dequeue commit outcome is unknown; resolving the claims in the background"
    );
    context.claim_recoveries.send_modify(|workers| workers.push(worker_id));
    let listed = ClaimRecovery { workers: context.claim_recoveries.clone(), worker_id };
    Recovery::spawn(&context.clone(), Some(worker_id), None, move || {
        let _ = &listed;
        resolve_unacknowledged_claims(context.clone(), worker_id, claims.clone())
    });
}

async fn resolve_unacknowledged_claims(
    context: RecoveryContext,
    worker_id: Uuid,
    claims: Vec<DatabaseUnacknowledgedClaim>,
) {
    const INITIAL_RETRY_DELAY: Duration = Duration::from_millis(100);
    const MAX_RETRY_DELAY: Duration = Duration::from_secs(5);
    // How long a deferral stays a debug-level detail, and how often a persisting one is reported after that.
    const DEFERRAL_WARN_AFTER: Duration = Duration::from_secs(30);
    const DEFERRAL_WARN_EVERY: Duration = Duration::from_secs(300);
    let mut delay = INITIAL_RETRY_DELAY;
    let deferred_since = tokio::time::Instant::now();
    let mut deferral_reported_at: Option<tokio::time::Instant> = None;
    // Each refund takes at least one round trip under the worker's exclusive gate.
    // Bound each transaction and reduce its size if even a skip-locked retry fails,
    // so a transaction timeout cannot undo the same entire batch indefinitely.
    let mut pending = VecDeque::from(claims);
    const MAX_CHUNK: usize = 64;
    let mut limit = MAX_CHUNK;
    let mut connection = None;
    let mut acquired = tokio::time::Instant::now();
    let mut left_in_pass = pending.len();
    let mut refunded = 0;
    let mut skip_locked = false;
    loop {
        let count = left_in_pass.min(limit);
        let mut batch = pending.drain(..count).collect::<Vec<_>>();
        // Reuse the connection for consecutive successful chunks, but yield the pool
        // slot between passes and periodically during a long recovery.
        if connection.is_none() || acquired.elapsed() >= CLAIM_RESOLUTION_LOCK_WAIT {
            connection = None;
            acquired = tokio::time::Instant::now();
        }
        let outcome = requeue_unacknowledged_claims(
            &context,
            worker_id,
            &mut batch,
            skip_locked,
            !pending.is_empty(),
            &mut connection,
        )
        .await;
        let settled = count - batch.len();
        // A failed or deferred transaction leaves this batch intact. A commit keeps
        // only skipped claims. In either case let other claims go first on retry.
        pending.extend(batch);
        match outcome {
            Ok(Some(requeued)) => {
                refunded += requeued;
                if pending.is_empty() {
                    tracing::warn!(
                        queue = %context.queue,
                        worker.id = %worker_id,
                        job.count = refunded,
                        "resolved unacknowledged dequeue claims"
                    );
                    return;
                }
                if settled > 0 {
                    delay = INITIAL_RETRY_DELAY;
                    // Probe a larger batch only after a whole chunk has succeeded.
                    if settled == limit {
                        limit = (limit + 1).min(MAX_CHUNK);
                    }
                }
                left_in_pass -= count;
                if left_in_pass > 0 {
                    continue;
                }
                tracing::debug!(worker.id = %worker_id, pending = pending.len(), "retrying locked claims");
            }
            // A claim of this worker was still in flight past the pass's bounded wait. Not a failure while it is
            // brief: the pass is ordered behind such claims by design. One that persists is a claim stuck open —
            // the server ends one left idle in transaction within half a minute (see
            // `BEGIN_BOUNDED_TRANSACTION_SQL`), but one blocked writing its rows to a client that is gone lasts
            // until TCP gives up on it, many minutes on — and meanwhile the rows being resolved sit `running`
            // under a live lease, holding their dedupe keys, so it is reported, though not on every retry.
            Ok(None) => {
                let deferred = deferred_since.elapsed();
                if deferred >= DEFERRAL_WARN_AFTER
                    && deferral_reported_at.is_none_or(|reported| reported.elapsed() >= DEFERRAL_WARN_EVERY)
                {
                    deferral_reported_at = Some(tokio::time::Instant::now());
                    tracing::warn!(
                        queue = %context.queue,
                        worker.id = %worker_id,
                        job.count = pending.len(),
                        deferred_secs = deferred.as_secs(),
                        "unacknowledged dequeue claims are still unresolved: a dequeue claim of this worker has \
                         stayed open; retrying"
                    );
                } else {
                    tracing::debug!(
                        queue = %context.queue,
                        worker.id = %worker_id,
                        job.count = pending.len(),
                        "a dequeue claim of this worker is still in flight; retrying its resolution"
                    );
                }
            }
            // A closed pool never reopens: the process is tearing this
            // queue down, and the retry loop would spin against it until
            // exit. Lease expiry is the recovery a dead process already
            // has, and it covers this one.
            Err(Error::Db(sqlx::Error::PoolClosed)) => {
                tracing::warn!(
                    queue = %context.queue,
                    worker.id = %worker_id,
                    job.count = pending.len(),
                    "pool closed before unacknowledged dequeue claims resolved; lease expiry will recover them"
                );
                return;
            }
            Err(error) => {
                // A pool acquisition failure says nothing about how many rows fit in a transaction.
                let timed_out = match &error {
                    Error::Db(sqlx::Error::Database(db)) => matches!(db.code().as_deref(), Some("25P04" | "57014")),
                    Error::Db(sqlx::Error::Io(io)) => io.kind() == std::io::ErrorKind::TimedOut,
                    _ => false,
                };
                if timed_out && count > 1 {
                    limit = count.div_ceil(2);
                }
                skip_locked = true;
                tracing::warn!(
                    queue = %context.queue,
                    worker.id = %worker_id,
                    job.count = pending.len(),
                    %error,
                    "failed to resolve unacknowledged dequeue claims; retrying"
                );
            }
        }
        connection = None;
        left_in_pass = pending.len();
        tokio::time::sleep(delay).await;
        delay = (delay * 2).min(MAX_RETRY_DELAY);
    }
}

/// A background recovery, on the first runtime that sees it through: the current one, the one the attempt was dequeued
/// on, or the one the queue was connected on.
///
/// A runtime that ends drops its tasks. A recovery that went with a short-lived one was never made up for, because a
/// lease renewed on another runtime keeps everything else off the job. So the next runtime begins it again, which is
/// safe because every write is fenced on the attempt.
struct Recovery {
    queue: String,
    worker_id: Option<Uuid>,
    runtimes: VecDeque<tokio::runtime::Handle>,
    /// Begins the recovery. Taken once it has ended.
    begin: Option<BeginRecovery>,
}

type BeginRecovery = Box<dyn Fn() -> std::pin::Pin<Box<dyn Future<Output = ()> + Send>> + Send>;

impl Recovery {
    fn spawn<F: Future<Output = ()> + Send + 'static>(
        context: &RecoveryContext,
        worker_id: Option<Uuid>,
        dequeue_runtime: Option<tokio::runtime::Handle>,
        begin: impl Fn() -> F + Send + 'static,
    ) {
        let current = tokio::runtime::Handle::try_current().ok();
        let runtimes = [current, dequeue_runtime, context.runtime.clone()].into_iter().flatten().collect();
        let begin: Option<BeginRecovery> = Some(Box::new(move || Box::pin(begin())));
        Self { queue: context.queue.clone(), worker_id, runtimes, begin }.spawn_on_next();
    }

    fn spawn_on_next(mut self) {
        let Some(runtime) = self.runtimes.pop_front() else {
            self.begin.take();
            tracing::warn!(
                queue = %self.queue,
                worker.id = self.worker_id.map(tracing::field::display),
                "no runtime is left to recover a claimed job on; that waits for its worker's lease to expire"
            );
            return;
        };
        runtime.spawn(async move {
            let recovery = self.begin.as_ref().map(|begin| begin());
            if let Some(recovery) = recovery {
                recovery.await;
            }
            self.begin.take();
        });
    }
}

impl Drop for Recovery {
    fn drop(&mut self) {
        if let begin @ Some(_) = self.begin.take() {
            let queue = std::mem::take(&mut self.queue);
            let runtimes = std::mem::take(&mut self.runtimes);
            Self { queue, worker_id: self.worker_id, runtimes, begin }.spawn_on_next();
        }
    }
}

/// Lists a worker in [`Database::claim_recoveries`] until its resolver ends, even if that is dropped with its runtime.
struct ClaimRecovery {
    workers: watch::Sender<Vec<Uuid>>,
    worker_id: Uuid,
}

impl Drop for ClaimRecovery {
    fn drop(&mut self) {
        self.workers.send_modify(|workers| {
            if let Some(index) = workers.iter().position(|worker_id| *worker_id == self.worker_id) {
                workers.swap_remove(index);
            }
        });
    }
}

/// Owns a dequeue's decoded claims across the window where they can be lost
/// without anyone learning of them: from just before the COMMIT is sent until
/// the batch is returned to the caller. Dropping the guard armed — a commit
/// that returned an error unwinding out, or the whole dequeue future dropped
/// mid-commit or mid-probe by the worker's operation deadline or a cancelled
/// custom consumer — hands the claims to the background resolver. Only
/// [`UnacknowledgedClaimGuard::disarm`], called when no await remains between
/// the committed claim and its caller, lets the batch pass without one.
struct UnacknowledgedClaimGuard<'a> {
    database: &'a Database,
    worker_id: Uuid,
    claims: Vec<DatabaseUnacknowledgedClaim>,
    /// Until the COMMIT is answered. No later claim finds these jobs, so nothing else would count them.
    failed: Option<FailedClaims>,
}

/// The unreadable jobs a claim failed (see [`Database::fail_unreadable_claims`]).
#[derive(Clone)]
struct FailedClaims {
    jobs: usize,
    transaction_id: String,
}

impl UnacknowledgedClaimGuard<'_> {
    fn disarm(&mut self) {
        self.claims.clear();
    }
}

impl Drop for UnacknowledgedClaimGuard<'_> {
    fn drop(&mut self) {
        if let Some(failed) = self.failed.take() {
            let context = self.database.recovery_context();
            Recovery::spawn(&context.clone(), Some(self.worker_id), None, move || {
                count_failed_claims(context.clone(), failed.clone())
            });
        }
        if !self.claims.is_empty() {
            spawn_unacknowledged_claim_resolver(
                self.database.recovery_context(),
                self.worker_id,
                std::mem::take(&mut self.claims),
            );
        }
    }
}

/// Counts the jobs of `failed` if their transaction, whose `COMMIT` went unanswered, went through.
async fn count_failed_claims(context: RecoveryContext, failed: FailedClaims) {
    if was_committed(&context.pool, context.io_timeout, &failed.transaction_id).await {
        for _ in 0..failed.jobs {
            context.counters.record_failed();
        }
    }
}

/// The `error` stored on a row recovered from a consumer [`crate::Attempt`]
/// that was dropped without settling, so the dashboard shows
/// why the occurrence moved without its owner reporting anything.
const DROPPED_ATTEMPT_ERROR: &str = "attempt dropped without settlement";

impl Database {
    /// Hands a consumer attempt that was dropped without settling to a
    /// background recovery task. The consumer's own task may have panicked or
    /// been cancelled while its heartbeat loop runs on — and a heartbeat is
    /// the assertion that every claimed attempt is still being worked, so
    /// nothing else would ever reclaim an untimed one. The recovery spends the
    /// attempt (no refund: the handler may have run arbitrarily far) and
    /// requeues it under the job's own retry delay, or finishes it `aborted`
    /// when no attempts remain or an abort landed meanwhile; every transition
    /// carries the standard guards, so a row that already moved on is left
    /// alone.
    ///
    /// `in_doubt` holds the statuses the consumer tried to leave the job in
    /// without getting an answer. Nobody else is left to learn whether one was
    /// recorded, and to count it.
    pub(crate) fn spawn_dropped_attempt_recovery(
        &self,
        row: &JobRow,
        in_doubt: Vec<JobStatus>,
        runtime: Option<tokio::runtime::Handle>,
    ) {
        spawn_dropped_attempt_resolver(
            self.recovery_context(),
            DroppedAttempt {
                claim: DatabaseUnacknowledgedClaim { id: row.id, attempts: row.attempts, started_at: row.started_at },
                attempt: row.into(),
                retry_delay_ms: duration_to_ms(row.next_retry_delay()),
                in_doubt,
            },
            runtime,
        );
    }
}

/// See [`Database::spawn_dropped_attempt_recovery`].
#[derive(Clone)]
struct DroppedAttempt {
    claim: DatabaseUnacknowledgedClaim,
    attempt: AttemptGuard,
    retry_delay_ms: i64,
    in_doubt: Vec<JobStatus>,
}

/// What [`resolve_dropped_attempt`] did with the attempt's row.
#[derive(Debug, Clone, Copy)]
enum DroppedAttemptResolution {
    Requeued,
    Aborted,
    /// Nothing, because the attempt had left it in this status itself.
    Recorded(JobStatus),
    Unchanged,
}

/// One recovery pass for a dropped, unsettled attempt: the guarded requeue
/// (attempt spent, the job's own retry delay applied), falling back to the
/// guarded abort when no retry can be granted.
async fn resolve_dropped_attempt(
    context: &RecoveryContext,
    dropped: &DroppedAttempt,
) -> Result<DroppedAttemptResolution, Error> {
    let DroppedAttempt { claim, attempt, retry_delay_ms, in_doubt } = dropped;
    let worker_id = attempt.worker_id;
    let io_timeout = context.io_timeout;
    let mut connection = acquire_guarded(&context.pool, None).await?;
    let mut transaction =
        answer_within(io_timeout, connection.connection().begin_with(BEGIN_BOUNDED_TRANSACTION_SQL.as_str())).await?;
    answer_within(io_timeout, limit_transaction_lock_wait(&mut transaction, CLAIM_RESOLUTION_LOCK_WAIT)).await?;
    let row = answer_within(
        io_timeout,
        sqlx::query_as::<_, RequeueResult>(REQUEUE_GUARDED_SQL)
            .bind(claim.id)
            .bind(retry_delay_ms)
            .bind(Some(DROPPED_ATTEMPT_ERROR))
            .bind(claim.attempts)
            .bind(worker_id)
            .bind(&context.queue)
            // The attempt was dispatched and may have run arbitrarily far before
            // the drop, so it is spent, not refunded.
            .bind(false)
            .bind(true)
            .bind(true)
            .bind(SWEPT)
            .bind(swept_marker())
            .bind(&context.notify_channel)
            .bind(false)
            .bind(claim.started_at.map(|started_at| started_at.to_sqlx()))
            .bind(None::<bool>)
            .fetch_one(&mut *transaction),
    )
    .await?;
    let resolution = if row.requeued {
        DroppedAttemptResolution::Requeued
    } else if answer_within(
        io_timeout,
        abort_unsettled_claim(
            &mut transaction,
            &context.queue,
            &context.done_channel,
            worker_id,
            claim,
            DROPPED_ATTEMPT_ERROR,
        ),
    )
    .await?
    {
        DroppedAttemptResolution::Aborted
    } else {
        // Check terminal statuses before `queued` so an immediately deleted terminal row is not mistaken for a retry.
        let mut recorded = None;
        for &status in in_doubt
            .iter()
            .filter(|status| status.is_terminal())
            .chain(in_doubt.iter().filter(|status| !status.is_terminal()))
        {
            // The sweeper's marker rules out `queued`/`aborted`, because what the sweeper ends it also counts.
            if answer_within(io_timeout, left_row_in(&mut transaction, &context.queue, *attempt, status, true)).await? {
                recorded = Some(status);
                break;
            }
        }
        recorded.map_or(DroppedAttemptResolution::Unchanged, DroppedAttemptResolution::Recorded)
    };
    let reusable = if matches!(resolution, DroppedAttemptResolution::Requeued | DroppedAttemptResolution::Aborted) {
        let transaction_id = answer_within(io_timeout, current_transaction_id(&mut transaction)).await?;
        let answer = answer_within(io_timeout, transaction.commit()).await;
        end_recovery(context, connection, &transaction_id, answer).await?
    } else {
        answer_within(io_timeout, transaction.commit()).await?;
        Some(connection)
    };
    if let Some(mut connection) = reusable {
        connection.disarm();
    }
    Ok(resolution)
}

/// Resolves a consumer attempt dropped without settlement, in the background
/// and with the same retry discipline as the unacknowledged-claim resolver: a
/// closed pool never reopens, so both bail rather than spin.
fn spawn_dropped_attempt_resolver(
    context: RecoveryContext,
    dropped: DroppedAttempt,
    dequeue_runtime: Option<tokio::runtime::Handle>,
) {
    // `claim`, the raw counter this recovery is fenced on, as every log line names it; `attempt` is reserved for the
    // spent count `JobContext::attempt` reports, which excludes refunded claims.
    tracing::warn!(
        queue = %context.queue,
        job.id = %dropped.claim.id,
        claim = dropped.claim.attempts,
        "attempt dropped without settlement; recovering it in the background"
    );
    Recovery::spawn(&context.clone(), dropped.attempt.worker_id, dequeue_runtime, move || {
        recover_dropped_attempt(context.clone(), dropped.clone())
    });
}

async fn recover_dropped_attempt(context: RecoveryContext, dropped: DroppedAttempt) {
    const INITIAL_RETRY_DELAY: Duration = Duration::from_millis(100);
    const MAX_RETRY_DELAY: Duration = Duration::from_secs(5);
    let mut delay = INITIAL_RETRY_DELAY;
    loop {
        match resolve_dropped_attempt(&context, &dropped).await {
            Ok(resolution) => {
                match resolution {
                    DroppedAttemptResolution::Requeued => context.counters.record_retry(),
                    DroppedAttemptResolution::Aborted => context.counters.record_abort(),
                    DroppedAttemptResolution::Recorded(status) => context.counters.record_outcome(status),
                    DroppedAttemptResolution::Unchanged => {}
                }
                tracing::warn!(
                    queue = %context.queue,
                    job.id = %dropped.claim.id,
                    ?resolution,
                    "recovered a dropped attempt"
                );
                return;
            }
            Err(Error::Db(sqlx::Error::PoolClosed)) => {
                tracing::warn!(
                    queue = %context.queue,
                    job.id = %dropped.claim.id,
                    "pool closed before a dropped attempt was recovered; lease expiry will recover it"
                );
                return;
            }
            Err(error) => {
                tracing::warn!(
                    queue = %context.queue,
                    job.id = %dropped.claim.id,
                    %error,
                    "failed to recover a dropped attempt; retrying"
                );
                tokio::time::sleep(delay).await;
                delay = (delay * 2).min(MAX_RETRY_DELAY);
            }
        }
    }
}

/// Drops an armed [`UnacknowledgedClaimGuard`] for `claims`, so the crate's
/// integration tests can drive the cancellation path without staging a real
/// mid-commit cancellation.
#[cfg(feature = "_test")]
pub(crate) fn drop_armed_claim_guard(database: &Database, worker_id: Uuid, claims: Vec<DatabaseUnacknowledgedClaim>) {
    drop(UnacknowledgedClaimGuard { database, worker_id, claims, failed: None });
}

#[cfg(test)]
mod correctness_tests {
    use super::*;
    use crate::{JobRetention, Queue};

    /// Unanswered, a wait's read gets more time the next time. Without an end to that, each connection that went silent
    /// under a long wait held it up for twice as long as the one before.
    #[sqlx::test(migrations = "./migrations")]
    async fn test_a_wait_loses_its_added_patience_once_a_read_is_answered(pool: PgPool) {
        let queue = Queue::builder("postgres://unused").pool(pool.clone()).connect().await.unwrap();
        let database = queue.database();
        database.set_io_timeout(Duration::from_millis(500));
        database.set_lock_timeouts(Duration::from_secs(60), Duration::from_secs(60));
        let mut patience = database.io_timeout();
        let mut table = pool.begin().await.unwrap();
        sqlx::query("LOCK TABLE pgqueue.jobs IN ACCESS EXCLUSIVE MODE").execute(&mut *table).await.unwrap();
        for factor in [2, 4] {
            assert!(database.job_outcome(Uuid::now_v7(), true, None, &mut patience).await.is_err());
            assert_eq!(patience, database.io_timeout() * factor);
        }
        table.rollback().await.unwrap();
        assert!(database.job_outcome(Uuid::now_v7(), true, None, &mut patience).await.unwrap().is_none());
        assert_eq!(patience, database.io_timeout());
    }

    /// A try can commit and lose its reply with its connection. The next one is refused, and used to take the outcome
    /// recorded for its own attempt for somebody else's.
    #[sqlx::test(migrations = "./migrations")]
    async fn test_a_refused_try_recognizes_what_an_earlier_one_recorded(pool: PgPool) {
        let queue = Queue::builder("postgres://unused").pool(pool.clone()).connect().await.unwrap();
        let database = queue.database();
        let claim = async || database.dequeue_unleased(1, Uuid::now_v7()).await.unwrap().remove(0);
        let start = async |retention: JobRetention| {
            let mut request = JobRequest::new("doubted", Value::Null);
            request.config.max_attempts = 2;
            request.config.retention = retention;
            request.config.failed_retention = retention;
            queue.enqueue_raw(request).await.unwrap();
            claim().await
        };
        let settle = async |job: &JobRow, outcome: &str, in_doubt: bool| {
            let mode = FinalizeMode::Bounded {
                deadline: WriteDeadline { at: tokio::time::Instant::now() + Duration::from_secs(10), exceeded: "late" },
                lock_limit: Duration::from_secs(1),
                stopping: false,
                batched: false,
                hurried: false,
                in_doubt,
            };
            let settled = match outcome {
                "complete" => database.finish(job, JobStatus::Complete, None, None, mode).await,
                "failed" => database.finish(job, JobStatus::Failed, None, Some("broken"), mode).await,
                "failed without an error" => database.finish(job, JobStatus::Failed, None, None, mode).await,
                "aborted" => database.finish(job, JobStatus::Aborted, None, None, mode).await,
                "timed out" => database.finish(job, JobStatus::Aborted, None, Some("timed out"), mode).await,
                "retried" => database.retry(job, "broken", mode).await,
                "retried after a sweep" => database.retry_swept(job, mode).await,
                "stopped" => database.requeue_shutdown(job, "cancelled", mode).await,
                "batched" => {
                    let error = "cancelled".to_owned();
                    let refund = DatabaseRefund { id: job.id, attempts: job.attempts, error, in_doubt };
                    let requeued = database.requeue_shutdown_batch(&[refund], job.worker_id.unwrap(), mode, None).await;
                    requeued.map(|requeued| requeued.contains(&(job.id, job.attempts)))
                }
                "unhandled" => database.requeue_unhandled(job, mode).await,
                _ => unreachable!("no such outcome"),
            };
            settled.unwrap()
        };

        for retention in [JobRetention::Forever, JobRetention::DeleteImmediately] {
            for outcome in ["complete", "failed", "aborted"] {
                let job = start(retention).await;
                assert!(settle(&job, outcome, false).await);
                assert!(!settle(&job, outcome, false).await, "{outcome} was recorded twice");
                assert!(settle(&job, outcome, true).await, "{outcome} was not recognized with {retention:?}");
            }
        }
        for outcome in ["retried", "stopped", "batched", "unhandled"] {
            let job = start(JobRetention::Forever).await;
            assert!(settle(&job, outcome, false).await);
            assert!(!settle(&job, outcome, false).await, "{outcome} was recorded twice");
            assert!(settle(&job, outcome, true).await, "{outcome} was not recognized");
            sqlx::query("UPDATE pgqueue.jobs SET scheduled_at = now() WHERE id = $1")
                .bind(job.id)
                .execute(&pool)
                .await
                .unwrap();
            let next = claim().await;
            assert_eq!(next.id, job.id);
            assert!(settle(&job, outcome, true).await, "{outcome} was not recognized once the job ran again");
            assert!(settle(&next, "complete", false).await);
            assert!(settle(&job, outcome, true).await, "{outcome} was not recognized once the job had completed");
        }
        // One for each outcome recorded or recognized. The bounce of a job nobody handles is not counted, and what a
        // worker gives back in a batch is counted by the worker.
        let stats = queue.stats();
        assert_eq!((stats.complete, stats.failed, stats.aborted, stats.retried), (8, 4, 4, 8));

        // A deleted row tells only of an outcome that deletes it.
        let job = start(JobRetention::Forever).await;
        let job = JobRow { result_ttl_ms: Some(0), ..job };
        sqlx::query("DELETE FROM pgqueue.jobs WHERE id = $1").bind(job.id).execute(&pool).await.unwrap();
        for (outcome, recognized) in [
            ("complete", true),
            ("failed", false),
            ("aborted", false),
            ("retried", true),
            ("stopped", true),
            // The worker then asks about the job on its own.
            ("batched", false),
        ] {
            assert_eq!(settle(&job, outcome, true).await, recognized, "{outcome} of a job that is gone");
        }

        // An attempt that the sweeper marked leaves the marker in place when it has no error to put there.
        for outcome in [
            "failed without an error",
            "aborted",
            "retried after a sweep",
        ] {
            let job = start(JobRetention::Forever).await;
            sqlx::query("UPDATE pgqueue.jobs SET status = 'aborting', error = $2, result = $3 WHERE id = $1")
                .bind(job.id)
                .bind(SWEPT)
                .bind(swept_marker())
                .execute(&pool)
                .await
                .unwrap();
            assert!(settle(&job, outcome, false).await);
            assert!(!settle(&job, outcome, false).await, "{outcome} was recorded twice after a sweep");
            assert!(settle(&job, outcome, true).await, "{outcome} was not recognized after a sweep");
            sqlx::query("DELETE FROM pgqueue.jobs WHERE id = $1").bind(job.id).execute(&pool).await.unwrap();
        }

        // What somebody else did with the row is not the attempt's own doing. An operator can abort a job that the
        // attempt requeued, though, and only a requeue leaves the row without an owner.
        let done_by_others: [(&str, &str, bool, &[&str], bool); 6] = [
            ("queued", SWEPT, false, &["complete", "retried", "stopped", "batched", "unhandled"], false),
            ("aborted", SWEPT, true, &["complete", "failed", "timed out"], false),
            ("aborted", SWEPT, true, &["retried", "stopped", "batched"], false),
            ("aborted", "operator", true, &["complete", "failed", "retried", "stopped", "batched"], false),
            ("aborted", "operator", false, &["complete", "failed", "aborted"], false),
            ("aborted", "operator", false, &["retried", "stopped", "batched"], true),
        ];
        for (status, error, owned, outcomes, recognized) in done_by_others {
            let job = start(JobRetention::Forever).await;
            let owner = job.worker_id.filter(|_| owned);
            sqlx::query("UPDATE pgqueue.jobs SET status = $2, error = $3, worker_id = $4 WHERE id = $1")
                .bind(job.id)
                .bind(status)
                .bind(error)
                .bind(owner)
                .execute(&pool)
                .await
                .unwrap();
            for outcome in outcomes {
                assert_eq!(settle(&job, outcome, true).await, recognized, "{outcome} of a job {status} as {error}");
            }
            sqlx::query("DELETE FROM pgqueue.jobs WHERE id = $1").bind(job.id).execute(&pool).await.unwrap();
        }
    }

    #[sqlx::test(migrations = "./migrations")]
    async fn test_database_batch_shutdown_intake_and_recovery_correctness(pool: PgPool) {
        // 1. Phase-two abort ignores running rows with stale swept markers.
        let q1 = Queue::builder("postgres://unused").pool(pool.clone()).name("stale").connect().await.unwrap();
        let w1 = Uuid::now_v7();
        q1.consumer(w1).heartbeat(serde_json::json!({}), None, Duration::from_secs(60)).await.unwrap();
        let id = q1.enqueue_raw(JobRequest::new("stale-marker", Value::Null)).await.unwrap().job_id();
        let claimed = q1.database().dequeue_consumer(1, w1).await.unwrap().remove(0);
        sqlx::query("UPDATE pgqueue.jobs SET error = $2, result = $3 WHERE id = $1")
            .bind(id)
            .bind(SWEPT)
            .bind(swept_marker())
            .execute(&pool)
            .await
            .unwrap();
        let stuck = DatabaseStuckJob {
            id: claimed.id,
            name: claimed.name.clone(),
            status: JobStatus::Running,
            attempts: claimed.attempts,
            refunds: claimed.refunds,
            max_attempts: claimed.max_attempts,
            retry_delay_ms: claimed.retry_delay_ms,
            backoff: claimed.backoff,
            worker_id: claimed.worker_id,
            swept: true,
            owner_gone: true,
        };
        let pass_ends = tokio::time::Instant::now() + Duration::from_secs(60);
        let aborted = q1.database().abort_stuck_abandoned_batch(&[&stuck], pass_ends).await.unwrap();
        assert!(aborted.is_empty(), "phase two must never abort a running row bypassing phase one");
        assert_eq!(q1.fetch_job(id).await.unwrap().unwrap().status, JobStatus::Running);

        // 2. Shutdown requeues do not wait for a locked worker lease row.
        let q2 = Queue::builder("postgres://unused").pool(pool.clone()).name("locked-lease").connect().await.unwrap();
        let w2 = Uuid::now_v7();
        q2.consumer(w2).heartbeat(serde_json::json!({}), None, Duration::from_secs(60)).await.unwrap();
        for _ in 0..2 {
            q2.enqueue_raw(JobRequest::new("locked-lease", Value::Null)).await.unwrap();
        }
        let claimed = q2.database().dequeue_consumer(2, w2).await.unwrap();
        let refund = |job: &JobRow, claim: i32, error: &str| DatabaseRefund {
            id: job.id,
            attempts: claim,
            error: error.to_owned(),
            in_doubt: false,
        };
        let mut holder = pool.begin().await.unwrap();
        sqlx::query("SELECT id FROM pgqueue.workers WHERE id = $1 FOR UPDATE")
            .bind(w2)
            .execute(&mut *holder)
            .await
            .unwrap();
        let (one, batch) = tokio::time::timeout(Duration::from_secs(5), async {
            (
                q2.database()
                    .requeue_shutdown(&claimed[0], "cancelled", FinalizeMode::Consumer { in_doubt: false })
                    .await
                    .unwrap(),
                q2.database()
                    .requeue_shutdown_batch(
                        &[refund(&claimed[1], claimed[1].attempts, "cancelled")],
                        w2,
                        FinalizeMode::Consumer { in_doubt: false },
                        None,
                    )
                    .await
                    .unwrap(),
            )
        })
        .await
        .expect("a shutdown requeue waited for the locked lease");
        assert!(one);
        assert_eq!(batch, std::collections::HashSet::from([(claimed[1].id, claimed[1].attempts)]));
        holder.rollback().await.unwrap();
        for job in &claimed {
            let row = q2.fetch_job(job.id).await.unwrap().unwrap();
            assert_eq!((row.status, row.refunds), (JobStatus::Queued, 1));
        }

        // 3. Shutdown batch closes intake, wakes workers, and leaves newer claims alone.
        let q3 = Queue::builder("postgres://unused").pool(pool.clone()).name("sd-batch").connect().await.unwrap();
        let w3 = Uuid::now_v7();
        q3.consumer(w3).heartbeat(serde_json::json!({}), None, Duration::from_secs(60)).await.unwrap();
        for _ in 0..2 {
            q3.enqueue_raw(JobRequest::new("shutdown-batch", Value::Null)).await.unwrap();
        }
        let claimed = q3.database().dequeue_consumer(2, w3).await.unwrap();
        let mut wakeups = sqlx::postgres::PgListener::connect_with(&pool).await.unwrap();
        wakeups.listen(&q3.database().notify_channel).await.unwrap();
        let mut refunds = [
            refund(&claimed[0], claimed[0].attempts - 1, "stale"),
            refund(&claimed[0], claimed[0].attempts, "cancelled"),
            refund(&claimed[1], claimed[1].attempts - 1, "stale"),
        ];
        let send = async |refunds: &[DatabaseRefund]| {
            let mode = FinalizeMode::Consumer { in_doubt: false };
            q3.database().requeue_shutdown_batch(refunds, w3, mode, None).await.unwrap()
        };
        let first = std::collections::HashSet::from([(claimed[0].id, claimed[0].attempts)]);
        assert_eq!(send(&refunds).await, first);
        assert_eq!(q3.fetch_job(claimed[0].id).await.unwrap().unwrap().error.as_deref(), Some("cancelled"));
        assert_eq!(q3.fetch_job(claimed[1].id).await.unwrap().unwrap().status, JobStatus::Running);
        tokio::time::timeout(Duration::from_secs(5), wakeups.recv()).await.expect("no worker was woken").unwrap();
        let accepting = sqlx::query_scalar::<_, bool>("SELECT accepting FROM pgqueue.workers WHERE id = $1")
            .bind(w3)
            .fetch_one(&pool)
            .await
            .unwrap();
        assert!(!accepting, "the stopping worker's intake stayed open");
        // Made again, it is the worker's own only if the first one's reply was lost.
        assert!(send(&refunds).await.is_empty());
        refunds[1].in_doubt = true;
        assert_eq!(send(&refunds).await, first);
        assert!(q3.abort_job(claimed[0].id, "operator").await.unwrap());
        assert_eq!(send(&refunds).await, first, "a refund was not recognized once an operator had aborted its job");

        // 4. Closed-intake dequeue does not lock queued jobs.
        let q4 = Queue::builder("postgres://unused").pool(pool.clone()).name("no-lock").connect().await.unwrap();
        let closed_worker = Uuid::now_v7();
        let healthy_worker = Uuid::now_v7();
        q4.consumer(healthy_worker).heartbeat(serde_json::json!({}), None, Duration::from_secs(60)).await.unwrap();
        let id = q4.enqueue_raw(JobRequest::new("no-lock", Value::Null)).await.unwrap().job_id();
        let mut tx = pool.begin().await.unwrap();
        let rows = sqlx::query(DEQUEUE_CLAIM_SQL)
            .bind(q4.name())
            .bind(i16::MIN)
            .bind(i16::MAX)
            .bind(10_i64)
            .bind(closed_worker)
            .bind(true)
            .bind(q4.database().claim_resolution_lock_key)
            .fetch_all(&mut *tx)
            .await
            .unwrap();
        assert!(rows.is_empty());
        let claimed = q4.database().dequeue_consumer(1, healthy_worker).await.unwrap();
        assert_eq!(claimed.len(), 1, "a closed-intake dequeue must not hold FOR UPDATE locks on queued rows");
        assert_eq!(claimed[0].id, id);
        tx.rollback().await.unwrap();

        // A lease that lapses while the claim waits for the table was open when the transaction began. The claim takes
        // nothing for it, so it has to report the intake closed, not the job as locked by someone else.
        q4.enqueue_raw(JobRequest::new("lapsed-lease", Value::Null)).await.unwrap();
        let mut table = pool.begin().await.unwrap();
        sqlx::query("LOCK TABLE pgqueue.jobs IN ACCESS EXCLUSIVE MODE").execute(&mut *table).await.unwrap();
        let (batch, ()) = tokio::join!(q4.database().dequeue_worker(1, healthy_worker), async {
            while !sqlx::query_scalar::<_, bool>(
                "SELECT EXISTS (SELECT 1 FROM pg_locks WHERE relation = 'pgqueue.jobs'::regclass AND NOT granted)",
            )
            .fetch_one(&pool)
            .await
            .unwrap()
            {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
            sqlx::query("UPDATE pgqueue.workers SET expires_at = clock_timestamp() WHERE id = $1")
                .bind(healthy_worker)
                .execute(&pool)
                .await
                .unwrap();
            table.rollback().await.unwrap();
        });
        let batch = batch.unwrap();
        assert!(batch.jobs.is_empty(), "a claim must not take a job on a lapsed lease");
        assert!(batch.work_available && !batch.intake_open, "a lapsed lease passed for a locked job");

        // 5. finish_batch handles mixed outcomes, DeleteImmediately, and SKIP LOCKED.
        let q5 = Queue::builder("postgres://unused").pool(pool.clone()).name("finish-batch").connect().await.unwrap();
        let w5 = Uuid::now_v7();
        q5.consumer(w5).heartbeat(serde_json::json!({}), None, Duration::from_secs(60)).await.unwrap();
        let retained = q5.enqueue_raw(JobRequest::new("retained", Value::Null)).await.unwrap().job_id();
        let mut ephemeral_req = JobRequest::new("ephemeral", Value::Null);
        ephemeral_req.config.retention = JobRetention::DeleteImmediately;
        let ephemeral = q5.enqueue_raw(ephemeral_req).await.unwrap().job_id();
        let failed = q5.enqueue_raw(JobRequest::new("failed", Value::Null)).await.unwrap().job_id();
        let locked = q5.enqueue_raw(JobRequest::new("locked", Value::Null)).await.unwrap().job_id();
        let claimed = q5.database().dequeue_consumer(4, w5).await.unwrap();
        assert_eq!(claimed.len(), 4);
        let mut holder = pool.begin().await.unwrap();
        sqlx::query("SELECT id FROM pgqueue.jobs WHERE id = $1 FOR UPDATE")
            .bind(locked)
            .fetch_one(&mut *holder)
            .await
            .unwrap();
        let items = [
            DatabaseFinishBatchItem {
                id: retained,
                attempts: 1,
                status: JobStatus::Complete,
                result_json: Some("{\"ok\":true}".into()),
                error: None,
            },
            DatabaseFinishBatchItem {
                id: ephemeral,
                attempts: 1,
                status: JobStatus::Complete,
                result_json: Some("{\"gone\":true}".into()),
                error: None,
            },
            DatabaseFinishBatchItem {
                id: failed,
                attempts: 1,
                status: JobStatus::Failed,
                result_json: None,
                error: Some("boom".into()),
            },
            DatabaseFinishBatchItem {
                id: locked,
                attempts: 1,
                status: JobStatus::Complete,
                result_json: Some("null".into()),
                error: None,
            },
        ];
        let finished = q5.database().finish_batch(w5, &items).await.unwrap();
        let settled: HashSet<_> = finished.into_iter().collect();
        assert_eq!(settled, HashSet::from([(retained, 1), (ephemeral, 1), (failed, 1)]));
        holder.rollback().await.unwrap();
        let retained_row = q5.fetch_job(retained).await.unwrap().unwrap();
        assert_eq!(retained_row.status, JobStatus::Complete);
        assert_eq!(retained_row.result, Some(serde_json::json!({"ok": true})));
        assert!(q5.fetch_job(ephemeral).await.unwrap().is_none(), "DeleteImmediately row must be deleted");
        let failed_row = q5.fetch_job(failed).await.unwrap().unwrap();
        assert_eq!(failed_row.status, JobStatus::Failed);
        assert_eq!(failed_row.error.as_deref(), Some("boom"));
        assert_eq!(q5.fetch_job(locked).await.unwrap().unwrap().status, JobStatus::Running);

        // 6. Runs last: drops `jobs_active_started_at_check` to verify NULL started_at under SKIP LOCKED.
        let q6 = Queue::builder("postgres://unused").pool(pool.clone()).name("null-started").connect().await.unwrap();
        let w6 = Uuid::now_v7();
        q6.consumer(w6).heartbeat(serde_json::json!({}), None, Duration::from_secs(60)).await.unwrap();
        let id = q6.enqueue_raw(JobRequest::new("null-started", Value::Null)).await.unwrap().job_id();
        let claimed = q6.database().dequeue_consumer(1, w6).await.unwrap().remove(0);
        sqlx::raw_sql("ALTER TABLE pgqueue.jobs DROP CONSTRAINT jobs_active_started_at_check")
            .execute(&pool)
            .await
            .unwrap();
        sqlx::query("UPDATE pgqueue.jobs SET started_at = NULL WHERE id = $1").bind(id).execute(&pool).await.unwrap();
        let mut claims =
            vec![DatabaseUnacknowledgedClaim { id: claimed.id, attempts: claimed.attempts, started_at: None }];
        let requeued =
            requeue_unacknowledged_claims(&q6.database().recovery_context(), w6, &mut claims, true, false, &mut None)
                .await
                .unwrap();
        assert_eq!(requeued, Some(1));
        assert!(claims.is_empty(), "a row with NULL started_at must not be stuck as skipped forever");
    }
}
