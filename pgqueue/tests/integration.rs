//! Real-Postgres integration tests.
//!
//! SQLx creates a migrated database for every test, so suites can run in
//! parallel without schema-name plumbing or asynchronous cleanup.

// Marks the shared helpers as test code, so `clippy.toml` lets them use `unwrap()` and `expect()` like `#[test]`s.
#![cfg(test)]

use std::future::Future;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use pgqueue::{
    EnqueueResult, Error, JobConfig, JobRequest, JobRow, JobStatus, Queue, QueueBuilder, WorkerFilter, WorkerInfo,
    WorkerTimers,
};
use serde_json::Value;
use sqlx::{Connection, PgConnection, PgPool};
use tokio::sync::Semaphore;
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

mod cron_success_test;
#[path = "cron_test.rs"]
mod cron_test;
#[path = "dashboard_test.rs"]
mod dashboard_test;
#[path = "job_test.rs"]
mod job_test;
#[path = "log_contract_test.rs"]
mod log_contract_test;
#[path = "macro_pass_test.rs"]
pub mod macro_pass_test;
#[path = "queue_test.rs"]
mod queue_test;
#[path = "robustness_test.rs"]
mod robustness_test;
#[path = "stress_test.rs"]
mod stress_test;
#[cfg(feature = "opentelemetry")]
#[path = "trace_test.rs"]
mod trace_test;
#[path = "worker_test.rs"]
mod worker_test;

/// The shortest non-zero sweep grace, used wherever a test wants a sweep to
/// reclaim without waiting. `Queue::connect` refuses a zero grace.
pub const MIN_SWEEP_GRACE: Duration = Duration::from_millis(1);

pub struct TestDb {
    pub queue: Queue,
    pub pool: PgPool,
    pub database: String,
}

pub async fn list_workers(queue: &Queue) -> Vec<WorkerInfo> {
    queue.workers_page(WorkerFilter::default()).await.expect("list workers")
}

/// Keeps existing setup terse while preserving the former Option assertions:
/// "some" means inserted and "none" means deduplicated.
pub trait EnqueueResultTestExt<H> {
    fn unwrap(self) -> H;
    fn expect(self, message: &str) -> H;
    fn is_some(&self) -> bool;
    fn is_none(&self) -> bool;
}

impl<H> EnqueueResultTestExt<H> for EnqueueResult<H> {
    fn unwrap(self) -> H {
        match self {
            EnqueueResult::Enqueued(handle) => handle,
            EnqueueResult::Deduplicated(_) => panic!("expected a newly enqueued job"),
        }
    }

    fn expect(self, message: &str) -> H {
        match self {
            EnqueueResult::Enqueued(handle) => handle,
            EnqueueResult::Deduplicated(_) => panic!("{message}"),
        }
    }

    fn is_some(&self) -> bool {
        self.is_enqueued()
    }

    fn is_none(&self) -> bool {
        self.is_deduplicated()
    }
}

#[allow(async_fn_in_trait)]
pub trait QueueProtocolTestExt {
    async fn dequeue(&self, limit: i64, worker_id: Uuid) -> Result<Vec<JobRow>, Error>;
    async fn finish(
        &self,
        job: &JobRow,
        status: JobStatus,
        result: Option<Value>,
        error: Option<&str>,
    ) -> Result<bool, Error>;
    async fn retry(&self, job: &JobRow, error: &str) -> Result<bool, Error>;
    async fn retry_swept(&self, job: &JobRow) -> Result<bool, Error>;
    async fn requeue_shutdown(&self, job: &JobRow, error: &str) -> Result<bool, Error>;
    async fn requeue_unhandled(&self, job: &JobRow) -> Result<bool, Error>;
    async fn write_worker_info(
        &self,
        worker_id: Uuid,
        stats: Value,
        metadata: Option<Value>,
        ttl: Duration,
    ) -> Result<(), Error>;
    /// The lease write a worker performs for itself: it never reopens intake,
    /// and `accepting` is the state a lease it has to *create* starts in.
    async fn write_worker_lease(
        &self,
        worker_id: Uuid,
        stats: Value,
        metadata: Option<Value>,
        ttl: Duration,
        accepting: bool,
    ) -> Result<(), Error>;
}

impl QueueProtocolTestExt for Queue {
    async fn dequeue(&self, limit: i64, worker_id: Uuid) -> Result<Vec<JobRow>, Error> {
        pgqueue::__test_support::dequeue(self, limit, worker_id).await
    }

    async fn finish(
        &self,
        job: &JobRow,
        status: JobStatus,
        result: Option<Value>,
        error: Option<&str>,
    ) -> Result<bool, Error> {
        pgqueue::__test_support::finish(self, job, status, result, error).await
    }

    async fn retry(&self, job: &JobRow, error: &str) -> Result<bool, Error> {
        pgqueue::__test_support::retry(self, job, error).await
    }

    async fn retry_swept(&self, job: &JobRow) -> Result<bool, Error> {
        pgqueue::__test_support::retry_swept(self, job).await
    }

    async fn requeue_shutdown(&self, job: &JobRow, error: &str) -> Result<bool, Error> {
        pgqueue::__test_support::requeue_shutdown(self, job, error).await
    }

    async fn requeue_unhandled(&self, job: &JobRow) -> Result<bool, Error> {
        pgqueue::__test_support::requeue_unhandled(self, job).await
    }

    async fn write_worker_info(
        &self,
        worker_id: Uuid,
        stats: Value,
        metadata: Option<Value>,
        ttl: Duration,
    ) -> Result<(), Error> {
        pgqueue::__test_support::write_worker_info(self, worker_id, stats, metadata, ttl).await
    }

    async fn write_worker_lease(
        &self,
        worker_id: Uuid,
        stats: Value,
        metadata: Option<Value>,
        ttl: Duration,
        accepting: bool,
    ) -> Result<(), Error> {
        pgqueue::__test_support::write_worker_lease(self, worker_id, stats, metadata, ttl, accepting).await
    }
}

pub fn init_tracing() {
    use std::sync::Once;
    static ONCE: Once = Once::new();
    ONCE.call_once(|| {
        // Keep `pgqueue=trace` so coverage exercises every internal trace/debug event while silencing noisy
        // sqlx/hyper/tokio wire logs across hundreds of tests.
        let _ = tracing_subscriber::fmt()
            .with_env_filter(tracing_subscriber::EnvFilter::new("warn,pgqueue=trace"))
            .with_test_writer()
            .try_init();
    });
}

/// One field of every warning and error logged while it records, for asserting what a path did or did not report.
#[derive(Clone)]
pub struct RecordedEvents {
    field: &'static str,
    values: Arc<Mutex<Vec<String>>>,
}

impl RecordedEvents {
    /// Starts recording `field` — `message` is an event's text — and returns the recorder with the guard that stops it.
    ///
    /// The recorder is this thread's default subscriber, ahead of the suite's global one. It still sees what spawned
    /// tasks log, because `#[sqlx::test]` runs a current-thread runtime that polls them on this thread.
    pub fn start(field: &'static str) -> (Self, tracing::subscriber::DefaultGuard) {
        use tracing_subscriber::layer::SubscriberExt;

        let recorded = Self { field, values: Arc::default() };
        let guard =
            tracing::subscriber::set_default(tracing_subscriber::registry::Registry::default().with(recorded.clone()));
        (recorded, guard)
    }

    /// The recorded values that contain `needle`.
    pub fn matching(&self, needle: &str) -> Vec<String> {
        self.values.lock().expect("recorded events").iter().filter(|value| value.contains(needle)).cloned().collect()
    }
}

impl tracing::field::Visit for RecordedEvents {
    fn record_str(&mut self, field: &tracing::field::Field, value: &str) {
        if field.name() == self.field {
            self.values.lock().expect("recorded events").push(value.to_owned());
        }
    }

    fn record_debug(&mut self, field: &tracing::field::Field, value: &dyn std::fmt::Debug) {
        self.record_str(field, &format!("{value:?}"));
    }
}

impl<S: tracing::Subscriber> tracing_subscriber::layer::Layer<S> for RecordedEvents {
    fn on_event(&self, event: &tracing::Event<'_>, _ctx: tracing_subscriber::layer::Context<'_, S>) {
        if *event.metadata().level() <= tracing::Level::WARN {
            event.record(&mut self.clone());
        }
    }
}

impl TestDb {
    pub async fn new(pool: PgPool) -> Self {
        Self::with(pool, |builder| builder).await
    }

    pub async fn with(pool: PgPool, customize: impl FnOnce(QueueBuilder) -> QueueBuilder) -> Self {
        init_tracing();
        let database = sqlx::query_scalar::<_, String>("SELECT current_database()::text")
            .fetch_one(&pool)
            .await
            .expect("read test database name");
        // The smallest legal grace, so a sweep reclaims as promptly as a test
        // needs without waiting out a production-sized cushion. Zero is refused
        // by `connect`: it collapses the recovery window entirely.
        let queue = customize(Queue::builder("postgres://unused").pool(pool.clone()).sweep_grace(MIN_SWEEP_GRACE))
            .connect()
            .await
            .expect("test queue connect");
        Self { queue, pool, database }
    }

    pub async fn another_queue(&self, customize: impl FnOnce(QueueBuilder) -> QueueBuilder) -> Queue {
        customize(Queue::builder("postgres://unused").pool(self.pool.clone()).sweep_grace(MIN_SWEEP_GRACE))
            .connect()
            .await
            .expect("second queue connect")
    }
}

/// Creates an empty database and returns its URL, for the few tests that need a
/// multi-threaded runtime and so cannot use the `#[sqlx::test]` fixture (it
/// builds a current-thread one). `Queue::connect` migrates it.
///
/// The name is derived from `tag` rather than randomized, and any previous
/// database is dropped first, so repeated runs reuse one database per test
/// instead of accumulating them (a panicking test cannot leak one either).
pub async fn fresh_database(tag: &str) -> String {
    let base = admin_url();
    let name = format!("it_{tag}");
    let mut conn = PgConnection::connect(&base).await.expect("connect for database creation");
    // One statement per call: `raw_sql` batches into an implicit transaction,
    // and `DROP DATABASE` cannot run inside one.
    sqlx::raw_sql(sqlx::AssertSqlSafe(format!(r#"DROP DATABASE IF EXISTS "{name}" WITH (FORCE)"#)))
        .execute(&mut conn)
        .await
        .expect("drop stale test database");
    sqlx::raw_sql(sqlx::AssertSqlSafe(format!(r#"CREATE DATABASE "{name}""#)))
        .execute(&mut conn)
        .await
        .expect("create test database");
    conn.close().await.expect("close creation connection");
    let (prefix, _) = base.rsplit_once('/').expect("database url has a path");
    format!("{prefix}/{name}")
}

/// Creates a non-superuser role with a hard connection limit and returns a URL
/// for `db_url` that authenticates as it, so a test can exhaust the connection
/// allowance. Superusers are exempt from `CONNECTION LIMIT`.
///
/// Roles are cluster-wide and outlive a database, so the name is derived from
/// `db_url` and recreated rather than randomized; repeated runs reuse one role
/// per test instead of accumulating them.
pub async fn limited_role_url(db_url: &str, limit: i32) -> String {
    let base = admin_url();
    let (prefix, db_name) = db_url.rsplit_once('/').expect("database url has a path");
    let role = format!("{db_name}_role");
    let mut conn = PgConnection::connect(&base).await.expect("connect for role creation");
    sqlx::raw_sql(sqlx::AssertSqlSafe(format!(
        r#"DROP ROLE IF EXISTS "{role}";
           CREATE ROLE "{role}" LOGIN PASSWORD 'test' CONNECTION LIMIT {limit};
           GRANT ALL ON DATABASE "{db_name}" TO "{role}";"#
    )))
    .execute(&mut conn)
    .await
    .expect("create limited role");
    conn.close().await.expect("close role connection");

    // Schema grants must be issued from inside the target database.
    let mut db_conn = PgConnection::connect(db_url).await.expect("connect for schema grants");
    sqlx::raw_sql(sqlx::AssertSqlSafe(format!(
        r#"GRANT ALL ON SCHEMA pgqueue TO "{role}";
           GRANT ALL ON ALL TABLES IN SCHEMA pgqueue TO "{role}";
           GRANT ALL ON ALL SEQUENCES IN SCHEMA pgqueue TO "{role}";"#
    )))
    .execute(&mut db_conn)
    .await
    .expect("grant schema privileges");
    db_conn.close().await.expect("close grant connection");

    let host = prefix.rsplit_once('@').expect("database url has a host").1;
    format!("postgres://{role}:test@{host}/{db_name}")
}

/// Revokes the right to open new connections for the role in `client_url`.
/// Connections already established keep working, so a warm pool survives while
/// anything needing a fresh connection is refused.
pub async fn revoke_connect(admin_url: &str, client_url: &str) {
    let role = role_of(client_url);
    alter_database(admin_url, |database| {
        format!(
            r#"REVOKE CONNECT ON DATABASE "{database}" FROM "{role}";
               REVOKE CONNECT ON DATABASE "{database}" FROM PUBLIC;"#
        )
    })
    .await;
}

/// Undoes [`revoke_connect`].
pub async fn grant_connect(admin_url: &str, client_url: &str) {
    let role = role_of(client_url);
    alter_database(admin_url, |database| {
        format!(
            r#"GRANT CONNECT ON DATABASE "{database}" TO "{role}";
               GRANT CONNECT ON DATABASE "{database}" TO PUBLIC;"#
        )
    })
    .await;
}

/// Runs the statements `sql` writes for the database `admin_url` names, as its owner.
async fn alter_database(admin_url: &str, sql: impl FnOnce(&str) -> String) {
    let (_, database) = admin_url.rsplit_once('/').expect("database url has a path");
    let mut conn = PgConnection::connect(admin_url).await.expect("connect as the owner");
    sqlx::raw_sql(sqlx::AssertSqlSafe(sql(database))).execute(&mut conn).await.expect("alter the database");
    conn.close().await.expect("close the owner's connection");
}

/// The role a client URL signs in as.
pub fn role_of(client_url: &str) -> &str {
    client_url.split_once("://").and_then(|(_, rest)| rest.split_once(':')).expect("client url carries a role").0
}

/// A consumer holding the live lease that [`pgqueue::Consumer::dequeue`]
/// requires, matching the documented "heartbeat before dequeueing" contract.
pub async fn leased_consumer(queue: &Queue, worker_id: Uuid) -> pgqueue::Consumer {
    let consumer = queue.consumer(worker_id);
    consumer.heartbeat(serde_json::json!({}), None, Duration::from_secs(30)).await.expect("consumer heartbeat");
    consumer
}

pub fn new_job(name: &str, customize: impl FnOnce(&mut JobRequest)) -> JobRequest {
    let mut job = JobRequest::new(name, serde_json::json!({"n": 1}));
    customize(&mut job);
    job
}

pub fn with_config(name: &str, customize: impl FnOnce(&mut JobConfig)) -> JobRequest {
    new_job(name, |job| customize(&mut job.config))
}

/// The version of every migration the crate embeds, oldest first — what a current history table holds — so tests about
/// the history table do not have to be edited each time a migration is added.
pub fn migration_versions() -> Vec<i64> {
    sqlx::migrate!("./migrations").iter().map(|migration| migration.version).collect()
}

pub async fn pool_with_max(pool: &PgPool, max_connections: u32) -> PgPool {
    sqlx::postgres::PgPoolOptions::new()
        .max_connections(max_connections)
        .connect_with(pool.connect_options().as_ref().clone())
        .await
        .expect("connect test pool")
}

/// Stops a worker or a dashboard that `run` is running. One whose shutdown is broken fails the test instead of hanging
/// it.
pub async fn stop_run(shutdown: &CancellationToken, run: tokio::task::JoinHandle<Result<(), pgqueue::Error>>) {
    shutdown.cancel();
    tokio::time::timeout(Duration::from_secs(30), run).await.expect("the shutdown did not finish").unwrap().unwrap();
}

/// Fast loop intervals for worker tests; override single fields with struct
/// update syntax: `WorkerTimers { abort: ..., ..test_timers() }`.
pub fn test_timers() -> WorkerTimers {
    WorkerTimers {
        abort: Duration::from_millis(50),
        schedule: Duration::from_millis(100),
        sweep: Duration::from_secs(60),
        worker_info: Duration::from_millis(100),
    }
}

/// Holds a job's handlers where a test wants them: each handler parks itself, and the test waits for that and releases
/// it. Both sides are counted, so handlers that start together are each seen, and each released.
#[derive(Clone)]
pub struct HandlerGate {
    started: Arc<Semaphore>,
    released: Arc<Semaphore>,
}

impl Default for HandlerGate {
    fn default() -> Self {
        Self { started: Arc::new(Semaphore::new(0)), released: Arc::new(Semaphore::new(0)) }
    }
}

impl HandlerGate {
    /// The handler's side: reports that it started, then waits for the test to release it.
    pub async fn park(&self) {
        self.report_started();
        self.released.acquire().await.unwrap().forget();
    }

    /// For a handler that ends some other way than being released.
    pub fn report_started(&self) {
        self.started.add_permits(1);
    }

    /// Waits until one more handler has started. Bounded, so a handler that never runs fails its test rather than
    /// hanging it.
    pub async fn started(&self) {
        tokio::time::timeout(Duration::from_secs(10), self.started.acquire())
            .await
            .expect("the handler never started")
            .unwrap()
            .forget();
    }

    /// Releases one parked handler.
    pub fn release(&self) {
        self.released.add_permits(1);
    }
}

/// Installs a trigger that parks a matching statement on advisory lock `key`
/// until [`hold_gate`]'s transaction ends, letting a test interleave work inside
/// a single library call. `event` is the trigger event (`INSERT` or `UPDATE`) and
/// `when` its row condition.
pub async fn install_statement_gate(pool: &PgPool, name: &str, key: i32, event: &str, when: &str) {
    // Test-only DDL assembled from constants in this crate, not user input.
    sqlx::raw_sql(sqlx::AssertSqlSafe(format!(
        "CREATE FUNCTION pgqueue.{name}() RETURNS trigger
         LANGUAGE plpgsql AS $$
         BEGIN
             PERFORM pg_advisory_xact_lock({key}, hashtext(current_database()));
             RETURN NEW;
         END
         $$;
         CREATE TRIGGER {name}
         BEFORE {event} ON pgqueue.jobs
         FOR EACH ROW
         WHEN ({when})
         EXECUTE FUNCTION pgqueue.{name}();"
    )))
    .execute(pool)
    .await
    .unwrap_or_else(|error| panic!("install {name} gate: {error}"));
}

/// Installs a statement-level trigger that parks an `INSERT` on `pgqueue.jobs`
/// on advisory lock `key` only when the statement inserted no rows — a dedupe
/// insert whose `ON CONFLICT DO NOTHING` fired — pausing a library call between
/// its conflict decision and its collision re-read. Inserts that land rows pass
/// through untouched.
pub async fn install_conflicted_insert_gate(pool: &PgPool, name: &str, key: i32) {
    // Test-only DDL assembled from constants in this crate, not user input.
    sqlx::raw_sql(sqlx::AssertSqlSafe(format!(
        "CREATE FUNCTION pgqueue.{name}() RETURNS trigger
         LANGUAGE plpgsql AS $$
         BEGIN
             IF NOT EXISTS (SELECT 1 FROM inserted_rows) THEN
                 PERFORM pg_advisory_xact_lock({key}, hashtext(current_database()));
             END IF;
             RETURN NULL;
         END
         $$;
         CREATE TRIGGER {name}
         AFTER INSERT ON pgqueue.jobs
         REFERENCING NEW TABLE AS inserted_rows
         FOR EACH STATEMENT
         EXECUTE FUNCTION pgqueue.{name}();"
    )))
    .execute(pool)
    .await
    .unwrap_or_else(|error| panic!("install {name} gate: {error}"));
}

/// Polls until some backend in the test database waits on advisory lock `key`
/// (the first half of a two-int advisory key, reported as `classid`).
pub async fn wait_for_advisory_waiter(pool: &PgPool, key: i32, message: &str) {
    wait_until(Duration::from_secs(5), Duration::from_millis(10), message, || async {
        sqlx::query_scalar::<_, bool>(
            "SELECT EXISTS (
                     SELECT 1 FROM pg_locks
                     WHERE locktype = 'advisory' AND NOT granted
                       AND classid = $1::oid
                       AND database = (SELECT oid FROM pg_database
                                       WHERE datname = current_database())
                 )",
        )
        .bind(key)
        .fetch_one(pool)
        .await
        .expect("inspect advisory lock waiters")
    })
    .await;
}

/// Holds a gate closed until the returned transaction is committed or rolled
/// back. Statements that reach the gate block until then.
pub async fn hold_gate(pool: &PgPool, key: i32, database: &str) -> sqlx::Transaction<'static, sqlx::Postgres> {
    let mut gate = pool.begin().await.expect("begin gate transaction");
    sqlx::query("SELECT pg_advisory_xact_lock($1, hashtext($2))")
        .bind(key)
        .bind(database)
        .execute(&mut *gate)
        .await
        .expect("take gate lock");
    gate
}

/// Records, from inside every statement that inserts or updates one of the queue's tables, the
/// `idle_in_transaction_session_timeout` that statement ran under, so a test can see which of the queue's writes ran
/// in a transaction that bounds how long the server lets it sit idle. Statement-level, so a write that changes no row
/// is seen too. Read it back with [`idle_bounds_seen`].
pub async fn record_idle_bounds(pool: &PgPool) {
    sqlx::raw_sql(
        "CREATE TABLE pgqueue.idle_bounds_seen (
             seen bigserial PRIMARY KEY,
             writer text NOT NULL,
             setting text NOT NULL
         );
         CREATE FUNCTION pgqueue.record_idle_bound() RETURNS trigger
         LANGUAGE plpgsql AS $$
         BEGIN
             INSERT INTO pgqueue.idle_bounds_seen (writer, setting)
             VALUES (TG_OP || ' ' || TG_TABLE_NAME, current_setting('idle_in_transaction_session_timeout'));
             RETURN NULL;
         END
         $$;
         CREATE TRIGGER record_idle_bound AFTER INSERT OR UPDATE ON pgqueue.jobs
             FOR EACH STATEMENT EXECUTE FUNCTION pgqueue.record_idle_bound();
         CREATE TRIGGER record_idle_bound AFTER INSERT OR UPDATE ON pgqueue.workers
             FOR EACH STATEMENT EXECUTE FUNCTION pgqueue.record_idle_bound();
         -- Not the stamp of a cron's success, which the worker's batched finish makes in a lone statement.
         CREATE TRIGGER record_idle_bound AFTER INSERT OR UPDATE OF next_run_at ON pgqueue.cron_schedules
             FOR EACH STATEMENT EXECUTE FUNCTION pgqueue.record_idle_bound();
         CREATE TRIGGER record_idle_bound AFTER INSERT OR UPDATE ON pgqueue.cron_occurrences
             FOR EACH STATEMENT EXECUTE FUNCTION pgqueue.record_idle_bound();",
    )
    .execute(pool)
    .await
    .expect("install the idle-bound recorder");
}

/// The writes [`record_idle_bounds`] has recorded since it was last asked, oldest first, as `(writer, setting)` — the
/// writer as its operation and table, `INSERT jobs` — and forgets them. Only committed writes are recorded.
pub async fn idle_bounds_seen(pool: &PgPool) -> Vec<(String, String)> {
    sqlx::query_as::<_, (String, String)>(
        "WITH seen AS (DELETE FROM pgqueue.idle_bounds_seen RETURNING seen, writer, setting)
         SELECT writer, setting FROM seen ORDER BY seen",
    )
    .fetch_all(pool)
    .await
    .expect("read the idle-bound recorder")
}

/// The bound every transaction the queue owns runs under, as `idle_in_transaction_session_timeout` reports it, on a
/// session that sets none of its own.
pub const QUEUE_TRANSACTION_IDLE_BOUND: &str = "30s";

/// Expires a worker's lease so sweep and intake logic treat it as dead.
pub async fn expire_worker(db: &TestDb, worker_id: Uuid) {
    sqlx::query("UPDATE pgqueue.workers SET expires_at = now() - interval '1 second' WHERE id = $1")
        .bind(worker_id)
        .execute(db.queue.pool())
        .await
        .expect("expire worker lease");
}

pub async fn backdate_job_liveness(db: &TestDb, id: Uuid) {
    sqlx::query(
        "UPDATE pgqueue.jobs
         SET started_at = now() - interval '1 hour', touched_at = now() - interval '1 hour'
         WHERE id = $1",
    )
    .bind(id)
    .execute(db.queue.pool())
    .await
    .expect("backdate job liveness");
}

/// Waits `within` for a shut-down worker to stop, and on expiry *requests* its
/// shutdown rather than walking away from it, handing back whatever the run
/// returned.
///
/// `let _ = tokio::time::timeout(within, run).await` looks equivalent and is not:
/// on expiry it drops the `JoinHandle` and never touches it again, so nothing
/// ever asks the worker to stop and it runs on against a pool the `#[sqlx::test]`
/// fixture is about to drop, at whichever test comes next.
///
/// "Requests" rather than "aborts", precisely: `Worker::run_until` spawns
/// `run_until_inner` and awaits *its* handle, so aborting the outer task drops
/// that inner handle — which detaches the inner task rather than cancelling it.
/// What actually stops the worker is the `drop_guard` the outer future was
/// holding: dropping it cancels the `dropped` token, and the worker runs its
/// ordinary graceful shutdown. Bounded and finite, which the alternative was not.
///
/// `None` means it had to be abandoned that way, or its task did not return a
/// result at all; a caller with a documented reason to ignore the outcome still
/// has to say so.
///
/// Deliberately non-panicking. Several callers stop a worker whose shutdown is
/// *expected* to go badly — one of them runs as a role denied the connections its
/// shutdown wants — so turning that into a failure inside a shared helper would
/// fail those tests for the very thing they exist to demonstrate.
pub async fn join_worker(
    mut run: tokio::task::JoinHandle<Result<(), Error>>,
    within: Duration,
) -> Option<Result<(), Error>> {
    match tokio::time::timeout(within, &mut run).await {
        Ok(Ok(result)) => Some(result),
        Ok(Err(join_error)) => {
            eprintln!("worker task did not return a result: {join_error}");
            None
        }
        Err(_) => {
            run.abort();
            let _ = run.await;
            None
        }
    }
}

/// Polls until `poll` yields a value, panicking with `message` once the
/// deadline passes.
pub async fn wait_for_some<T, F, Fut>(timeout: Duration, interval: Duration, message: &str, mut poll: F) -> T
where
    F: FnMut() -> Fut,
    Fut: Future<Output = Option<T>>,
{
    let deadline = tokio::time::Instant::now() + timeout;
    loop {
        if let Some(value) = poll().await {
            return value;
        }
        assert!(tokio::time::Instant::now() < deadline, "{message}");
        tokio::time::sleep(interval).await;
    }
}

pub async fn wait_until<F, Fut>(timeout: Duration, interval: Duration, message: &str, mut condition: F)
where
    F: FnMut() -> Fut,
    Fut: Future<Output = bool>,
{
    wait_for_some(timeout, interval, message, || {
        let check = condition();
        async move { check.await.then_some(()) }
    })
    .await;
}

/// Takes the row locks of the jobs `ids` in a transaction of its own and leaves it open, as an operator investigating a
/// stuck job with `BEGIN; SELECT ... FOR UPDATE` in psql does.
pub async fn hold_row_locks(pool: &PgPool, ids: &[Uuid]) -> sqlx::PgTransaction<'static> {
    let mut holder = pool.begin().await.unwrap();
    let locked = sqlx::query("SELECT id FROM pgqueue.jobs WHERE id = ANY($1) FOR UPDATE")
        .bind(ids)
        .execute(&mut *holder)
        .await
        .unwrap();
    assert_eq!(locked.rows_affected(), ids.len() as u64, "every row to lock must exist");
    holder
}

/// [`hold_row_locks`] for one job.
pub async fn hold_row_lock(pool: &PgPool, id: Uuid) -> sqlx::PgTransaction<'static> {
    hold_row_locks(pool, &[id]).await
}

/// Runs the shipped dequeue claim for `worker_id` inside `transaction`, which the caller keeps open — a claim whose
/// COMMIT is still in flight — or rolls back, for one whose COMMIT never landed.
pub async fn claim_in(transaction: &mut sqlx::PgTransaction<'_>, db: &TestDb, worker_id: Uuid) -> Vec<JobRow> {
    sqlx::query_as::<_, JobRow>(pgqueue::__test_support::dequeue_claim_sql())
        .bind(db.queue.name())
        .bind(i16::MIN)
        .bind(i16::MAX)
        .bind(1_i64)
        .bind(worker_id)
        .bind(true)
        .bind(pgqueue::__test_support::claim_resolution_lock_key(&db.database))
        .fetch_all(&mut **transaction)
        .await
        .unwrap()
}

/// How many backends of this test's database wait on a lock of any kind, a row's included, counting only those whose
/// statement is `LIKE` the `pattern` when one is given. PostgreSQL reports a statement's first 1,024 bytes.
pub async fn lock_waiters(pool: &PgPool, pattern: Option<&str>) -> i64 {
    sqlx::query_scalar::<_, i64>(
        "SELECT count(*) FROM pg_stat_activity
         WHERE datname = current_database() AND wait_event_type = 'Lock' AND ($1::text IS NULL OR query LIKE $1)",
    )
    .bind(pattern)
    .fetch_one(pool)
    .await
    .expect("inspect lock waiters")
}

/// Polls until some backend in the test database blocks on a lock while
/// running a query matching `pattern`.
pub async fn wait_for_lock_waiter(db: &TestDb, pattern: &str, message: &str) {
    wait_until(Duration::from_secs(15), Duration::from_millis(10), message, || async {
        lock_waiters(db.queue.pool(), Some(pattern)).await > 0
    })
    .await;
}

/// A `LISTEN` on one channel of a queue, on its own connection.
pub async fn listen(pool: &PgPool, channel: &str) -> sqlx::postgres::PgListener {
    let mut listener = sqlx::postgres::PgListener::connect_with(pool).await.expect("listener connection");
    listener.listen(channel).await.unwrap_or_else(|error| panic!("LISTEN refused {channel:?}: {error}"));
    listener
}

/// The next notification, or a panic naming what should have sent it.
pub async fn expect_notification(
    listener: &mut sqlx::postgres::PgListener,
    what: &str,
) -> sqlx::postgres::PgNotification {
    tokio::time::timeout(Duration::from_secs(30), listener.recv())
        .await
        .unwrap_or_else(|_| panic!("{what} did not notify"))
        .expect("listener recv")
}

/// Asserts that nothing arrives for long enough to have arrived.
pub async fn expect_silence(listener: &mut sqlx::postgres::PgListener, what: &str) {
    assert!(tokio::time::timeout(Duration::from_millis(300), listener.recv()).await.is_err(), "{what} must not notify");
}

/// Asserts that no notification was committed on `channel` ahead of a sentinel `pg_notify`. Because PostgreSQL
/// delivers `NOTIFY` in strict commit order, seeing the sentinel next proves nothing earlier notified, in ~1ms
/// instead of sleeping 300ms.
pub async fn assert_no_notification_before_sentinel(
    pool: &PgPool,
    listener: &mut sqlx::postgres::PgListener,
    channel: &str,
    what: &str,
) {
    const SENTINEL: &str = "__pgqueue_test_sentinel__";
    sqlx::query("SELECT pg_notify($1, $2)").bind(channel).bind(SENTINEL).execute(pool).await.expect("send sentinel");
    let notification = expect_notification(listener, "sentinel notification").await;
    assert_eq!(notification.payload(), SENTINEL, "{what} must not notify, got {:?}", notification.payload());
}

/// How many backends of this test's database are queued for an advisory lock.
pub async fn advisory_lock_waiters(pool: &PgPool) -> i64 {
    sqlx::query_scalar::<_, i64>(
        "SELECT count(*) FROM pg_locks
         WHERE locktype = 'advisory' AND NOT granted
           AND database = (SELECT oid FROM pg_database WHERE datname = current_database())",
    )
    .fetch_one(pool)
    .await
    .expect("inspect advisory lock waiters")
}

/// Polls until some backend in the test database queues for a dedupe key's advisory lock.
pub async fn wait_for_dedupe_lock_waiter(pool: &PgPool) {
    wait_until(
        Duration::from_secs(5),
        Duration::from_millis(10),
        "nothing queued for the dedupe key's advisory lock",
        || async { advisory_lock_waiters(pool).await > 0 },
    )
    .await;
}

pub async fn wait_for_worker_intake_closed(db: &TestDb, worker_id: Uuid) {
    wait_until(Duration::from_secs(5), Duration::from_millis(10), "worker intake did not close", || async {
        sqlx::query_scalar::<_, bool>("SELECT accepting FROM pgqueue.workers WHERE id = $1")
            .bind(worker_id)
            .fetch_optional(db.queue.pool())
            .await
            .expect("inspect worker intake")
            == Some(false)
    })
    .await;
}

pub async fn wait_for_done_listener(db: &TestDb) {
    wait_for_done_listeners(db.queue.pool(), 1).await;
}

pub async fn wait_for_done_listeners(pool: &PgPool, count: i64) {
    wait_until(
        Duration::from_secs(5),
        Duration::from_millis(10),
        &format!("{count} completion listeners did not subscribe"),
        || async {
            sqlx::query_scalar::<_, i64>(
                "SELECT count(*) FROM pg_stat_activity
                 WHERE datname = current_database() AND query LIKE 'LISTEN %'",
            )
            .fetch_one(pool)
            .await
            .expect("inspect completion listener")
                >= count
        },
    )
    .await;
}

/// The database the suite connects to, to create databases and roles and to read cluster-wide statistics.
pub fn admin_url() -> String {
    std::env::var("DATABASE_URL").unwrap_or_else(|_| "postgres://pgqueue:pgqueue@localhost:3532/pgqueue".to_string())
}

/// Statement counters for the tests that assert how many round trips a
/// path costs. They use `pg_stat_statements`, which `compose.yaml` preloads.
pub struct Stats {
    conn: PgConnection,
    dbid: i64,
}

impl Stats {
    /// Fails on a server without `pg_stat_statements`. Skipping there read as a
    /// pass, and nothing else covers the statement counts these tests assert.
    ///
    /// Probes the view first so parallel tests avoid taking `pg_extension` catalog locks with
    /// `CREATE EXTENSION IF NOT EXISTS` on every call; falls back to installing it once if missing.
    pub async fn new(dbname: &str) -> Self {
        let mut conn = PgConnection::connect(&admin_url()).await.unwrap();
        if sqlx::query("SELECT 1 FROM pg_stat_statements LIMIT 1").fetch_optional(&mut conn).await.is_err() {
            let _ = sqlx::raw_sql("CREATE EXTENSION IF NOT EXISTS pg_stat_statements").execute(&mut conn).await;
            sqlx::query("SELECT 1 FROM pg_stat_statements LIMIT 1").fetch_optional(&mut conn).await.expect(
                "these tests count statements with pg_stat_statements, which the server must preload as compose.yaml does",
            );
        }
        let dbid = sqlx::query_scalar::<_, i64>("SELECT oid::bigint FROM pg_database WHERE datname = $1")
            .bind(dbname)
            .fetch_one(&mut conn)
            .await
            .unwrap();
        Self { conn, dbid }
    }

    /// Counts executions from `pattern` onwards. `pg_stat_statements_reset` is
    /// cluster-wide, so resetting would race every other test in the run;
    /// each test has its own database, so a baseline isolates it instead.
    pub async fn since_now(&mut self, pattern: &'static str) -> StatsCounter {
        let baseline = self.calls(pattern).await;
        StatsCounter { pattern, baseline }
    }

    pub async fn delta(&mut self, counter: &StatsCounter) -> i64 {
        self.calls(counter.pattern).await - counter.baseline
    }

    /// Polls until `counter` has seen `count` executions. Statements arrive
    /// when the runtime gets round to issuing them, so a test that needs some
    /// to have happened waits for them instead of sleeping for a while and
    /// hoping — a starved timer is not the failure these tests are about.
    ///
    /// Takes `&mut self` all the way down, so it cannot be phrased as a
    /// `wait_until` closure.
    pub async fn wait_for_calls(&mut self, counter: &StatsCounter, count: i64, message: &str) {
        let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
        loop {
            let seen = self.delta(counter).await;
            if seen >= count {
                return;
            }
            assert!(tokio::time::Instant::now() < deadline, "{message} ({seen} of {count})");
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }

    /// Total executions of statements matching `pattern` in the test database.
    pub async fn calls(&mut self, pattern: &str) -> i64 {
        sqlx::query_scalar(
            "SELECT COALESCE(sum(calls), 0)::bigint
             FROM pg_stat_statements
             WHERE dbid = $1::oid AND query LIKE $2",
        )
        .bind(self.dbid)
        .bind(pattern)
        .fetch_one(&mut self.conn)
        .await
        .unwrap()
    }
}

pub struct StatsCounter {
    pattern: &'static str,
    baseline: i64,
}

/// `LIKE` is order-sensitive, so this names only what opens the claim
/// statement and what it cannot be without: the `claim_lock` CTE at the top
/// and the `SKIP LOCKED` of its candidate walk. Anchoring on interior text
/// silently matched nothing when the statement's shape changed — which reads
/// exactly like a worker that never claimed.
pub const DEQUEUE_CLAIM: &str = "%WITH claim_lock AS%SKIP LOCKED%";
pub const DEQUEUE_PROBE: &str = "%AS intake_open%";

/// `finish_with_guards` opens with a bare `candidate` CTE, but so do
/// `Database::abort` and the unsettled-claim abort, so a count over this is
/// exact only in a window where neither of those runs. The sweeper's
/// near-identical batch abort opens with `WITH requested AS` and never matches.
pub const FINISH_STATEMENT: &str = "WITH candidate AS%";

/// The per-queue statement `/api/queues` fans out. Distinctive enough on its
/// `has_live_workers` signal, which nothing else selects.
pub const QUEUE_SIGNALS_STATEMENT: &str = "%AS has_live_workers%";

/// A JSON document of `depth` nested objects wrapped around `null`.
pub fn nested_json(depth: usize) -> serde_json::Value {
    let mut value = serde_json::Value::Null;
    for _ in 0..depth {
        value = serde_json::json!({ "a": value });
    }
    value
}
