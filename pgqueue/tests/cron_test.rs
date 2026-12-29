//! Durable cron registry, revision, misfire, and publication integration tests.

use std::sync::Arc;
use std::sync::atomic::{AtomicU32, Ordering};
use std::time::Duration;

use jiff::tz::TimeZone;
use jiff::{SignedDuration, Timestamp};
use jiff_sqlx::ToSqlx;
use pgqueue::__test_support::WorkerShutdownTimeouts;
use pgqueue::{
    CronDefinition, CronMisfirePolicy, CronOptions, Error, JobFilter, JobState, JobStatus, JobType, Queue, Worker,
    WorkerBuilder, WorkerComponent, WorkerHealthStatus, WorkerTimers,
};
use sqlx::PgPool;
use tokio_util::sync::CancellationToken;

use crate::log_contract_test::Lines;
use crate::worker_test::{SilenceableRelay, hold_commits, relayed_queue_named, release_commits, wait_for_held_commits};
use crate::{EnqueueResultTestExt, Stats, TestDb, pool_with_max, stop_run, test_timers, wait_for_some, wait_until};

#[pgqueue::cron("0 * * * *", result_ttl_ms = 3_600_000, revision = 7)]
async fn tick(counter: JobState<Arc<AtomicU32>>) -> anyhow::Result<u32> {
    Ok(counter.0.fetch_add(1, Ordering::SeqCst) + 1)
}

#[pgqueue::cron("0 0 1 1 *")]
async fn yearly(counter: JobState<Arc<AtomicU32>>) -> anyhow::Result<u32> {
    Ok(counter.0.fetch_add(1, Ordering::SeqCst) + 1)
}

#[pgqueue::job(result_ttl_ms = 3_600_000)]
async fn dynamic_tick(_: (), counter: JobState<Arc<AtomicU32>>) -> anyhow::Result<u32> {
    Ok(counter.0.fetch_add(1, Ordering::SeqCst) + 1)
}

fn timers() -> WorkerTimers {
    WorkerTimers { schedule: Duration::from_millis(40), ..test_timers() }
}

fn dynamic_worker_builder(
    queue: Queue,
    expression: &str,
    dedupe_key: &str,
    options: CronOptions,
    counter: Arc<AtomicU32>,
) -> WorkerBuilder {
    Worker::builder(queue)
        .schedule_cron_with_options(expression, dynamic_tick::job(()).dedupe_key(dedupe_key), options)
        .state(counter)
        .timers(timers())
        .poll_interval(Duration::from_millis(20))
        .concurrency(2)
}

fn dynamic_worker(
    queue: Queue,
    expression: &str,
    dedupe_key: &str,
    options: CronOptions,
    counter: Arc<AtomicU32>,
) -> Worker {
    dynamic_worker_builder(queue, expression, dedupe_key, options, counter).build().unwrap()
}

/// The second cron a [`dynamic_worker_with_heartbeat`] registers: a schedule
/// nobody supersedes, sharing the worker's one scheduling loop.
const HEARTBEAT_CRON: &str = "scheduling-heartbeat";

/// A [`dynamic_worker`] that also schedules [`HEARTBEAT_CRON`], so a test can
/// wait for the worker's scheduling loop to have *run* instead of sleeping and
/// hoping it did.
fn dynamic_worker_with_heartbeat(
    queue: Queue,
    expression: &str,
    dedupe_key: &str,
    options: CronOptions,
    counter: Arc<AtomicU32>,
) -> Worker {
    dynamic_worker_builder(queue, expression, dedupe_key, options, counter)
        .schedule_cron_with_options(
            "0 0 1 1 *",
            dynamic_tick::job(()).dedupe_key(HEARTBEAT_CRON),
            skip_options(1, Duration::from_secs(1)),
        )
        .build()
        .unwrap()
}

/// Waits until the worker's scheduling loop has completed `passes` more due
/// checks. `pg_stat_statements` gives negative assertions a real scheduling
/// window without waiting for a minute boundary.
async fn wait_for_scheduling_passes(database: &str, passes: i64) {
    let mut stats = Stats::new(database).await;
    let filters = stats.since_now(CRON_DUE_FILTER).await;
    stats.wait_for_calls(&filters, passes, "the scheduling loop did not tick").await;
}

fn skip_options(revision: u64, grace: Duration) -> CronOptions {
    CronOptions { revision, misfire: CronMisfirePolicy::Skip { grace: Some(grace) } }
}

async fn schedule_cursor(pool: &PgPool, queue: &str, dedupe_key: &str) -> Option<Timestamp> {
    sqlx::query_scalar::<_, jiff_sqlx::Timestamp>(
        "SELECT next_run_at FROM pgqueue.cron_schedules WHERE queue = $1 AND dedupe_key = $2",
    )
    .bind(queue)
    .bind(dedupe_key)
    .fetch_optional(pool)
    .await
    .unwrap()
    .map(jiff_sqlx::Timestamp::to_jiff)
}

/// Drags a schedule's durable cursor into the past so the cron is genuinely
/// due, and answers the cursor it wrote — which is what a worker that declines
/// to schedule the cron leaves untouched.
async fn backdate_schedule(pool: &PgPool, queue: &str, dedupe_key: &str) -> Timestamp {
    sqlx::query_scalar::<_, jiff_sqlx::Timestamp>(
        r#"UPDATE pgqueue.cron_schedules SET next_run_at = now() - interval '5 seconds'
           WHERE queue = $1 AND dedupe_key = $2
           RETURNING next_run_at"#,
    )
    .bind(queue)
    .bind(dedupe_key)
    .fetch_one(pool)
    .await
    .unwrap()
    .to_jiff()
}

async fn cron_jobs_published(pool: &PgPool, queue: &str, dedupe_key: &str) -> i64 {
    sqlx::query_scalar::<_, i64>(
        r#"SELECT count(*) FROM pgqueue.jobs
           WHERE queue = $1 AND dedupe_key = $2 AND kind = 'cron'"#,
    )
    .bind(queue)
    .bind(dedupe_key)
    .fetch_one(pool)
    .await
    .unwrap()
}

/// How many claims the occurrence due at `scheduled_at` holds: one once any
/// scheduler has settled it, published or not.
async fn cron_occurrence_claims(pool: &PgPool, queue: &str, dedupe_key: &str, scheduled_at: Timestamp) -> i64 {
    sqlx::query_scalar::<_, i64>(
        r#"SELECT count(*) FROM pgqueue.cron_occurrences
           WHERE queue = $1 AND dedupe_key = $2 AND scheduled_at = $3"#,
    )
    .bind(queue)
    .bind(dedupe_key)
    .bind(scheduled_at.to_sqlx())
    .fetch_one(pool)
    .await
    .unwrap()
}

pub(crate) async fn wait_for_schedule(pool: &PgPool, queue: &str, dedupe_key: &str) -> Timestamp {
    wait_for_some(Duration::from_secs(15), Duration::from_millis(10), "cron schedule was not reconciled", || {
        schedule_cursor(pool, queue, dedupe_key)
    })
    .await
}

/// A schedule matching one fixed UTC minute of every day, anchored on the minute
/// the fixture is built in, with that minute returned as the occurrence to assert
/// against. A successor a day away leaves grace as the only bound.
async fn daily_schedule(pool: &PgPool) -> (String, Timestamp) {
    let (expression, occurrence) = sqlx::query_as::<_, (String, jiff_sqlx::Timestamp)>(
        "SELECT to_char(anchor AT TIME ZONE 'UTC', 'FMMI FMHH24') || ' * * *', anchor
         FROM (SELECT date_trunc('minute', clock_timestamp()) AS anchor) AS fixture",
    )
    .fetch_one(pool)
    .await
    .unwrap();
    (expression, occurrence.to_jiff())
}

async fn hourly_schedule_half_an_hour_ago(pool: &PgPool) -> (String, Timestamp) {
    let (minute, occurrence) = sqlx::query_as::<_, (i32, jiff_sqlx::Timestamp)>(
        "SELECT extract(minute FROM occurrence)::integer, occurrence
         FROM (
             SELECT date_trunc('minute', clock_timestamp()) - interval '30 minutes' AS occurrence
         ) AS schedule",
    )
    .fetch_one(pool)
    .await
    .unwrap();
    (format!("{minute} * * * *"), occurrence.to_jiff())
}

#[test]
fn test_cron_attribute_exposes_schedule_and_revision() {
    assert_eq!(tick::SCHEDULE, "0 * * * *");
    assert_eq!(tick::CRON_REVISION, 7);
    assert_eq!(tick::NAME, "tick");
}

/// A skip is committed as a publication is, but leaves no job to tell of it. Once its reply was lost with the
/// connection, no later pass found the occurrence due, and nothing said that it had been skipped.
#[sqlx::test(migrations = "./migrations")]
async fn test_a_skip_that_loses_its_reply_is_still_logged(pool: PgPool) {
    hold_commits(&pool, "TG_OP = 'INSERT'").await;
    sqlx::query(
        "CREATE CONSTRAINT TRIGGER hold_commit AFTER INSERT ON pgqueue.cron_occurrences
         DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION hold_commit()",
    )
    .execute(&pool)
    .await
    .unwrap();
    let (relay, queue) = relayed_queue_named(&pool, 4, "skipping").await;
    let options = skip_options(1, Duration::from_millis(1));
    let worker = || {
        Worker::builder(queue.clone())
            .schedule_cron_with_options("0 3 1 1 *", dynamic_tick::job(()).dedupe_key("stale"), options)
            .state(Arc::new(AtomicU32::new(0)))
            .timers(timers())
    };
    // Stores the schedule, of which nothing is due yet.
    let first = worker().burst(true).dequeue_timeout(Duration::from_millis(50)).build().unwrap();
    first.run_until(CancellationToken::new()).await.unwrap();
    let missed = Timestamp::now() - SignedDuration::from_hours(1);
    set_cron_due(&pool, "skipping", "stale", Some(missed)).await;

    let (lines, _recording) = Lines::start();
    let shutdown = CancellationToken::new();
    let run = tokio::spawn(worker().build().unwrap().run_until(shutdown.clone()));
    wait_for_held_commits(&pool, 1).await;
    relay.cut_open_connections();
    release_commits(&pool).await;
    lines.wait_for("skipped stale cron occurrence", 1).await;
    stop_run(&shutdown, run).await;
}

/// Covers builder validation (priority window, manual delay, 6-field expressions), pre-cancelled startup,
/// non-speculative future scheduling, `remove_cron_schedule` scoping/validation, and keyless one-off runs.
#[sqlx::test(migrations = "./migrations")]
async fn test_cron_builder_validation_removal_precancelled_startup_and_one_off(pool: PgPool) {
    let db = TestDb::new(pool.clone()).await;

    // Priority outside the queue's dequeue window is refused at build; inside the window is accepted.
    let bounded = db.another_queue(|builder| builder.name("bounded").priorities(-5, 5)).await;
    let error = Worker::builder(bounded.clone())
        .schedule_cron_with_options(
            "* * * * *",
            dynamic_tick::job(()).dedupe_key("out-of-window").priority(100),
            CronOptions { revision: 1, misfire: CronMisfirePolicy::FireOnce },
        )
        .state(Arc::new(AtomicU32::new(0)))
        .build()
        .expect_err("a cron that can never be claimed must be refused");
    assert!(matches!(error, Error::Config(_)), "{error}");
    assert!(error.to_string().contains("outside this queue's dequeue range"), "{error}");
    Worker::builder(bounded)
        .schedule_cron_with_options(
            "* * * * *",
            dynamic_tick::job(()).dedupe_key("in-window").priority(-5),
            CronOptions { revision: 1, misfire: CronMisfirePolicy::FireOnce },
        )
        .state(Arc::new(AtomicU32::new(0)))
        .build()
        .expect("a claimable priority is accepted");

    // Manual schedule overrides and 6-field expressions are rejected at build.
    let error = Worker::builder(db.queue.clone())
        .schedule_cron("* * * * *", dynamic_tick::job(()).delay(Duration::from_secs(1)))
        .build()
        .unwrap_err();
    assert!(error.to_string().contains("cannot use delay"), "{error}");
    let error =
        Worker::builder(db.queue.clone()).schedule_cron("0 * * * * *", dynamic_tick::job(())).build().unwrap_err();
    assert!(error.to_string().contains("expected 5"), "{error}");

    // A pre-cancelled shutdown token stops cleanly before reconciliation writes anything.
    let constrained = pool_with_max(&pool, 1).await;
    let precancel_queue =
        Queue::builder("postgres://unused").pool(constrained.clone()).name("precancel").connect().await.unwrap();
    let worker = dynamic_worker(
        precancel_queue,
        "0 0 1 1 *",
        "pre-cancelled-startup",
        CronOptions::default(),
        Arc::new(AtomicU32::new(0)),
    );
    let health = worker.health();
    let connection = constrained.acquire().await.unwrap();
    let shutdown = CancellationToken::new();
    shutdown.cancel();
    tokio::time::timeout(Duration::from_secs(1), worker.run_until(shutdown))
        .await
        .expect("pre-cancelled cron worker should stop promptly")
        .expect("pre-cancelled cron worker should stop cleanly");
    let snapshot = health.snapshot();
    assert_eq!(snapshot.status, WorkerHealthStatus::Stopped);
    assert!(snapshot.failures.is_empty());
    drop(connection);
    assert!(schedule_cursor(&pool, "precancel", "pre-cancelled-startup").await.is_none());

    // Reconciling a future cron does not speculatively enqueue future jobs.
    let worker = Worker::builder(db.queue.clone())
        .register_cron(yearly)
        .state(Arc::new(AtomicU32::new(0)))
        .timers(timers())
        .build()
        .unwrap();
    let shutdown = CancellationToken::new();
    let run = tokio::spawn(worker.run_until(shutdown.clone()));
    let next = wait_for_schedule(&pool, db.queue.name(), "cron:yearly").await;
    let now = sqlx::query_scalar::<_, jiff_sqlx::Timestamp>("SELECT now()").fetch_one(&pool).await.unwrap().to_jiff();
    assert!(next > now);
    assert_eq!(db.queue.counts().await.unwrap().scheduled, 0);
    assert_eq!(
        sqlx::query_scalar::<_, i64>("SELECT count(*) FROM pgqueue.jobs WHERE queue = $1 AND kind = 'cron'")
            .bind(db.queue.name())
            .fetch_one(&pool)
            .await
            .unwrap(),
        0
    );
    stop_run(&shutdown, run).await;

    // `remove_cron_schedule` removes only the named queue's schedule and validates the key.
    let other = db.another_queue(|builder| builder.name("other")).await;
    assert!(!other.remove_cron_schedule("cron:yearly").await.unwrap());
    assert!(db.queue.remove_cron_schedule("cron:yearly").await.unwrap());
    assert_eq!(schedule_cursor(&pool, db.queue.name(), "cron:yearly").await, None);
    assert!(!db.queue.remove_cron_schedule("cron:yearly").await.unwrap());
    for invalid in ["bad\0key".to_string(), "x".repeat(256)] {
        assert!(matches!(db.queue.remove_cron_schedule(&invalid).await, Err(Error::Config(_))));
    }

    // A cron job can also run as a keyless one-off enqueue.
    let counter = Arc::new(AtomicU32::new(0));
    let handle = db.queue.enqueue(yearly::job()).await.unwrap().unwrap();
    let worker = Worker::builder(db.queue.clone())
        .register_cron(yearly)
        .state(counter)
        .timers(timers())
        .poll_interval(Duration::from_millis(20))
        .burst(true)
        .dequeue_timeout(Duration::from_millis(150))
        .build()
        .unwrap();
    worker.run_until(CancellationToken::new()).await.unwrap();
    assert_eq!(handle.wait(Some(Duration::from_secs(2))).await.unwrap(), 1);
    assert!(handle.fetch_job().await.unwrap().dedupe_key.is_none());
}

/// Covers multi-worker at-most-once publication, dynamic `revision = 0` execution, and rewound-cursor idempotence.
#[sqlx::test(migrations = "./migrations")]
async fn test_cron_publishes_each_occurrence_at_most_once_across_workers_and_rewinds(pool: PgPool) {
    let db = TestDb::new(pool.clone()).await;
    let counter = Arc::new(AtomicU32::new(0));
    let rewind_key = "dynamic-rewound";
    let build_worker = |queue: Queue| {
        Worker::builder(queue)
            .register_cron(tick)
            .schedule_cron_with_options(
                "0 3 * * *",
                repro_cron_tick::job(()).dedupe_key(rewind_key),
                skip_options(0, Duration::from_secs(60)),
            )
            .state(counter.clone())
            .timers(timers())
            .poll_interval(Duration::from_millis(20))
            .build()
            .unwrap()
    };
    let worker_a = build_worker(db.queue.clone());
    let worker_b = build_worker(db.another_queue(|builder| builder).await);
    let shutdown_a = CancellationToken::new();
    let shutdown_b = CancellationToken::new();
    let run_a = tokio::spawn(worker_a.run_until(shutdown_a.clone()));
    let run_b = tokio::spawn(worker_b.run_until(shutdown_b.clone()));

    wait_for_schedule(&pool, db.queue.name(), "cron:tick").await;
    wait_for_schedule(&pool, db.queue.name(), rewind_key).await;
    set_cron_due(&pool, db.queue.name(), "cron:tick", None).await;

    wait_until(Duration::from_secs(5), Duration::from_millis(10), "cron occurrences did not run", || async {
        counter.load(Ordering::SeqCst) >= 1
    })
    .await;
    stop_run(&shutdown_b, run_b).await;

    // A handler counts its run before the worker records the job as complete.
    let (published, occurrences) = wait_for_some(
        Duration::from_secs(10),
        Duration::from_millis(10),
        "the cron runs and the completed cron jobs never matched",
        || async {
            let fired = counter.load(Ordering::SeqCst);
            let (published, occurrences, completed) = sqlx::query_as::<_, (i64, i64, i64)>(
                r#"SELECT count(*), count(DISTINCT scheduled_at),
                          count(*) FILTER (WHERE status = 'complete')
                   FROM pgqueue.jobs
                   WHERE queue = $1 AND name = 'tick' AND kind = 'cron'"#,
            )
            .bind(db.queue.name())
            .fetch_one(&pool)
            .await
            .unwrap();
            (completed == i64::from(fired)).then_some((published, occurrences))
        },
    )
    .await;
    assert_eq!(published, occurrences, "two workers published the same occurrence more than once");

    // Dynamic `revision = 0` runs and claims its occurrence; rewinding the cursor to the same instant
    // must not publish a second job because the occurrence claim already exists.
    let due = set_cron_due(&pool, db.queue.name(), rewind_key, None).await;
    wait_until(
        Duration::from_secs(15),
        Duration::from_millis(10),
        "the due dynamic occurrence did not complete",
        || async {
            sqlx::query_scalar::<_, i64>(
                "SELECT count(*) FROM pgqueue.jobs
                 WHERE queue = $1 AND dedupe_key = $2 AND kind = 'cron' AND status = 'complete'",
            )
            .bind(db.queue.name())
            .bind(rewind_key)
            .fetch_one(&pool)
            .await
            .unwrap()
                == 1
        },
    )
    .await;
    let occurrence = sqlx::query_scalar::<_, jiff_sqlx::Timestamp>(
        "SELECT scheduled_at FROM pgqueue.cron_occurrences WHERE queue = $1 AND dedupe_key = $2",
    )
    .bind(db.queue.name())
    .bind(rewind_key)
    .fetch_one(&pool)
    .await
    .unwrap()
    .to_jiff();
    assert_eq!(occurrence, due, "the cursor is what was claimed and published");

    sqlx::query("DELETE FROM pgqueue.jobs WHERE queue = $1 AND dedupe_key = $2")
        .bind(db.queue.name())
        .bind(rewind_key)
        .execute(&pool)
        .await
        .unwrap();

    set_cron_due(&pool, db.queue.name(), rewind_key, Some(due)).await;
    wait_until(
        Duration::from_secs(15),
        Duration::from_millis(10),
        "the scheduler never ran against the rewound cursor",
        || async {
            schedule_cursor(&pool, db.queue.name(), rewind_key).await.is_some_and(|next| next > Timestamp::now())
        },
    )
    .await;
    assert_eq!(
        cron_jobs_published(&pool, db.queue.name(), rewind_key).await,
        0,
        "an occurrence whose claim already exists must not be published twice"
    );
    assert_eq!(
        cron_occurrence_claims(&pool, db.queue.name(), rewind_key, occurrence).await,
        1,
        "the original claim is what refused the republish"
    );

    stop_run(&shutdown_a, run_a).await;
}

/// Covers burst scheduling of due crons, upgrading crons left unreconciled by startup budget,
/// leaving occurrences past the start boundary untouched, and failing at `dequeue_timeout` on persistent errors.
#[sqlx::test(migrations = "./migrations")]
async fn test_burst_worker_schedules_due_upgraded_bounded_and_failing_crons(pool: PgPool) {
    let db = TestDb::new(pool.clone()).await;
    let counter = Arc::new(AtomicU32::new(0));
    let (hourly_expr, missed) = hourly_schedule_half_an_hour_ago(&pool).await;
    let fire_once = CronOptions { revision: 1, misfire: CronMisfirePolicy::FireOnce };

    // Register all four initial schedules on one setup worker.
    let setup = Worker::builder(db.queue.clone())
        .schedule_cron_with_options(&hourly_expr, dynamic_tick::job(()).dedupe_key("burst-due-cron"), fire_once)
        .schedule_cron_with_options(
            &hourly_expr,
            dynamic_tick::job(()).dedupe_key("burst-unreconciled-upgrade"),
            fire_once,
        )
        .schedule_cron_with_options("* * * * *", dynamic_tick::job(()).dedupe_key("burst-cron-boundary"), fire_once)
        .schedule_cron_with_options(
            &hourly_expr,
            dynamic_tick::job(()).dedupe_key("burst-persistent-schedule-failure"),
            fire_once,
        )
        .state(counter.clone())
        .timers(timers())
        .poll_interval(Duration::from_millis(20))
        .build()
        .unwrap();
    let shutdown = CancellationToken::new();
    let run = tokio::spawn(setup.run_until(shutdown.clone()));
    for key in [
        "burst-due-cron",
        "burst-unreconciled-upgrade",
        "burst-cron-boundary",
        "burst-persistent-schedule-failure",
    ] {
        wait_for_schedule(&pool, db.queue.name(), key).await;
    }
    stop_run(&shutdown, run).await;

    // 1. Runs a due cron before declaring the queue drained even with a 1ns dequeue_timeout.
    counter.store(0, Ordering::SeqCst);
    set_cron_due(&pool, db.queue.name(), "burst-due-cron", Some(missed)).await;
    let worker = dynamic_worker_builder(db.queue.clone(), &hourly_expr, "burst-due-cron", fire_once, counter.clone())
        .concurrency(1)
        .burst(true)
        .dequeue_timeout(Duration::from_nanos(1))
        .build()
        .unwrap();
    tokio::time::timeout(Duration::from_secs(5), worker.run_until(CancellationToken::new()))
        .await
        .expect("burst worker did not stop")
        .unwrap();
    assert_eq!(counter.load(Ordering::SeqCst), 1);
    assert_eq!(
        sqlx::query_scalar::<_, i64>(
            "SELECT count(*) FROM pgqueue.jobs WHERE queue = $1 AND dedupe_key = $2 AND status = 'complete'",
        )
        .bind(db.queue.name())
        .bind("burst-due-cron")
        .fetch_one(&pool)
        .await
        .unwrap(),
        1
    );

    // 2. Upgrades a cron whose revision bump was left unreconciled by a tight startup budget.
    counter.store(0, Ordering::SeqCst);
    set_cron_due(&pool, db.queue.name(), "burst-unreconciled-upgrade", Some(missed)).await;
    let upgraded = CronOptions { revision: 2, misfire: CronMisfirePolicy::FireOnce };
    let worker =
        dynamic_worker_builder(db.queue.clone(), &hourly_expr, "burst-unreconciled-upgrade", upgraded, counter.clone())
            .concurrency(1)
            .burst(true)
            .dequeue_timeout(Duration::from_nanos(1))
            .build()
            .unwrap();
    let health = worker.health();
    tokio::time::timeout(Duration::from_secs(5), worker.run_until(CancellationToken::new()))
        .await
        .expect("burst worker did not stop")
        .unwrap();
    assert_eq!(counter.load(Ordering::SeqCst), 1, "the due occurrence was not published");
    let revision = sqlx::query_scalar::<_, i64>(
        "SELECT revision FROM pgqueue.cron_schedules WHERE queue = $1 AND dedupe_key = $2",
    )
    .bind(db.queue.name())
    .bind("burst-unreconciled-upgrade")
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(revision, 2, "the pending revision was never reconciled");
    let failures = health.snapshot().failures;
    assert!(failures.is_empty(), "{failures:?}");

    // 3. Leaves cron occurrences after its start boundary untouched.
    sqlx::query("DELETE FROM pgqueue.jobs WHERE queue = $1 AND dedupe_key = $2")
        .bind(db.queue.name())
        .bind("burst-cron-boundary")
        .execute(&pool)
        .await
        .unwrap();
    sqlx::query("DELETE FROM pgqueue.cron_occurrences WHERE queue = $1 AND dedupe_key = $2")
        .bind(db.queue.name())
        .bind("burst-cron-boundary")
        .execute(&pool)
        .await
        .unwrap();
    // The occurrence is only due until the next minute begins, which must not happen before the burst has published it.
    let left_in_minute: f64 = sqlx::query_scalar("SELECT 60 - extract(second FROM clock_timestamp())::float8")
        .fetch_one(&pool)
        .await
        .unwrap();
    if left_in_minute < 5.0 {
        tokio::time::sleep(Duration::from_secs_f64(left_in_minute + 0.1)).await;
    }
    let start_occurrence = sqlx::query_scalar::<_, jiff_sqlx::Timestamp>(
        "UPDATE pgqueue.cron_schedules
         SET next_run_at = date_trunc('minute', clock_timestamp())
         WHERE queue = $1 AND dedupe_key = $2
         RETURNING next_run_at",
    )
    .bind(db.queue.name())
    .bind("burst-cron-boundary")
    .fetch_one(&pool)
    .await
    .unwrap()
    .to_jiff();
    counter.store(0, Ordering::SeqCst);
    let worker =
        dynamic_worker_builder(db.queue.clone(), "* * * * *", "burst-cron-boundary", fire_once, counter.clone())
            .timers(WorkerTimers { schedule: Duration::from_millis(20), ..test_timers() })
            .concurrency(1)
            .burst(true)
            .dequeue_timeout(Duration::from_millis(150))
            .build()
            .unwrap();
    tokio::time::timeout(Duration::from_secs(4), worker.run_until(CancellationToken::new()))
        .await
        .expect("burst worker kept scheduling future cron occurrences")
        .unwrap();
    assert_eq!(counter.load(Ordering::SeqCst), 1);
    let published = sqlx::query_scalar::<_, jiff_sqlx::Timestamp>(
        "SELECT scheduled_at FROM pgqueue.jobs WHERE queue = $1 AND dedupe_key = $2",
    )
    .bind(db.queue.name())
    .bind("burst-cron-boundary")
    .fetch_one(&pool)
    .await
    .unwrap()
    .to_jiff();
    assert!(published >= start_occurrence, "the burst published an occurrence before its cursor: {published}");
    assert_eq!(
        schedule_cursor(&pool, db.queue.name(), "burst-cron-boundary").await,
        Some(published + SignedDuration::from_mins(1)),
        "the burst worker did not leave its cursor at the published occurrence's successor"
    );

    // 4. Fails at dequeue_timeout when schedule_cron fails persistently while cron_schedules stays intact.
    set_cron_due(&pool, db.queue.name(), "burst-persistent-schedule-failure", Some(missed)).await;
    sqlx::raw_sql(
        "CREATE OR REPLACE FUNCTION pgqueue.fail_cron_job_insert() RETURNS trigger AS $$
         BEGIN
             RAISE EXCEPTION 'injected cron job insert failure';
         END;
         $$ LANGUAGE plpgsql;
         CREATE TRIGGER fail_cron_job_insert
         BEFORE INSERT ON pgqueue.jobs
         FOR EACH ROW
         WHEN (NEW.kind = 'cron')
         EXECUTE FUNCTION pgqueue.fail_cron_job_insert();",
    )
    .execute(&pool)
    .await
    .unwrap();
    let worker = pgqueue::__test_support::worker_shutdown_timeouts(
        dynamic_worker_builder(db.queue.clone(), &hourly_expr, "burst-persistent-schedule-failure", fire_once, counter)
            .concurrency(1)
            .burst(true)
            .dequeue_timeout(Duration::from_millis(200)),
        // Far above the time bound below, which verifies that a burst caps it.
        WorkerShutdownTimeouts { retry_interval: Duration::from_secs(60), ..WorkerShutdownTimeouts::default() },
    )
    .build()
    .unwrap();
    let mut health = worker.health();
    let run = tokio::spawn(worker.run_until(CancellationToken::new()));
    let first_failure = tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let snapshot = health.changed().await;
            if !snapshot.failures.is_empty() || snapshot.status == WorkerHealthStatus::Stopped {
                return std::time::Instant::now();
            }
        }
    })
    .await
    .expect("scheduler never reported its persistent failure");
    let result = tokio::time::timeout(Duration::from_secs(30), run)
        .await
        .expect("burst worker spun past dequeue_timeout on persistent schedule_cron failure")
        .unwrap();
    assert!(matches!(result, Err(Error::WorkerTask(_))), "expected burst timeout error, got {result:?}");
    assert!(
        first_failure.elapsed() < Duration::from_secs(15),
        "burst cron retry pause overshot dequeue_timeout by a full retry interval: {:?}",
        first_failure.elapsed()
    );
}

/// Crons that have all missed an occurrence. Their queue has three connections, so that its workers publish one cron at
/// a time.
struct MissedCrons {
    queue: Queue,
    expression: String,
    keys: Vec<String>,
    counter: Arc<AtomicU32>,
}

impl MissedCrons {
    async fn new(pool: &PgPool, keys: impl IntoIterator<Item = String>) -> Self {
        let queue = Queue::builder("postgres://unused").pool(pool_with_max(pool, 3).await).connect().await.unwrap();
        let (expression, missed) = hourly_schedule_half_an_hour_ago(pool).await;
        let crons = Self { queue, expression, keys: keys.into_iter().collect(), counter: Arc::default() };
        let shutdown = CancellationToken::new();
        let run = tokio::spawn(crons.worker(1).build().unwrap().run_until(shutdown.clone()));
        for key in &crons.keys {
            wait_for_schedule(pool, crons.queue.name(), key).await;
        }
        stop_run(&shutdown, run).await;
        for key in &crons.keys {
            set_cron_due(pool, crons.queue.name(), key, Some(missed)).await;
        }
        crons
    }

    fn worker(&self, revision: u64) -> WorkerBuilder {
        let options = CronOptions { revision, misfire: CronMisfirePolicy::FireOnce };
        let mut worker = Worker::builder(self.queue.clone());
        for key in &self.keys {
            let job = dynamic_tick::job(()).dedupe_key(key);
            worker = worker.schedule_cron_with_options(&self.expression, job, options);
        }
        worker.state(self.counter.clone()).timers(timers()).poll_interval(Duration::from_millis(20)).concurrency(1)
    }

    /// Runs a burst that has a new revision of every cron, a budget of a nanosecond, and `pass_timeout` in place of the
    /// shipped minute.
    async fn burst(&self, pass_timeout: Duration) -> Result<(), Error> {
        self.burst_with_health(pass_timeout).await.0
    }

    /// As [`Self::burst`], but also returns what the scheduler's health said on the way, each message once.
    async fn burst_with_health(&self, pass_timeout: Duration) -> (Result<(), Error>, Vec<String>) {
        let burst = self.worker(2).burst(true).dequeue_timeout(Duration::from_nanos(1));
        let burst = pgqueue::__test_support::worker_cron_pass_timeout(burst, pass_timeout).build().unwrap();
        let mut health = burst.health();
        let mut messages = Vec::new();
        let run = tokio::time::timeout(Duration::from_secs(60), burst.run_until(CancellationToken::new()));
        let mut run = std::pin::pin!(run);
        loop {
            tokio::select! {
                biased;
                snapshot = health.changed() => {
                    let failures = snapshot.failures.into_iter();
                    let scheduler = failures.filter(|failure| failure.component == WorkerComponent::Scheduler);
                    messages.extend(scheduler.map(|failure| failure.message));
                    messages.dedup();
                }
                result = &mut run => return (result.expect("the burst did not end"), messages),
            }
        }
    }
}

/// A burst has no later pass to leave a locked cron to, so it waits for the lock, however short its dequeue timeout,
/// and gives up after a minute. A locked cron used to hold up those behind it, and the burst gave up on them as well.
#[sqlx::test(migrations = "./migrations")]
async fn test_a_burst_publishes_its_free_crons_before_it_waits_for_locked_ones(pool: PgPool) {
    let (held, free) = (["schedule-held", "key-held"], ["free-1", "free-2", "free-3", "free-4"]);
    let crons = MissedCrons::new(&pool, held.into_iter().chain(free).map(str::to_owned)).await;
    let mut holder = pool.begin().await.unwrap();
    sqlx::query("SELECT 1 FROM pgqueue.cron_schedules WHERE queue = $1 AND dedupe_key = $2 FOR UPDATE")
        .bind(crons.queue.name())
        .bind(held[0])
        .execute(&mut *holder)
        .await
        .unwrap();
    let duplicate = dynamic_tick::job(()).dedupe_key(held[1]).delay(Duration::from_secs(60));
    crons.queue.enqueue_in(&mut holder, duplicate).await.unwrap();

    let started = std::time::Instant::now();
    let limit = Duration::from_secs(3);
    let result = crons.burst(limit).await;
    assert!(matches!(result, Err(Error::WorkerTask(reason)) if reason.contains("locks")), "{result:?}");
    assert!(started.elapsed() >= limit, "the burst gave up after {:?}", started.elapsed());
    for key in free {
        assert_eq!(cron_jobs_published(&pool, crons.queue.name(), key).await, 1, "{key}");
    }

    let (lines, _guard) = Lines::start();
    let release = async {
        // Logged when the lock is in the way for the third time in a row.
        lines.wait_for("other transactions hold a lock the cron needs; occurrence deferred", 1).await;
        assert_eq!(crons.counter.load(Ordering::SeqCst), 0, "a burst publishes its crons before it runs jobs");
        holder.rollback().await.unwrap();
    };
    let (result, ()) = tokio::join!(crons.burst(Duration::from_secs(15)), release);
    result.unwrap();
    for key in held {
        assert_eq!(cron_jobs_published(&pool, crons.queue.name(), key).await, 1, "{key}");
    }
    assert_eq!(crons.counter.load(Ordering::SeqCst), 6);
}

/// Each locked cron takes a burst two seconds, so enough of them fill a pass. The burst used to give up after it, with
/// crons it had never tried.
#[sqlx::test(migrations = "./migrations")]
async fn test_a_burst_tries_every_cron_however_many_are_locked(pool: PgPool) {
    // The free one, and the wait for locks at the end, take four passes anyway, each with time for up to 25 locks.
    const HELD: usize = 110;
    let crons = MissedCrons::new(&pool, (0..HELD).map(|index| format!("held-{index}")).chain(["free".into()])).await;
    let mut holder = pool.begin().await.unwrap();
    sqlx::query("SELECT 1 FROM pgqueue.cron_schedules WHERE queue = $1 AND dedupe_key <> 'free' FOR UPDATE")
        .bind(crons.queue.name())
        .execute(&mut *holder)
        .await
        .unwrap();

    let (lines, _guard) = Lines::start();
    let result = crons.burst(Duration::from_secs(3)).await;
    assert!(matches!(result, Err(Error::WorkerTask(reason)) if reason.contains("locks")), "{result:?}");
    assert_eq!(cron_jobs_published(&pool, crons.queue.name(), "free").await, 1);
    // Logged the first time in a row that a cron meets a lock.
    let tried = lines.saying("cron schedule row is locked by another transaction; reconciliation deferred");
    assert_eq!(tried.len(), HELD);
}

/// The dequeue timeout also bounds how long a burst's crons may keep failing. A burst that has waited longer than that
/// for a lock still gets over a connection that is lost then.
#[sqlx::test(migrations = "./migrations")]
async fn test_a_burst_that_waits_for_a_lock_gets_over_a_lost_connection(pool: PgPool) {
    const DEQUEUE_TIMEOUT: Duration = Duration::from_secs(2);
    let crons = MissedCrons::new(&pool, ["held".into()]).await;
    let mut holder = pool.begin().await.unwrap();
    let duplicate = dynamic_tick::job(()).dedupe_key("held").delay(Duration::from_secs(60));
    crons.queue.enqueue_in(&mut holder, duplicate).await.unwrap();

    let (lines, _guard) = Lines::start();
    let burst = crons.worker(2).burst(true).dequeue_timeout(DEQUEUE_TIMEOUT).build().unwrap();
    let interfere = async {
        tokio::time::sleep(DEQUEUE_TIMEOUT + Duration::from_millis(500)).await;
        wait_until(
            Duration::from_secs(10),
            Duration::from_millis(25),
            "cron scheduling never failed on a terminated lock waiter",
            || async {
                if !lines.saying("cron scheduling failed").is_empty() {
                    return true;
                }
                let _ = sqlx::query_scalar::<_, bool>(
                    "SELECT coalesce(bool_or(pg_terminate_backend(pid)), false) FROM pg_stat_activity
                     WHERE datname = current_database() AND wait_event_type = 'Lock'",
                )
                .fetch_one(&pool)
                .await
                .unwrap();
                !lines.saying("cron scheduling failed").is_empty()
            },
        )
        .await;
        holder.rollback().await.unwrap();
    };
    let (result, ()) = tokio::join!(burst.run_until(CancellationToken::new()), interfere);
    result.unwrap();
    assert_eq!(cron_jobs_published(&pool, crons.queue.name(), "held").await, 1);
}

/// A burst whose pass is cut off in the middle of a publication cannot tell what became of its cron, and says so.
#[sqlx::test(migrations = "./migrations")]
async fn test_a_burst_whose_pass_is_cut_off_fails(pool: PgPool) {
    let crons = MissedCrons::new(&pool, ["stalled".into()]).await;
    let (relay, options) = SilenceableRelay::start(&pool).await;
    relay.stall_statement("INSERT INTO pgqueue.cron_occurrences");
    // Nothing prepared, so every statement carries its text for the relay to recognize.
    let options = options.statement_cache_capacity(0);
    let relayed = sqlx::postgres::PgPoolOptions::new().max_connections(3).connect_with(options).await.unwrap();
    let queue = Queue::builder("postgres://unused").pool(relayed).connect().await.unwrap();
    let crons = MissedCrons { queue, ..crons };

    let (result, health) = crons.burst_with_health(Duration::from_secs(2)).await;
    assert!(matches!(result, Err(Error::WorkerTask(_))), "the burst ended well without its cron: {result:?}");
    assert!(relay.has_stalled_the_statement(), "the publication was never sent");
    assert_eq!(cron_jobs_published(&pool, crons.queue.name(), "stalled").await, 0);
    assert_eq!(health, ["cron scheduling pass exceeded its deadline"]);
}

/// A cron that is locked while a peer publishes it is done once the peer has committed. A burst that still counted it
/// as locked would wait out its minute, and then fail with every cron published.
#[sqlx::test(migrations = "./migrations")]
async fn test_a_burst_ends_once_a_peer_has_published_its_locked_cron(pool: PgPool) {
    let crons = MissedCrons::new(&pool, ["shared".into()]).await;
    let mut peer = pool.begin().await.unwrap();
    let published = dynamic_tick::job(()).dedupe_key("shared").delay(Duration::from_secs(3600));
    crons.queue.enqueue_in(&mut peer, published).await.unwrap();
    let (lines, _guard) = Lines::start();
    let publish = async {
        lines.wait_for("other transactions hold a lock the cron needs; occurrence deferred", 1).await;
        let next = Timestamp::now() + SignedDuration::from_hours(1);
        // Update on a separate connection so this transaction does not invert schedule_cron's lock order
        // (cron_schedules row lock before dedupe advisory lock) and deadlock under load.
        set_cron_due(&pool, crons.queue.name(), "shared", Some(next)).await;
        peer.commit().await.unwrap();
    };
    let (result, ()) = tokio::join!(crons.burst(Duration::from_secs(12)), publish);
    result.unwrap();
}

/// Each pass takes the crons in an order of its own. Failures listed in that order would look like news to whoever
/// watches the worker's health, pass after pass.
#[sqlx::test(migrations = "./migrations")]
async fn test_failing_crons_are_reported_in_the_same_order_every_time(pool: PgPool) {
    let crons = MissedCrons::new(&pool, (0..8).map(|index| format!("cron-{index}"))).await;
    // With a new revision, a cron has its schedule stored again before anything is published.
    for (table, revision) in [("jobs", 1), ("cron_schedules", 2)] {
        let refuse = format!(
            "CREATE OR REPLACE FUNCTION refuse() RETURNS trigger LANGUAGE plpgsql AS $$
             BEGIN RAISE EXCEPTION 'refused %', NEW.dedupe_key; END $$;
             CREATE TRIGGER refuse BEFORE INSERT OR UPDATE ON pgqueue.{table} FOR EACH ROW EXECUTE FUNCTION refuse()"
        );
        sqlx::raw_sql(sqlx::AssertSqlSafe(refuse)).execute(&pool).await.unwrap();
        let worker = crons.worker(revision).build().unwrap();
        let health = worker.health();
        let shutdown = CancellationToken::new();
        let run = tokio::spawn(worker.run_until(shutdown.clone()));
        let refusals = || {
            let failures = health.snapshot().failures.into_iter();
            let mut scheduler = failures.filter(|failure| failure.component == WorkerComponent::Scheduler);
            let message = scheduler.next().map(|failure| failure.message).unwrap_or_default();
            message.split("; ").map(str::to_owned).collect::<Vec<_>>()
        };
        wait_until(Duration::from_secs(10), Duration::from_millis(5), "not every cron was refused", || async {
            refusals().len() == crons.keys.len()
        })
        .await;
        assert!(refusals().is_sorted(), "{table}: {:?}", refusals());
        stop_run(&shutdown, run).await;
        sqlx::raw_sql(sqlx::AssertSqlSafe(format!("DROP TRIGGER refuse ON pgqueue.{table}")))
            .execute(&pool)
            .await
            .unwrap();
    }
}

/// A burst with more due crons than one scheduling pass has time for goes on with the next pass, however short its
/// dequeue timeout. It used to fail, and the publication that its pass was cut off in was never logged.
#[sqlx::test(migrations = "./migrations")]
async fn test_a_burst_publishes_and_logs_more_crons_than_one_pass_has_time_for(pool: PgPool) {
    const CRONS: usize = 30;
    let crons = MissedCrons::new(&pool, (0..CRONS).map(|index| format!("cron-{index}"))).await;
    // Storing the new revision of a cron and publishing its occurrence each take a tenth of a second to commit.
    sqlx::raw_sql(
        "CREATE FUNCTION slow_commit() RETURNS trigger LANGUAGE plpgsql AS $$
         BEGIN PERFORM pg_sleep(0.1); RETURN NULL; END $$;
         CREATE CONSTRAINT TRIGGER slow_commit AFTER UPDATE OF next_run_at ON pgqueue.cron_schedules
         DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION slow_commit()",
    )
    .execute(&pool)
    .await
    .unwrap();
    let (lines, _guard) = Lines::start();
    let (result, health) = crons.burst_with_health(Duration::from_secs(3)).await;
    result.unwrap();
    assert!(lines.saying("cron scheduling pass exceeded its deadline").len() >= 2, "two passes were enough");
    assert!(health.iter().any(|message| message.contains("pass exceeded its deadline")), "{health:?}");
    assert_eq!(lines.saying("published cron occurrence").len(), CRONS);
    assert_eq!(crons.counter.load(Ordering::SeqCst), CRONS as u32);
}

/// Covers all cron misfire policies (`Skip` within grace, stale skip, stale catch-up within recent grace,
/// stale cursor + stale recent occurrence, `FireOnce`) and foreign live dedupe holders on one worker.
#[sqlx::test(migrations = "./migrations")]
async fn test_cron_misfire_policies_and_foreign_live_holder(pool: PgPool) {
    let db = TestDb::new(pool.clone()).await;
    let counter = Arc::new(AtomicU32::new(0));
    let (daily_expr, daily_occ) = daily_schedule(&pool).await;
    let (hourly_expr, hourly_occ) = hourly_schedule_half_an_hour_ago(&pool).await;

    let worker = Worker::builder(db.queue.clone())
        .schedule_cron_with_options(
            &daily_expr,
            dynamic_tick::job(()).dedupe_key("within-grace"),
            skip_options(1, Duration::from_secs(600)),
        )
        .schedule_cron_with_options(
            &hourly_expr,
            dynamic_tick::job(()).dedupe_key("stale-skip"),
            skip_options(1, Duration::from_secs(1)),
        )
        .schedule_cron_with_options(
            &hourly_expr,
            dynamic_tick::job(()).dedupe_key("stale-catch-up"),
            skip_options(1, Duration::from_secs(45 * 60)),
        )
        .schedule_cron_with_options(
            &hourly_expr,
            dynamic_tick::job(()).dedupe_key("stale-both"),
            skip_options(1, Duration::from_secs(1)),
        )
        .schedule_cron_with_options(
            &daily_expr,
            dynamic_tick::job(()).dedupe_key("fire-once"),
            CronOptions { revision: 1, misfire: CronMisfirePolicy::FireOnce },
        )
        .schedule_cron_with_options(
            &daily_expr,
            dynamic_tick::job(()).dedupe_key("foreign-holder"),
            skip_options(1, Duration::from_secs(600)),
        )
        .state(counter.clone())
        .timers(timers())
        .poll_interval(Duration::from_millis(20))
        .concurrency(2)
        .build()
        .unwrap();
    let shutdown = CancellationToken::new();
    let run = tokio::spawn(worker.run_until(shutdown.clone()));
    for key in [
        "within-grace",
        "stale-skip",
        "stale-catch-up",
        "stale-both",
        "fire-once",
        "foreign-holder",
    ] {
        wait_for_schedule(&pool, db.queue.name(), key).await;
    }

    // 1. Skip within grace publishes and sends a wakeup notification.
    let mut wakeups = crate::listen(&pool, &pgqueue::__test_support::notify_channel(db.queue.name())).await;
    set_cron_due(&pool, db.queue.name(), "within-grace", Some(daily_occ)).await;
    wait_until(Duration::from_secs(3), Duration::from_millis(10), "durable occurrence was not published", || async {
        counter.load(Ordering::SeqCst) == 1
    })
    .await;
    crate::expect_notification(&mut wakeups, "the occurrence").await;

    // 2-6. Arm the remaining five policies together.
    let owner = db
        .queue
        .enqueue(yearly::job().dedupe_key("foreign-holder").delay(Duration::from_secs(60)))
        .await
        .unwrap()
        .unwrap();
    let stale_hourly = hourly_occ - SignedDuration::from_hours(1);
    let old_daily_cursor = daily_occ - SignedDuration::from_hours(48);
    set_cron_due(&pool, db.queue.name(), "stale-skip", Some(hourly_occ)).await;
    set_cron_due(&pool, db.queue.name(), "stale-catch-up", Some(stale_hourly)).await;
    set_cron_due(&pool, db.queue.name(), "stale-both", Some(stale_hourly)).await;
    set_cron_due(&pool, db.queue.name(), "fire-once", Some(old_daily_cursor)).await;
    set_cron_due(&pool, db.queue.name(), "foreign-holder", Some(daily_occ)).await;

    wait_until(
        Duration::from_secs(5),
        Duration::from_millis(10),
        "misfire policies and foreign holder did not settle",
        || async {
            counter.load(Ordering::SeqCst) == 3
                && schedule_cursor(&pool, db.queue.name(), "stale-skip").await.is_some_and(|cursor| cursor > hourly_occ)
                && schedule_cursor(&pool, db.queue.name(), "stale-both").await.is_some_and(|cursor| cursor > hourly_occ)
                && schedule_cursor(&pool, db.queue.name(), "foreign-holder")
                    .await
                    .is_some_and(|cursor| cursor > daily_occ)
        },
    )
    .await;
    stop_run(&shutdown, run).await;

    // Verify within-grace.
    let scheduled_at = sqlx::query_scalar::<_, jiff_sqlx::Timestamp>(
        "SELECT scheduled_at FROM pgqueue.jobs WHERE queue = $1 AND dedupe_key = $2 AND kind = 'cron'",
    )
    .bind(db.queue.name())
    .bind("within-grace")
    .fetch_one(&pool)
    .await
    .unwrap()
    .to_jiff();
    assert_eq!(scheduled_at, daily_occ);

    // Verify stale-skip.
    assert_eq!(cron_jobs_published(&pool, db.queue.name(), "stale-skip").await, 0);
    assert_eq!(cron_occurrence_claims(&pool, db.queue.name(), "stale-skip", hourly_occ).await, 1);

    // Verify stale-catch-up publishes the recent occurrence within grace and advances past it.
    let catch_up_at = sqlx::query_scalar::<_, jiff_sqlx::Timestamp>(
        "SELECT scheduled_at FROM pgqueue.jobs WHERE queue = $1 AND dedupe_key = $2 AND kind = 'cron'",
    )
    .bind(db.queue.name())
    .bind("stale-catch-up")
    .fetch_one(&pool)
    .await
    .unwrap()
    .to_jiff();
    assert_eq!(catch_up_at, hourly_occ, "catch-up must publish the most recent occurrence, not the stale cursor");
    assert_eq!(
        schedule_cursor(&pool, db.queue.name(), "stale-catch-up").await,
        Some(hourly_occ + SignedDuration::from_hours(1)),
        "the cursor advances past the occurrence it just published",
    );

    // Verify stale-both discards a recent occurrence past its own grace.
    assert_eq!(cron_jobs_published(&pool, db.queue.name(), "stale-both").await, 0);

    // Verify fire-once publishes only the latest missed occurrence.
    let rows =
        db.queue.jobs_page(JobFilter { name: Some("dynamic_tick".into()), ..JobFilter::default() }).await.unwrap();
    let occurrences = rows.iter().filter(|row| row.dedupe_key.as_deref() == Some("fire-once")).collect::<Vec<_>>();
    assert_eq!(occurrences.len(), 1);
    assert_eq!(occurrences[0].scheduled_at, daily_occ);

    // Verify foreign-holder claims and skips without touching the live holder.
    assert_eq!(owner.fetch_job().await.unwrap().status, JobStatus::Queued);
    assert_eq!(cron_occurrence_claims(&pool, db.queue.name(), "foreign-holder", daily_occ).await, 1);
    assert_eq!(cron_jobs_published(&pool, db.queue.name(), "foreign-holder").await, 0);
    assert_eq!(counter.load(Ordering::SeqCst), 3);
}

/// Releases before 0.5 skipped December for a schedule on the month's last day or weekday, and stored the January run.
/// Nothing recomputed it, so the upgrade that fixed the calculation still missed that December.
#[sqlx::test(migrations = "./migrations")]
async fn test_cron_startup_brings_a_late_cursor_back_to_the_next_occurrence(pool: PgPool) {
    let db = TestDb::new(pool.clone()).await;
    let expression = "0 0 L 12 *";
    let options = |revision| skip_options(revision, Duration::from_secs(60));
    let counter = Arc::new(AtomicU32::new(0));

    let setup = Worker::builder(db.queue.clone())
        .schedule_cron_with_options(expression, dynamic_tick::job(()).dedupe_key("conflicting"), options(1))
        .schedule_cron_with_options(expression, dynamic_tick::job(()).dedupe_key("unchanged"), options(1))
        .schedule_cron_with_options(expression, dynamic_tick::job(()).dedupe_key("revised"), options(1))
        .state(counter.clone())
        .timers(timers())
        .build()
        .unwrap();
    let shutdown = CancellationToken::new();
    let run = tokio::spawn(setup.run_until(shutdown.clone()));
    for key in ["conflicting", "unchanged", "revised"] {
        wait_for_schedule(&pool, db.queue.name(), key).await;
    }
    stop_run(&shutdown, run).await;

    let next = schedule_cursor(&pool, db.queue.name(), "unchanged").await.unwrap();
    let late = next + SignedDuration::from_hours(31 * 24);
    sqlx::query("UPDATE pgqueue.cron_schedules SET next_run_at = $2 WHERE queue = $1")
        .bind(db.queue.name())
        .bind(late.to_sqlx())
        .execute(&pool)
        .await
        .unwrap();

    let worker = Worker::builder(db.queue.clone())
        .schedule_cron_with_options(
            expression,
            dynamic_tick::job(()).dedupe_key("conflicting"),
            skip_options(1, Duration::from_secs(61)),
        )
        .schedule_cron_with_options(expression, dynamic_tick::job(()).dedupe_key("unchanged"), options(1))
        .schedule_cron_with_options(expression, dynamic_tick::job(()).dedupe_key("revised"), options(2))
        .state(counter)
        .timers(timers())
        .build()
        .unwrap();
    let shutdown = CancellationToken::new();
    let run = tokio::spawn(worker.run_until(shutdown.clone()));
    // A scheduling pass follows the startup reconciliation of the whole registry.
    wait_for_scheduling_passes(&db.database, 1).await;
    stop_run(&shutdown, run).await;

    for (key, expected) in [
        ("unchanged", next),
        ("revised", next),
        ("conflicting", late),
    ] {
        assert_eq!(schedule_cursor(&pool, db.queue.name(), key).await, Some(expected), "{key}");
    }
}

/// Covers jsonb float round-trip reconciliation, equal-revision definition conflicts,
/// restored older-revision upgrades, and out-of-band definition edits.
#[sqlx::test(migrations = "./migrations")]
async fn test_cron_reconciliation_handles_float_definitions_conflicts_and_restored_revisions(pool: PgPool) {
    let db = TestDb::new(pool.clone()).await;
    let counter = Arc::new(AtomicU32::new(0));
    let (daily_expr, daily_occ) = daily_schedule(&pool).await;
    let (hourly_expr, hourly_occ) = hourly_schedule_half_an_hour_ago(&pool).await;

    let worker = Worker::builder(db.queue.clone())
        .schedule_cron_with_options(
            &daily_expr,
            dynamic_tick::job(())
                .dedupe_key("float-definition")
                // `1e16` round-trips through jsonb as `10000000000000000`, which jsonb equality accepts.
                .meta(serde_json::json!({ "big": 1e16, "small": 1e15 })),
            skip_options(0, Duration::from_secs(600)),
        )
        .schedule_cron_with_options(
            "0 * * * *",
            dynamic_tick::job(()).dedupe_key("revision-conflict"),
            skip_options(4, Duration::from_secs(1)),
        )
        .schedule_cron_with_options(
            "0 * * * *",
            dynamic_tick::job(()).dedupe_key("restored-revision"),
            CronOptions { revision: 2, misfire: CronMisfirePolicy::FireOnce },
        )
        .schedule_cron_with_options(
            &hourly_expr,
            dynamic_tick::job(()).dedupe_key("out-of-band-edit"),
            CronOptions { revision: 1, misfire: CronMisfirePolicy::FireOnce },
        )
        .state(counter.clone())
        .timers(timers())
        .poll_interval(Duration::from_millis(20))
        .concurrency(2)
        .build()
        .unwrap();
    let health = worker.health();
    let shutdown = CancellationToken::new();
    let run = tokio::spawn(worker.run_until(shutdown.clone()));
    for key in [
        "float-definition",
        "revision-conflict",
        "restored-revision",
        "out-of-band-edit",
    ] {
        wait_for_schedule(&pool, db.queue.name(), key).await;
    }

    // 1. Float definition reconciles cleanly and runs without reporting a conflict.
    set_cron_due(&pool, db.queue.name(), "float-definition", Some(daily_occ)).await;
    wait_until(Duration::from_secs(5), Duration::from_millis(10), "the cron never published an occurrence", || async {
        cron_jobs_published(&pool, db.queue.name(), "float-definition").await >= 1
    })
    .await;
    wait_until(Duration::from_secs(5), Duration::from_millis(10), "the cron occurrence never ran", || async {
        counter.load(Ordering::SeqCst) >= 1
    })
    .await;
    let snapshot = health.snapshot();
    assert!(
        !snapshot.failures.iter().any(|failure| failure.component == WorkerComponent::Scheduler),
        "reconciliation reported a conflict against its own definition: {:?}",
        snapshot.failures
    );
    let stored = sqlx::query_scalar::<_, String>(
        "SELECT definition -> 'meta' ->> 'big' FROM pgqueue.cron_schedules
         WHERE queue = $1 AND dedupe_key = $2",
    )
    .bind(db.queue.name())
    .bind("float-definition")
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(stored, "10000000000000000");

    // 2. A peer reusing revision 4 with a different expression is rejected and degrades scheduler health.
    let conflicting = dynamic_worker(
        db.another_queue(|builder| builder).await,
        "30 * * * *",
        "revision-conflict",
        skip_options(4, Duration::from_secs(1)),
        Arc::new(AtomicU32::new(0)),
    );
    let conflicting_health = conflicting.health();
    let conflicting_shutdown = CancellationToken::new();
    let conflicting_run = tokio::spawn(conflicting.run_until(conflicting_shutdown.clone()));
    wait_until(
        Duration::from_secs(3),
        Duration::from_millis(10),
        "conflicting worker did not report degraded scheduler health",
        || async {
            let snapshot = conflicting_health.snapshot();
            snapshot.status == WorkerHealthStatus::Degraded
                && snapshot.failures.iter().any(|failure| failure.component == WorkerComponent::Scheduler)
        },
    )
    .await;
    assert_eq!(
        schedule_cursor(&pool, db.queue.name(), "revision-conflict")
            .await
            .unwrap()
            .to_zoned_datetime(TimeZone::UTC)
            .minute(),
        0,
    );
    stop_run(&conflicting_shutdown, conflicting_run).await;

    // 3. A restored older revision row is automatically upgraded by the running worker.
    sqlx::query("UPDATE pgqueue.cron_schedules SET revision = 1 WHERE queue = $1 AND dedupe_key = $2")
        .bind(db.queue.name())
        .bind("restored-revision")
        .execute(&pool)
        .await
        .unwrap();
    wait_until(Duration::from_secs(10), Duration::from_millis(20), "the older revision was never upgraded", || async {
        sqlx::query_scalar::<_, i64>("SELECT revision FROM pgqueue.cron_schedules WHERE queue = $1 AND dedupe_key = $2")
            .bind(db.queue.name())
            .bind("restored-revision")
            .fetch_one(&pool)
            .await
            .unwrap()
            == 2
    })
    .await;
    wait_until(Duration::from_secs(10), Duration::from_millis(20), "the scheduler never recovered", || {
        let health = health.clone();
        async move { !health.snapshot().failures.iter().any(|failure| failure.component == WorkerComponent::Scheduler) }
    })
    .await;

    // 4. An out-of-band definition edit at the same revision degrades scheduler health without publishing.
    sqlx::query(
        "UPDATE pgqueue.cron_schedules
         SET definition = definition || '{\"conflict\":true}'::jsonb, next_run_at = $3
         WHERE queue = $1 AND dedupe_key = $2",
    )
    .bind(db.queue.name())
    .bind("out-of-band-edit")
    .bind(hourly_occ.to_sqlx())
    .execute(&pool)
    .await
    .unwrap();
    wait_until(Duration::from_secs(10), Duration::from_millis(20), "the conflict never reached health", || {
        let health = health.clone();
        async move { health.snapshot().failures.iter().any(|failure| failure.component == WorkerComponent::Scheduler) }
    })
    .await;
    stop_run(&shutdown, run).await;

    assert_eq!(
        cron_jobs_published(&pool, db.queue.name(), "out-of-band-edit").await,
        0,
        "a conflicting definition must not publish"
    );
    let failure = health
        .snapshot()
        .failures
        .into_iter()
        .find(|failure| failure.component == WorkerComponent::Scheduler)
        .expect("scheduler failure");
    assert!(failure.message.contains("conflicts with revision"), "{}", failure.message);
}

/// Covers higher-revision takeover degrading running lower workers, reconcile refusing already-superseded
/// workers, and template-only revisions preserving a due `FireOnce` cursor.
#[sqlx::test(migrations = "./migrations")]
async fn test_cron_supersession_and_template_revision_preserve_authority(pool: PgPool) {
    let db = TestDb::new(pool.clone()).await;
    let (hourly_expr, latest) = hourly_schedule_half_an_hour_ago(&pool).await;

    // Worker 1 establishes rev 1 for takeover and template-revision, plus the scheduling heartbeat.
    let lower = Worker::builder(db.queue.clone())
        .schedule_cron_with_options(
            "0 * * * *",
            dynamic_tick::job(()).dedupe_key("revision-takeover"),
            skip_options(1, Duration::from_secs(1)),
        )
        .schedule_cron_with_options(
            &hourly_expr,
            dynamic_tick::job(()).dedupe_key("template-revision-fire-once").meta(serde_json::json!({ "template": 1 })),
            CronOptions { revision: 1, misfire: CronMisfirePolicy::FireOnce },
        )
        .schedule_cron_with_options(
            "0 0 1 1 *",
            dynamic_tick::job(()).dedupe_key(HEARTBEAT_CRON),
            skip_options(1, Duration::from_secs(1)),
        )
        .state(Arc::new(AtomicU32::new(0)))
        .timers(timers())
        .poll_interval(Duration::from_millis(20))
        .build()
        .unwrap();
    let lower_health = lower.health();
    let lower_shutdown = CancellationToken::new();
    let lower_run = tokio::spawn(lower.run_until(lower_shutdown.clone()));
    wait_for_schedule(&pool, db.queue.name(), "revision-takeover").await;
    wait_for_schedule(&pool, db.queue.name(), "template-revision-fire-once").await;

    // Worker 2 takes authority for revision-takeover (rev 2) and establishes revision-superseded (rev 9).
    let higher = Worker::builder(db.another_queue(|builder| builder).await)
        .schedule_cron_with_options(
            "30 * * * *",
            dynamic_tick::job(()).dedupe_key("revision-takeover"),
            skip_options(2, Duration::from_secs(1)),
        )
        .schedule_cron_with_options(
            "30 * * * *",
            dynamic_tick::job(()).dedupe_key("revision-superseded"),
            skip_options(9, Duration::from_secs(1)),
        )
        .state(Arc::new(AtomicU32::new(0)))
        .timers(timers())
        .poll_interval(Duration::from_millis(20))
        .build()
        .unwrap();
    let higher_shutdown = CancellationToken::new();
    let higher_run = tokio::spawn(higher.run_until(higher_shutdown.clone()));
    wait_until(
        Duration::from_secs(3),
        Duration::from_millis(10),
        "higher cron revision did not take authority",
        || async {
            sqlx::query_scalar::<_, i64>(
                "SELECT revision FROM pgqueue.cron_schedules WHERE queue = $1 AND dedupe_key = $2",
            )
            .bind(db.queue.name())
            .bind("revision-takeover")
            .fetch_optional(&pool)
            .await
            .unwrap()
                == Some(2)
        },
    )
    .await;
    wait_for_schedule(&pool, db.queue.name(), "revision-superseded").await;
    let revised_cursor = schedule_cursor(&pool, db.queue.name(), "revision-takeover").await.unwrap();
    assert_eq!(
        revised_cursor.to_zoned_datetime(TimeZone::UTC).minute(),
        30,
        "changing the expression did not reset the durable cursor"
    );
    stop_run(&higher_shutdown, higher_run).await;

    // Lower worker detects takeover even while idle and refuses to touch an overdue cursor.
    wait_until(Duration::from_secs(5), Duration::from_millis(20), "old worker still healthy", || async {
        lower_health.snapshot().status == WorkerHealthStatus::Degraded
    })
    .await;
    let snapshot = lower_health.snapshot();
    assert!(
        snapshot.failures.iter().any(|failure| {
            failure.component == WorkerComponent::Scheduler
                && failure.message.contains("superseded by durable revision 2")
        }),
        "{snapshot:?}"
    );
    let due_takeover = backdate_schedule(&pool, db.queue.name(), "revision-takeover").await;
    wait_for_scheduling_passes(&db.database, 2).await;
    assert_eq!(
        schedule_cursor(&pool, db.queue.name(), "revision-takeover").await,
        Some(due_takeover),
        "a superseded worker advanced a cursor it no longer owns"
    );
    assert_eq!(
        cron_jobs_published(&pool, db.queue.name(), "revision-takeover").await,
        0,
        "a superseded worker published an occurrence"
    );
    stop_run(&lower_shutdown, lower_run).await;

    // A worker starting after a higher revision already exists is refused at reconciliation.
    let due_superseded = backdate_schedule(&pool, db.queue.name(), "revision-superseded").await;
    let superseded = dynamic_worker_with_heartbeat(
        db.queue.clone(),
        "30 * * * *",
        "revision-superseded",
        skip_options(8, Duration::from_secs(1)),
        Arc::new(AtomicU32::new(0)),
    );
    let health = superseded.health();
    let shutdown = CancellationToken::new();
    let run = tokio::spawn(superseded.run_until(shutdown.clone()));
    wait_for_scheduling_passes(&db.database, 2).await;

    let snapshot = health.snapshot();
    assert_eq!(snapshot.status, WorkerHealthStatus::Degraded, "{snapshot:?}");
    assert!(
        snapshot.failures.iter().any(|failure| {
            failure.component == WorkerComponent::Scheduler
                && failure.message.contains("superseded by durable revision 9")
        }),
        "{snapshot:?}"
    );
    assert_eq!(
        sqlx::query_scalar::<_, i64>(
            "SELECT revision FROM pgqueue.cron_schedules WHERE queue = $1 AND dedupe_key = $2",
        )
        .bind(db.queue.name())
        .bind("revision-superseded")
        .fetch_one(&pool)
        .await
        .unwrap(),
        9,
        "an older revision overwrote the authority's definition"
    );
    assert_eq!(
        schedule_cursor(&pool, db.queue.name(), "revision-superseded").await,
        Some(due_superseded),
        "a superseded worker advanced a cursor it never owned"
    );
    assert_eq!(
        cron_jobs_published(&pool, db.queue.name(), "revision-superseded").await,
        0,
        "a superseded worker published an occurrence"
    );
    stop_run(&shutdown, run).await;

    // One authoritative worker verifies both superseded occurrences advance AND template-only rev 2
    // preserves the due FireOnce cursor while applying the updated metadata.
    set_cron_due(&pool, db.queue.name(), "template-revision-fire-once", Some(latest)).await;
    let authority = Worker::builder(db.another_queue(|builder| builder).await)
        .schedule_cron_with_options(
            "30 * * * *",
            dynamic_tick::job(()).dedupe_key("revision-takeover"),
            skip_options(2, Duration::from_secs(1)),
        )
        .schedule_cron_with_options(
            "30 * * * *",
            dynamic_tick::job(()).dedupe_key("revision-superseded"),
            skip_options(9, Duration::from_secs(1)),
        )
        .schedule_cron_with_options(
            &hourly_expr,
            dynamic_tick::job(()).dedupe_key("template-revision-fire-once").meta(serde_json::json!({ "template": 2 })),
            CronOptions { revision: 2, misfire: CronMisfirePolicy::FireOnce },
        )
        .state(Arc::new(AtomicU32::new(0)))
        .timers(timers())
        .poll_interval(Duration::from_millis(20))
        .build()
        .unwrap();
    let authority_shutdown = CancellationToken::new();
    let authority_run = tokio::spawn(authority.run_until(authority_shutdown.clone()));
    wait_until(
        Duration::from_secs(5),
        Duration::from_millis(10),
        "the authoritative worker did not advance due occurrences or run template revision",
        || async {
            let takeover_done = schedule_cursor(&pool, db.queue.name(), "revision-takeover")
                .await
                .is_some_and(|cursor| cursor > due_takeover);
            let superseded_done = schedule_cursor(&pool, db.queue.name(), "revision-superseded")
                .await
                .is_some_and(|cursor| cursor > due_superseded);
            let template_done = sqlx::query_scalar::<_, i64>(
                "SELECT count(*) FROM pgqueue.jobs
                 WHERE queue = $1 AND dedupe_key = 'template-revision-fire-once'
                   AND kind = 'cron' AND status = 'complete'",
            )
            .bind(db.queue.name())
            .fetch_one(&pool)
            .await
            .unwrap()
                == 1;
            takeover_done && superseded_done && template_done
        },
    )
    .await;
    stop_run(&authority_shutdown, authority_run).await;

    let (scheduled_at, meta) = sqlx::query_as::<_, (jiff_sqlx::Timestamp, serde_json::Value)>(
        "SELECT scheduled_at, meta FROM pgqueue.jobs
         WHERE queue = $1 AND dedupe_key = $2 AND kind = 'cron'",
    )
    .bind(db.queue.name())
    .bind("template-revision-fire-once")
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(scheduled_at.to_jiff(), latest);
    assert_eq!(meta, serde_json::json!({ "template": 2 }));
}

//noinspection SqlNoDataSourceInspection
#[sqlx::test(migrations = "./migrations")]
async fn test_cron_cursor_claim_and_job_insert_roll_back_together(pool: PgPool) {
    let db = TestDb::new(pool.clone()).await;
    let counter = Arc::new(AtomicU32::new(0));
    let (expression, missed) = daily_schedule(&pool).await;
    let options = skip_options(1, Duration::from_secs(600));
    sqlx::query(
        "ALTER TABLE pgqueue.jobs
         ADD CONSTRAINT reject_cron_insert_for_test CHECK (kind <> 'cron') NOT VALID",
    )
    .execute(&pool)
    .await
    .unwrap();

    let worker = dynamic_worker(db.queue.clone(), &expression, "atomic-publication", options, counter.clone());
    let health = worker.health();
    let shutdown = CancellationToken::new();
    let run = tokio::spawn(worker.run_until(shutdown.clone()));
    wait_for_schedule(&pool, db.queue.name(), "atomic-publication").await;
    set_cron_due(&pool, db.queue.name(), "atomic-publication", Some(missed)).await;

    wait_until(
        Duration::from_secs(3),
        Duration::from_millis(10),
        "scheduler insert failure was not reported",
        || async { health.snapshot().failures.iter().any(|failure| failure.component == WorkerComponent::Scheduler) },
    )
    .await;
    assert_eq!(schedule_cursor(&pool, db.queue.name(), "atomic-publication").await, Some(missed));
    assert_eq!(
        sqlx::query_scalar::<_, i64>(
            r#"SELECT count(*) FROM pgqueue.cron_occurrences WHERE queue = $1 AND dedupe_key = $2"#
        )
        .bind(db.queue.name())
        .bind("atomic-publication")
        .fetch_one(&pool)
        .await
        .unwrap(),
        0
    );

    let drop_insert_constraint = "ALTER TABLE pgqueue.jobs DROP CONSTRAINT reject_cron_insert_for_test".to_string();
    sqlx::query(sqlx::AssertSqlSafe(drop_insert_constraint)).execute(&pool).await.unwrap();
    wait_until(Duration::from_secs(3), Duration::from_millis(10), "rolled-back occurrence was not retried", || async {
        counter.load(Ordering::SeqCst) == 1
    })
    .await;
    wait_until(
        Duration::from_secs(3),
        Duration::from_millis(10),
        "scheduler health did not recover after publication succeeded",
        || async { !health.snapshot().failures.iter().any(|failure| failure.component == WorkerComponent::Scheduler) },
    )
    .await;
    stop_run(&shutdown, run).await;
    assert_eq!(cron_occurrence_claims(&pool, db.queue.name(), "atomic-publication", missed).await, 1);
}

/// The cron twin of the vanished out-of-band dedupe owner: a foreign writer
/// takes the cron's dedupe key between `schedule_cron`'s holder pre-check and
/// its insert, then releases it again before the holder can be re-read. The
/// occurrence claim rolls back with the error, so a later pass republishes it:
/// the failure is transient, and health must degrade and recover around it.
#[sqlx::test(migrations = "./migrations")]
async fn test_cron_retries_an_occurrence_lost_to_a_vanished_foreign_holder(pool: PgPool) {
    const INSERT_GATE: i32 = 20_574;
    const CONFLICT_GATE: i32 = 20_575;

    let db = TestDb::new(pool.clone()).await;
    let counter = Arc::new(AtomicU32::new(0));
    let (expression, missed) = daily_schedule(&pool).await;
    let options = skip_options(1, Duration::from_secs(600));

    // Start the single worker first (daily cursor starts in the future), then install gates and arm.
    let worker = dynamic_worker(db.queue.clone(), &expression, "vanishing-holder", options, counter.clone());
    let health = worker.health();
    let shutdown = CancellationToken::new();
    let run = tokio::spawn(worker.run_until(shutdown.clone()));
    wait_for_schedule(&pool, db.queue.name(), "vanishing-holder").await;

    crate::install_statement_gate(&pool, "wait_at_cron_insert", INSERT_GATE, "INSERT", "NEW.kind = 'cron'").await;
    crate::install_conflicted_insert_gate(&pool, "wait_at_cron_conflict", CONFLICT_GATE).await;
    let insert_gate = crate::hold_gate(&pool, INSERT_GATE, &db.database).await;
    let conflict_gate = crate::hold_gate(&pool, CONFLICT_GATE, &db.database).await;
    set_cron_due(&pool, db.queue.name(), "vanishing-holder", Some(missed)).await;

    crate::wait_for_lock_waiter(&db, "%WITH inserted AS (%", "cron publication did not reach its insert").await;

    // A row that takes the cron's dedupe key without the enqueue advisory lock...
    let holder = sqlx::query_scalar::<_, uuid::Uuid>(
        r#"INSERT INTO pgqueue.jobs (queue, name, payload, dedupe_key, status, max_attempts)
           VALUES ($1, 'out-of-band', 'null'::jsonb, 'vanishing-holder', 'queued', 1)
           RETURNING id"#,
    )
    .bind(db.queue.name())
    .fetch_one(&pool)
    .await
    .unwrap();
    insert_gate.rollback().await.unwrap();
    crate::wait_for_advisory_waiter(&pool, CONFLICT_GATE, "conflicted cron insert did not reach its holder re-read")
        .await;
    // ...and releases it again before the holder can be named.
    sqlx::query("DELETE FROM pgqueue.jobs WHERE id = $1").bind(holder).execute(&pool).await.unwrap();

    // Park the retry at the insert gate before releasing the conflicted publication so the degraded edge holds.
    let retry_gate = tokio::spawn({
        let pool = pool.clone();
        let database = db.database.clone();
        async move { crate::hold_gate(&pool, INSERT_GATE, &database).await }
    });
    crate::wait_for_advisory_waiter(&pool, INSERT_GATE, "the retry gate never queued behind the failing publication")
        .await;
    conflict_gate.rollback().await.unwrap();

    let failure = wait_for_some(
        Duration::from_secs(3),
        Duration::from_millis(10),
        "the lost occurrence did not degrade scheduler health",
        || async {
            health.snapshot().failures.into_iter().find(|failure| {
                failure.component == WorkerComponent::Scheduler && failure.message.contains("lost its dedupe key")
            })
        },
    )
    .await;
    assert!(
        failure.message.contains("dedupe race") && !failure.message.contains("configuration"),
        "a transient dedupe race must not look like a permanent misconfiguration: {}",
        failure.message
    );
    retry_gate.await.unwrap().rollback().await.unwrap();
    wait_until(Duration::from_secs(5), Duration::from_millis(10), "the lost occurrence was not retried", || async {
        counter.load(Ordering::SeqCst) == 1
    })
    .await;
    wait_until(
        Duration::from_secs(5),
        Duration::from_millis(10),
        "scheduler health did not recover after the retry published",
        || async { !health.snapshot().failures.iter().any(|failure| failure.component == WorkerComponent::Scheduler) },
    )
    .await;
    stop_run(&shutdown, run).await;
    assert_eq!(
        cron_jobs_published(&pool, db.queue.name(), "vanishing-holder").await,
        1,
        "the retried occurrence must be published exactly once"
    );
}

//noinspection SqlNoDataSourceInspection
#[sqlx::test(migrations = "./migrations")]
async fn test_burst_cron_rechecks_skip_grace_after_lock_waits(pool: PgPool) {
    let pool = pool_with_max(&pool, 12).await;
    let db = TestDb::new(pool.clone()).await;
    let advisory_queue = db.another_queue(|builder| builder.name("advisory")).await;
    let index_queue = db.another_queue(|builder| builder.name("index")).await;
    let (expression, _) = daily_schedule(&pool).await;
    let grace = Duration::from_secs(2);
    let options = skip_options(1, grace);

    let register = |queue: Queue, key: &'static str| {
        let pool = pool.clone();
        let expression = expression.clone();
        async move {
            let worker = dynamic_worker(queue.clone(), &expression, key, options, Arc::new(AtomicU32::new(0)));
            let shutdown = CancellationToken::new();
            let run = tokio::spawn(worker.run_until(shutdown.clone()));
            wait_for_schedule(&pool, queue.name(), key).await;
            stop_run(&shutdown, run).await;
        }
    };
    tokio::join!(
        register(advisory_queue.clone(), "lock-wait-advisory"),
        register(index_queue.clone(), "lock-wait-index"),
    );

    tokio::join!(
        check_burst_grace_after_lock(&pool, &db, &advisory_queue, &expression, "lock-wait-advisory", grace, false),
        check_burst_grace_after_lock(&pool, &db, &index_queue, &expression, "lock-wait-index", grace, true),
    );
}

async fn check_burst_grace_after_lock(
    pool: &PgPool,
    db: &TestDb,
    queue: &Queue,
    expression: &str,
    dedupe_key: &str,
    grace: Duration,
    direct: bool,
) {
    let counter = Arc::new(AtomicU32::new(0));
    let options = skip_options(1, grace);

    let mut transaction = queue.pool().begin().await.unwrap();
    if direct {
        sqlx::query("INSERT INTO pgqueue.jobs (queue, name, dedupe_key) VALUES ($1, 'foreign', $2)")
            .bind(queue.name())
            .bind(dedupe_key)
            .execute(&mut *transaction)
            .await
            .unwrap();
    } else {
        queue
            .enqueue_in(&mut transaction, dynamic_tick::job(()).dedupe_key(dedupe_key).delay(Duration::from_secs(60)))
            .await
            .unwrap();
    }
    let occurrence = set_cron_due(pool, queue.name(), dedupe_key, None).await;
    let worker = dynamic_worker_builder(queue.clone(), expression, dedupe_key, options, counter.clone())
        .burst(true)
        .dequeue_timeout(Duration::from_millis(100))
        .build()
        .unwrap();
    let shutdown = CancellationToken::new();
    let run = tokio::spawn(worker.run_until(shutdown.clone()));

    if direct {
        crate::wait_for_lock_waiter(db, "%WITH inserted AS (%", "cron did not block on the unique index").await;
    } else {
        crate::wait_for_dedupe_lock_waiter(pool).await;
    }
    let now = sqlx::query_scalar::<_, jiff_sqlx::Timestamp>("SELECT clock_timestamp()")
        .fetch_one(pool)
        .await
        .unwrap()
        .to_jiff();
    let deadline = occurrence + SignedDuration::try_from(grace).unwrap();
    assert!(now < deadline, "scheduler reached the lock after grace had already closed");
    let remaining = Duration::try_from(deadline.duration_since(now)).unwrap();
    tokio::time::sleep(remaining + Duration::from_millis(100)).await;
    transaction.rollback().await.unwrap();
    wait_until(
        Duration::from_secs(3),
        Duration::from_millis(10),
        "scheduler did not advance after the dedupe lock was released",
        || async { schedule_cursor(pool, queue.name(), dedupe_key).await.is_some_and(|cursor| cursor > occurrence) },
    )
    .await;
    stop_run(&shutdown, run).await;

    assert_eq!(counter.load(Ordering::SeqCst), 0);
    assert_eq!(
        sqlx::query_scalar::<_, i64>(r#"SELECT count(*) FROM pgqueue.jobs WHERE queue = $1 AND dedupe_key = $2"#)
            .bind(queue.name())
            .bind(dedupe_key)
            .fetch_one(pool)
            .await
            .unwrap(),
        0
    );
}

/// Both burst dedupe lock waits and startup reconciliation row lock waits stop promptly on worker shutdown.
#[sqlx::test(migrations = "./migrations")]
async fn test_cron_lock_waits_observe_worker_shutdown(pool: PgPool) {
    let pool = pool_with_max(&pool, 12).await;
    let db = TestDb::new(pool.clone()).await;
    let expression = "0 0 1 1 *";
    let options = skip_options(1, Duration::from_secs(60));

    let setup = Worker::builder(db.queue.clone())
        .schedule_cron_with_options(expression, dynamic_tick::job(()).dedupe_key("shutdown-lock-wait"), options)
        .schedule_cron_with_options(
            expression,
            dynamic_tick::job(()).dedupe_key("reconcile-shutdown-lock-wait"),
            options,
        )
        .state(Arc::new(AtomicU32::new(0)))
        .timers(timers())
        .build()
        .unwrap();
    let shutdown = CancellationToken::new();
    let run = tokio::spawn(setup.run_until(shutdown.clone()));
    wait_for_schedule(&pool, db.queue.name(), "shutdown-lock-wait").await;
    wait_for_schedule(&pool, db.queue.name(), "reconcile-shutdown-lock-wait").await;
    stop_run(&shutdown, run).await;

    let burst_case = async {
        let mut transaction = db.queue.pool().begin().await.unwrap();
        db.queue
            .enqueue_in(
                &mut transaction,
                dynamic_tick::job(()).dedupe_key("shutdown-lock-wait").delay(Duration::from_secs(60)),
            )
            .await
            .unwrap();
        sqlx::query(
            "UPDATE pgqueue.cron_schedules SET next_run_at = now()
             WHERE queue = $1 AND dedupe_key = $2",
        )
        .bind(db.queue.name())
        .bind("shutdown-lock-wait")
        .execute(&pool)
        .await
        .unwrap();
        let worker = dynamic_worker_builder(
            db.queue.clone(),
            expression,
            "shutdown-lock-wait",
            options,
            Arc::new(AtomicU32::new(0)),
        )
        .burst(true)
        .dequeue_timeout(Duration::from_millis(100))
        .build()
        .unwrap();
        let shutdown = CancellationToken::new();
        let run = tokio::spawn(worker.run_until(shutdown.clone()));
        crate::wait_for_dedupe_lock_waiter(&pool).await;

        shutdown.cancel();
        tokio::time::timeout(Duration::from_secs(3), run)
            .await
            .expect("worker did not stop while the cron lock remained held")
            .unwrap()
            .unwrap();
        transaction.rollback().await.unwrap();
    };

    let reconcile_case = async {
        let mut transaction = db.queue.pool().begin().await.unwrap();
        sqlx::query("SELECT 1 FROM pgqueue.cron_schedules WHERE queue = $1 AND dedupe_key = $2 FOR UPDATE")
            .bind(db.queue.name())
            .bind("reconcile-shutdown-lock-wait")
            .execute(&mut *transaction)
            .await
            .unwrap();
        let starting = dynamic_worker(
            db.queue.clone(),
            expression,
            "reconcile-shutdown-lock-wait",
            options,
            Arc::new(AtomicU32::new(0)),
        );
        let starting_shutdown = CancellationToken::new();
        let starting_run = tokio::spawn(starting.run_until(starting_shutdown.clone()));
        crate::wait_for_lock_waiter(
            &db,
            "%INSERT INTO pgqueue.cron_schedules%",
            "starting worker did not wait on cron reconciliation",
        )
        .await;

        starting_shutdown.cancel();
        tokio::time::timeout(Duration::from_secs(3), starting_run)
            .await
            .expect("starting worker did not stop while cron reconciliation was locked")
            .unwrap()
            .unwrap();
        transaction.rollback().await.unwrap();
    };

    tokio::join!(burst_case, reconcile_case);
}

/// A stopping worker gives a cron that it is publishing a moment to finish, and no more. A commit that takes longer
/// would otherwise fail the shutdown, or hold up that of a burst.
#[sqlx::test(migrations = "./migrations")]
async fn test_a_stopping_worker_does_not_wait_out_a_slow_publication(pool: PgPool) {
    hold_commits(&pool, "TG_OP = 'INSERT'").await;
    let db = TestDb::new(pool.clone()).await;
    // A pass of the schedule loop gets three quarters of the step, and a busy machine the rest to end the loop.
    for (name, burst, shutdown_step) in [("continuous", false, 8), ("burst", true, 1)] {
        let queue = db.another_queue(|builder| builder.name(name)).await;
        let build = |burst: bool| {
            let options = CronOptions { revision: 1, misfire: CronMisfirePolicy::FireOnce };
            let worker = Worker::builder(queue.clone())
                .schedule_cron_with_options("0 0 1 1 *", dynamic_tick::job(()).dedupe_key("slow"), options)
                .state(Arc::new(AtomicU32::new(0)))
                .timers(timers());
            let worker = if burst { worker.burst(true).dequeue_timeout(Duration::from_millis(50)) } else { worker };
            let shutdown_step = Duration::from_secs(shutdown_step);
            let timeouts = WorkerShutdownTimeouts { shutdown_step, ..WorkerShutdownTimeouts::default() };
            pgqueue::__test_support::worker_shutdown_timeouts(worker, timeouts).build().unwrap()
        };
        // Stores the schedule, of which nothing is due yet.
        build(true).run_until(CancellationToken::new()).await.unwrap();
        set_cron_due(&pool, name, "slow", None).await;
        let shutdown = CancellationToken::new();
        let run = tokio::spawn(build(burst).run_until(shutdown.clone()));
        wait_for_held_commits(&pool, 1).await;

        shutdown.cancel();
        let stopped = tokio::time::timeout(Duration::from_secs(20), run).await;
        release_commits(&pool).await;
        stopped.unwrap_or_else(|_| panic!("{name}: the worker waited for the commit")).unwrap().unwrap();
    }
}

#[pgqueue::cron("0 * * * *")]
async fn repro_ticker() -> anyhow::Result<()> {
    Ok(())
}

/// Covers transient startup-reconcile outage recovery and ensures recovering a transient failure
/// does not clear an unrelated permanent definition rejection from scheduler health.
#[sqlx::test(migrations = "./migrations")]
async fn test_cron_recovers_from_transient_reconcile_failures_while_keeping_permanent_ones(pool: PgPool) {
    let db = TestDb::new(pool_with_max(&pool, 10).await).await;

    // 1. A transient reconciliation failure recovers once the database heals.
    sqlx::raw_sql(
        "CREATE FUNCTION pgqueue.repro_cron_outage() RETURNS trigger
         LANGUAGE plpgsql AS $$
         BEGIN RAISE EXCEPTION 'transient: terminating connection due to failover'; END $$;
         CREATE TRIGGER repro_cron_outage
         BEFORE INSERT OR UPDATE ON pgqueue.cron_schedules
         FOR EACH ROW EXECUTE FUNCTION pgqueue.repro_cron_outage();",
    )
    .execute(&pool)
    .await
    .unwrap();

    let shutdown = CancellationToken::new();
    let worker = Worker::builder(db.queue.clone())
        .register_cron(repro_ticker)
        .timers(WorkerTimers { schedule: Duration::from_millis(50), ..test_timers() })
        .build()
        .unwrap();
    let health = worker.health();
    let run = tokio::spawn(worker.run_until(shutdown.clone()));

    wait_until(Duration::from_secs(10), Duration::from_millis(20), "scheduler never degraded", || async {
        health.snapshot().failures.iter().any(|failure| failure.component == WorkerComponent::Scheduler)
    })
    .await;

    let drop_outage_trigger = "DROP TRIGGER repro_cron_outage ON pgqueue.cron_schedules".to_string();
    sqlx::raw_sql(sqlx::AssertSqlSafe(drop_outage_trigger)).execute(&pool).await.unwrap();

    wait_for_schedule(&pool, db.queue.name(), "cron:repro_ticker").await;
    set_cron_due(&pool, db.queue.name(), "cron:repro_ticker", None).await;
    wait_until(
        Duration::from_secs(10),
        Duration::from_millis(20),
        "the cron never recovered after the database healed",
        || async {
            sqlx::query_scalar::<_, i64>("SELECT count(*) FROM pgqueue.jobs WHERE queue = $1")
                .bind(db.queue.name())
                .fetch_one(&pool)
                .await
                .unwrap()
                > 0
        },
    )
    .await;
    wait_until(Duration::from_secs(10), Duration::from_millis(20), "scheduler health never recovered", || async {
        !health.snapshot().failures.iter().any(|failure| failure.component == WorkerComponent::Scheduler)
    })
    .await;

    shutdown.cancel();
    assert!(
        matches!(crate::join_worker(run, Duration::from_secs(10)).await, Some(Ok(()))),
        "the worker did not shut down cleanly"
    );

    // 2. Recovering a transient failure must keep a permanent rejection on scheduler health.
    let authority = dynamic_worker(
        db.queue.clone(),
        "0 * * * *",
        "mixed-permanent",
        skip_options(4, Duration::from_secs(1)),
        Arc::new(AtomicU32::new(0)),
    );
    let authority_shutdown = CancellationToken::new();
    let authority_run = tokio::spawn(authority.run_until(authority_shutdown.clone()));
    wait_for_schedule(&pool, db.queue.name(), "mixed-permanent").await;
    stop_run(&authority_shutdown, authority_run).await;

    sqlx::raw_sql(
        "CREATE FUNCTION pgqueue.repro_mixed_outage() RETURNS trigger
         LANGUAGE plpgsql AS $$
         BEGIN RAISE EXCEPTION 'transient: terminating connection due to failover'; END $$;
         CREATE TRIGGER repro_mixed_outage
         BEFORE INSERT OR UPDATE ON pgqueue.cron_schedules
         FOR EACH ROW WHEN (NEW.dedupe_key = 'mixed-transient')
         EXECUTE FUNCTION pgqueue.repro_mixed_outage();",
    )
    .execute(&pool)
    .await
    .unwrap();

    let subject = Worker::builder(db.another_queue(|builder| builder).await)
        .schedule_cron_with_options(
            "30 * * * *",
            dynamic_tick::job(()).dedupe_key("mixed-permanent"),
            skip_options(4, Duration::from_secs(1)),
        )
        .schedule_cron_with_options(
            "0 0 1 1 *",
            dynamic_tick::job(()).dedupe_key("mixed-transient"),
            skip_options(1, Duration::from_secs(1)),
        )
        .state(Arc::new(AtomicU32::new(0)))
        .timers(timers())
        .poll_interval(Duration::from_millis(20))
        .shutdown_grace(Duration::from_secs(10))
        .build()
        .unwrap();
    let health = subject.health();
    let shutdown = CancellationToken::new();
    let run = tokio::spawn(subject.run_until(shutdown.clone()));

    let scheduler_failures = || {
        health
            .snapshot()
            .failures
            .into_iter()
            .filter(|failure| failure.component == WorkerComponent::Scheduler)
            .map(|failure| failure.message)
            .collect::<Vec<_>>()
    };
    wait_until(
        Duration::from_secs(10),
        Duration::from_millis(20),
        "both cron failures were never reported together",
        || async {
            scheduler_failures()
                .iter()
                .any(|message| message.contains("mixed-permanent") && message.contains("mixed-transient"))
        },
    )
    .await;

    let drop_mixed_trigger = "DROP TRIGGER repro_mixed_outage ON pgqueue.cron_schedules".to_string();
    sqlx::raw_sql(sqlx::AssertSqlSafe(drop_mixed_trigger)).execute(&pool).await.unwrap();
    wait_for_schedule(&pool, db.queue.name(), "mixed-transient").await;
    wait_until(
        Duration::from_secs(10),
        Duration::from_millis(20),
        "the transient failure was never dropped from the health report",
        || async { scheduler_failures().iter().all(|message| !message.contains("mixed-transient")) },
    )
    .await;

    let snapshot = health.snapshot();
    assert_eq!(
        snapshot.status,
        WorkerHealthStatus::Degraded,
        "a permanently disabled cron must keep degrading health: {:?}",
        snapshot.failures
    );
    assert!(
        scheduler_failures().iter().any(|message| message.contains("mixed-permanent")),
        "the permanent rejection was erased by an unrelated recovery: {:?}",
        snapshot.failures
    );

    shutdown.cancel();
    tokio::time::timeout(Duration::from_secs(20), run).await.expect("subject worker did not stop").unwrap().unwrap();
}

/// An outage fails every cron on every pass. A worker with many of them used to log a line and open a connection for
/// each, over and over, on a database that was struggling already.
#[sqlx::test(migrations = "./migrations")]
async fn test_an_outage_costs_one_log_line_a_pass_and_not_one_for_each_cron(pool: PgPool) {
    const CRONS: usize = 12;
    const PASSES: usize = 5;
    let (relay, queue) = relayed_queue_named(&pool, 4, "outage").await;
    let quiet = Duration::from_secs(60);
    assert!(pgqueue::__test_support::set_listener_reconnect_delays(&queue, quiet, quiet));
    let refuse = async |table: &str| {
        let refuse = format!(
            "CREATE OR REPLACE FUNCTION refuse() RETURNS trigger LANGUAGE plpgsql AS $$
             BEGIN RAISE EXCEPTION 'out of order'; END $$;
             CREATE TRIGGER refuse BEFORE INSERT ON {table} EXECUTE FUNCTION refuse()"
        );
        sqlx::raw_sql(sqlx::AssertSqlSafe(refuse)).execute(&pool).await.unwrap();
    };
    refuse("pgqueue.cron_schedules").await;

    let mut builder = Worker::builder(queue).state(Arc::new(AtomicU32::new(0)));
    for index in 0..CRONS {
        let job = dynamic_tick::job(()).dedupe_key(format!("outage-{index}"));
        builder = builder.schedule_cron_with_options("0 3 1 1 *", job, skip_options(1, Duration::from_secs(600)));
    }
    let worker = builder
        .timers(WorkerTimers { schedule: Duration::from_millis(40), abort: quiet, sweep: quiet, worker_info: quiet })
        .poll_interval(quiet)
        .build()
        .unwrap();
    let health = worker.health();
    let (lines, _recording) = Lines::start();
    let shutdown = CancellationToken::new();
    let run = tokio::spawn(worker.run_until(shutdown.clone()));
    let each_line_covers_every_cron = async |message: &str| {
        wait_until(Duration::from_secs(20), Duration::from_millis(5), "the outage was not logged", || async {
            lines.saying(message).len() >= PASSES
        })
        .await;
        // The first may be of a pass that had some crons behind it when the outage began.
        for line in &lines.saying(message)[1..] {
            assert_eq!(line.fields["crons"], CRONS, "{message}: {:?}", line.fields);
        }
    };

    // The schedules cannot be stored.
    each_line_covers_every_cron("cron reconciliation failed").await;

    // They can, but their jobs cannot.
    refuse("pgqueue.jobs").await;
    sqlx::raw_sql("DROP TRIGGER refuse ON pgqueue.cron_schedules").execute(&pool).await.unwrap();
    for index in 0..CRONS {
        wait_for_schedule(&pool, "outage", &format!("outage-{index}")).await;
    }
    sqlx::query("UPDATE pgqueue.cron_schedules SET next_run_at = now()").execute(&pool).await.unwrap();
    each_line_covers_every_cron("cron scheduling failed").await;

    // The database cannot be reached at all.
    relay.refuse_new_connections();
    relay.cut_open_connections();
    each_line_covers_every_cron("cron reconciliation could not read the database clock").await;
    let scheduler_failures = || {
        let failures = health.snapshot().failures.into_iter();
        failures.filter(|failure| failure.component == WorkerComponent::Scheduler).map(|failure| failure.message)
    };
    let unreachable = scheduler_failures().collect::<Vec<_>>();
    assert!(unreachable[0].starts_with("could not read the database clock"), "{unreachable:?}");
    let opened = relay.opened_connections();
    let logged = lines.saying("cron reconciliation could not read the database clock").len();
    lines.wait_for("cron reconciliation could not read the database clock", logged + PASSES).await;
    let opened = relay.opened_connections() - opened;
    assert!(opened < PASSES * CRONS / 2, "{PASSES} passes opened {opened} connections for {CRONS} crons");
    assert!(scheduler_failures().eq(unreachable), "the same failure was reported as a change");

    shutdown.cancel();
    // Its lease cannot be written either, which may fail the run.
    let _ = tokio::time::timeout(Duration::from_secs(40), run).await.expect("the worker did not stop").unwrap();
}

/// Startup reconciliation reads the database clock once per new entry (and rewrites nothing on restart),
/// while idle scheduling passes read no schedule row until a cron becomes due.
#[sqlx::test(migrations = "./migrations")]
async fn test_cron_reconciliation_reads_the_clock_once_per_entry_and_idle_scheduling_skips_reads(pool: PgPool) {
    let db = TestDb::new(pool.clone()).await;
    let mut stats = Stats::new(&db.database).await;

    // 1. One clock read and upsert per new entry; zero on unchanged restart.
    let clock_reads = stats.since_now("SELECT now()").await;
    let keys = ["clock-a", "clock-b"];
    for restart in [false, true] {
        let mut builder = Worker::builder(db.queue.clone());
        for key in keys {
            builder = builder.schedule_cron_with_options(
                "* * * * *",
                dynamic_tick::job(()).dedupe_key(key),
                skip_options(1, Duration::from_secs(1)),
            );
        }
        let worker = builder
            .state(Arc::new(AtomicU32::new(0)))
            .timers(timers())
            .poll_interval(Duration::from_millis(20))
            .build()
            .unwrap();
        let shutdown = CancellationToken::new();
        let passes = stats.since_now(CRON_DUE_FILTER).await;
        let writes = stats.since_now("%INSERT INTO pgqueue.cron_schedules%").await;
        let run = tokio::spawn(worker.run_until(shutdown.clone()));
        stats.wait_for_calls(&passes, 1, "startup did not reach scheduling").await;
        stop_run(&shutdown, run).await;
        assert_eq!(stats.delta(&writes).await, if restart { 0 } else { keys.len() as i64 });
        assert_eq!(stats.delta(&clock_reads).await, keys.len() as i64);
    }

    // 2. Idle scheduling ticks run only the pre-filter and read no schedule row until due.
    let key = "repro-idle-cron";
    let worker = cron_worker(&db.queue, "0 3 * * *", key);
    let shutdown = CancellationToken::new();
    let run = tokio::spawn(worker.run_until(shutdown.clone()));
    wait_for_schedule(&pool, db.queue.name(), key).await;

    let reads = stats.since_now(CRON_SCHEDULE_READ).await;
    let filters = stats.since_now(CRON_DUE_FILTER).await;
    stats.wait_for_calls(&filters, 2, "the scheduling loop did not tick").await;
    assert_eq!(stats.delta(&reads).await, 0, "a cron that is not due must cost no transaction of its own");

    set_cron_due(&pool, db.queue.name(), key, None).await;
    wait_until(Duration::from_secs(15), Duration::from_millis(10), "a due cron was never published", || async {
        cron_jobs_published(&pool, db.queue.name(), key).await == 1
    })
    .await;
    assert!(stats.delta(&reads).await > 0, "a due cron must still be scheduled through schedule_cron");

    stop_run(&shutdown, run).await;
}

#[pgqueue::job(name = "repro_cron_tick", max_attempts = 1)]
async fn repro_cron_tick(_: ()) -> anyhow::Result<()> {
    Ok(())
}

/// A worker whose only work is one dynamic cron on `expression`.
fn cron_worker(queue: &Queue, expression: &str, dedupe_key: &str) -> Worker {
    Worker::builder(queue.clone())
        .schedule_cron_with_options(
            expression,
            repro_cron_tick::job(()).dedupe_key(dedupe_key),
            skip_options(0, Duration::from_secs(60)),
        )
        .timers(WorkerTimers { schedule: Duration::from_millis(40), ..test_timers() })
        .poll_interval(Duration::from_millis(20))
        .build()
        .unwrap()
}

/// Moves the durable cursor to `due`, which a
/// [`CronMisfirePolicy::Skip`] schedule publishes as its occurrence
/// while it is inside the grace. Returns it so a rewind can name the same
/// instant twice.
pub(crate) async fn set_cron_due(
    executor: impl sqlx::PgExecutor<'_>,
    queue: &str,
    dedupe_key: &str,
    due: Option<Timestamp>,
) -> Timestamp {
    sqlx::query_scalar::<_, jiff_sqlx::Timestamp>(
        "UPDATE pgqueue.cron_schedules
         SET next_run_at = COALESCE($3, clock_timestamp())
         WHERE queue = $1 AND dedupe_key = $2
         RETURNING next_run_at",
    )
    .bind(queue)
    .bind(dedupe_key)
    .bind(due.map(|timestamp| timestamp.to_sqlx()))
    .fetch_one(executor)
    .await
    .unwrap()
    .to_jiff()
}

/// Crons due together share the pass's lock waits, a few milliseconds each when there are many. A commit that notifies
/// waits for the others to finish theirs under whatever limit is still in force, and under that share, a server with
/// slow commits refused every publication, pass after pass. So it gets as long as a worker's other writes. A stricter
/// limit of the session's own still holds.
#[sqlx::test(migrations = "./migrations")]
async fn test_a_cron_publication_commits_under_more_than_its_share_of_lock_waits(pool: PgPool) {
    sqlx::raw_sql(
        "CREATE TABLE commit_limits (queue text, lock_timeout text);
         CREATE FUNCTION note_commit_limit() RETURNS trigger LANGUAGE plpgsql AS $$
         BEGIN INSERT INTO commit_limits VALUES (NEW.queue, current_setting('lock_timeout')); RETURN NULL; END $$;
         CREATE CONSTRAINT TRIGGER note_commit_limit AFTER INSERT ON pgqueue.jobs
         DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION note_commit_limit()",
    )
    .execute(&pool)
    .await
    .unwrap();
    for (name, configured, expected) in [("unlimited", "0", "2s"), ("strict", "300ms", "300ms")] {
        let options = pool.connect_options().as_ref().clone().options([("lock_timeout", configured)]);
        let session = sqlx::postgres::PgPoolOptions::new().max_connections(4).connect_with(options).await.unwrap();
        let queue = Queue::builder("postgres://unused").pool(session).name(name).connect().await.unwrap();
        let options = skip_options(0, Duration::from_secs(60));
        let worker = Worker::builder(queue)
            .schedule_cron_with_options("0 3 * * *", repro_cron_tick::job(()).dedupe_key("first"), options)
            .schedule_cron_with_options("0 3 * * *", repro_cron_tick::job(()).dedupe_key("second"), options)
            .timers(WorkerTimers { schedule: Duration::from_millis(40), ..test_timers() })
            .build()
            .unwrap();
        let shutdown = CancellationToken::new();
        let run = tokio::spawn(worker.run_until(shutdown.clone()));
        for key in ["first", "second"] {
            wait_for_schedule(&pool, name, key).await;
            set_cron_due(&pool, name, key, None).await;
        }
        let limits = async || {
            sqlx::query_scalar::<_, String>("SELECT lock_timeout FROM commit_limits WHERE queue = $1")
                .bind(name)
                .fetch_all(&pool)
                .await
                .unwrap()
        };
        wait_until(Duration::from_secs(15), Duration::from_millis(10), "the crons never published", || async {
            limits().await.len() == 2
        })
        .await;
        assert_eq!(limits().await, [expected, expected], "{name}");
        stop_run(&shutdown, run).await;
    }
}

/// A worker publishes several of the crons due together at once, on up to half of its pool. One at a time, a worker far
/// from its database reached the last of a hundred minutely crons after they had gone stale, period after period. Here
/// each publication waits up to five seconds for a second one to start, and a little longer for a third, before it
/// counts those under way. There is never a third, since half of the pool of four is left to the worker's other loops.
#[sqlx::test(migrations = "./migrations")]
async fn test_a_worker_publishes_several_due_crons_at_once(pool: PgPool) {
    sqlx::raw_sql(
        "CREATE SEQUENCE started;
         CREATE SEQUENCE most_at_once MINVALUE 0;
         CREATE FUNCTION wait_for_another() RETURNS trigger LANGUAGE plpgsql AS $$
         DECLARE at_once bigint;
         BEGIN
             PERFORM pg_advisory_xact_lock_shared(1);
             PERFORM nextval('started');
             FOR attempt IN 1..500 LOOP
                 EXIT WHEN (SELECT last_value FROM started) > 1;
                 PERFORM pg_sleep(0.01);
             END LOOP;
             PERFORM pg_sleep(0.2);
             SELECT count(*) INTO at_once FROM pg_locks
             WHERE locktype = 'advisory' AND mode = 'ShareLock' AND objid = 1 AND objsubid = 1
               AND database = (SELECT oid FROM pg_database WHERE datname = current_database());
             IF at_once > (SELECT last_value FROM most_at_once) THEN PERFORM setval('most_at_once', at_once); END IF;
             RETURN NEW;
         END $$;
         CREATE TRIGGER wait_for_another BEFORE INSERT ON pgqueue.cron_occurrences
         FOR EACH ROW EXECUTE FUNCTION wait_for_another()",
    )
    .execute(&pool)
    .await
    .unwrap();
    let queue = Queue::builder("postgres://unused").pool(pool_with_max(&pool, 4).await).connect().await.unwrap();
    let keys = ["first", "second", "third"];
    let options = skip_options(0, Duration::from_secs(60));
    let mut builder = Worker::builder(queue.clone());
    for key in keys {
        builder = builder.schedule_cron_with_options("0 3 * * *", repro_cron_tick::job(()).dedupe_key(key), options);
    }
    let worker = builder.timers(timers()).build().unwrap();
    let shutdown = CancellationToken::new();
    let run = tokio::spawn(worker.run_until(shutdown.clone()));
    for key in keys {
        wait_for_schedule(&pool, queue.name(), key).await;
    }
    sqlx::query("UPDATE pgqueue.cron_schedules SET next_run_at = clock_timestamp()").execute(&pool).await.unwrap();
    for key in keys {
        wait_until(Duration::from_secs(15), Duration::from_millis(10), "a due cron was never published", || async {
            cron_jobs_published(&pool, queue.name(), key).await == 1
        })
        .await;
    }
    let most_at_once = sqlx::query_scalar::<_, i64>("SELECT last_value FROM most_at_once").fetch_one(&pool);
    assert_eq!(most_at_once.await.unwrap(), 2, "publications under way at once");
    stop_run(&shutdown, run).await;
}

/// The claim `schedule_cron` makes once a schedule is due, and the statement a
/// contended tick comes back empty from.
const CRON_SCHEDULE_CLAIM: &str = "%FROM pgqueue.cron_schedules%FOR UPDATE SKIP LOCKED%";

/// The statement a scheduling pass runs after an empty claim, to tell a locked
/// row from one a peer just published.
const CRON_SCHEDULE_RECHECK: &str = "%SELECT EXISTS (%FROM pgqueue.cron_schedules%next_run_at <= now()%";

/// The warning a scheduling pass logs for a due cron whose schedule row stays locked.
const OCCURRENCE_DEFERRED: &str = "other transactions hold a lock the cron needs; occurrence deferred";

/// Peers that hold the schedule for two passes while they publish log no warning; persistent
/// contention warns once, degrades scheduler health, leaves the cursor intact,
/// and recovers once the lock is released.
#[sqlx::test(migrations = "./migrations")]
async fn test_cron_contention_ignores_publishing_peers_and_degrades_on_persistent_lock(pool: PgPool) {
    let db = TestDb::new(pool.clone()).await;
    let mut stats = Stats::new(&db.database).await;

    // 1. A peer holds the row for two passes, advances the cursor, and commits: zero warnings. A whole second between
    // passes leaves it time to commit before the third.
    {
        let key = "repro-contended-peer";
        let worker = Worker::builder(db.queue.clone())
            .schedule_cron_with_options(
                "0 * * * *",
                repro_cron_tick::job(()).dedupe_key(key),
                skip_options(0, Duration::from_secs(60)),
            )
            .timers(WorkerTimers { schedule: Duration::from_secs(1), ..test_timers() })
            .poll_interval(Duration::from_millis(20))
            .build()
            .unwrap();
        let (warnings, _recording) = crate::RecordedEvents::start("message");
        let shutdown = CancellationToken::new();
        let run = tokio::spawn(worker.run_until(shutdown.clone()));

        wait_for_schedule(&pool, db.queue.name(), key).await;

        let rechecks = stats.since_now(CRON_SCHEDULE_RECHECK).await;
        let (mut peer, held) = hold_due_schedule(&pool, db.queue.name(), key).await;
        let published = cron_jobs_published(&pool, db.queue.name(), key).await;
        stats.wait_for_calls(&rechecks, 2, "no two passes found the schedule row held").await;
        let next = held + SignedDuration::from_hours(1);
        set_cron_due(&mut *peer, db.queue.name(), key, Some(next)).await;
        peer.commit().await.unwrap();

        let passes = stats.since_now(CRON_DUE_FILTER).await;
        stats.wait_for_calls(&passes, 1, "the scheduler stopped polling").await;
        let warned = warnings.matching(OCCURRENCE_DEFERRED);
        // A very busy machine can take so long to count two passes that a third finds the row held too, and may warn.
        let held_passes = stats.delta(&rechecks).await;
        assert!(warned.is_empty() || held_passes > 2, "a row held for two passes is with a peer: {warned:?}");
        assert_eq!(
            cron_jobs_published(&pool, db.queue.name(), key).await,
            published,
            "the peer published the occurrence"
        );
        assert_eq!(schedule_cursor(&pool, db.queue.name(), key).await, Some(next), "and advanced the cursor");
        stop_run(&shutdown, run).await;
    }

    // 2. Persistent contention warns once, degrades scheduler health, and recovers when released.
    {
        let persistent_queue = db.another_queue(|b| b.name("contended_persistent")).await;
        let key = "repro-contended-persistent";
        let worker = Worker::builder(persistent_queue.clone())
            .schedule_cron_with_options(
                "0 * * * *",
                repro_cron_tick::job(()).dedupe_key(key),
                skip_options(0, Duration::from_secs(60)),
            )
            .timers(WorkerTimers { schedule: Duration::from_millis(80), ..test_timers() })
            .poll_interval(Duration::from_millis(20))
            .build()
            .unwrap();
        let health = worker.health();
        let (warnings, _recording) = crate::RecordedEvents::start("message");
        let shutdown = CancellationToken::new();
        let run = tokio::spawn(worker.run_until(shutdown.clone()));

        wait_for_schedule(&pool, persistent_queue.name(), key).await;

        let (holder, held) = hold_due_schedule(&pool, persistent_queue.name(), key).await;
        let held = Some(held);
        let published = cron_jobs_published(&pool, persistent_queue.name(), key).await;
        let attempts = stats.since_now(CRON_SCHEDULE_CLAIM).await;
        stats.wait_for_calls(&attempts, 3, "the scheduler never reached the locked schedule").await;
        assert_eq!(
            cron_jobs_published(&pool, persistent_queue.name(), key).await,
            published,
            "a scheduler that skipped the locked row must not publish"
        );
        assert_eq!(
            schedule_cursor(&pool, persistent_queue.name(), key).await,
            held,
            "and it must leave the cursor for the holder, not advance past it"
        );
        wait_until(
            Duration::from_secs(5),
            Duration::from_millis(10),
            "persistent cron-row contention did not degrade scheduler health",
            || async {
                health.snapshot().failures.iter().any(|failure| {
                    failure.component == WorkerComponent::Scheduler
                        && failure.message.contains("held a lock the cron needs")
                })
            },
        )
        .await;
        assert_eq!(warnings.matching(OCCURRENCE_DEFERRED).len(), 1, "a run of contended passes warns once");

        holder.rollback().await.unwrap();
        wait_until(
            Duration::from_secs(10),
            Duration::from_millis(10),
            "scheduling did not resume once the schedule row was released",
            || async { cron_jobs_published(&pool, persistent_queue.name(), key).await > published },
        )
        .await;
        wait_until(
            Duration::from_secs(5),
            Duration::from_millis(10),
            "scheduler health did not recover after the cron row was released",
            || async {
                !health.snapshot().failures.iter().any(|failure| failure.component == WorkerComponent::Scheduler)
            },
        )
        .await;

        stop_run(&shutdown, run).await;
    }
}

/// Arms a reconciled cron's schedule to be due now and locks its row in a transaction, the way a peer publishing the
/// occurrence or an outside session holds it. Returns the transaction and the armed cursor.
async fn hold_due_schedule(
    pool: &PgPool,
    queue: &str,
    dedupe_key: &str,
) -> (sqlx::Transaction<'static, sqlx::Postgres>, Timestamp) {
    for _ in 0..10 {
        let armed = set_cron_due(pool, queue, dedupe_key, None).await;
        let mut holder = pool.begin().await.unwrap();
        let held = sqlx::query_scalar::<_, jiff_sqlx::Timestamp>(
            "SELECT next_run_at FROM pgqueue.cron_schedules
             WHERE queue = $1 AND dedupe_key = $2 FOR UPDATE",
        )
        .bind(queue)
        .bind(dedupe_key)
        .fetch_optional(&mut *holder)
        .await
        .unwrap()
        .map(jiff_sqlx::Timestamp::to_jiff)
        .expect("the reconciled schedule row");
        if held == armed {
            return (holder, held);
        }
        holder.rollback().await.unwrap();
        // The occurrence that was published first keeps the dedupe key until its job has ended, and the armed one would
        // be skipped for it once the lock is released.
        wait_until(Duration::from_secs(15), Duration::from_millis(10), "the occurrence never ended", || async {
            sqlx::query_scalar::<_, bool>(
                "SELECT NOT EXISTS (SELECT 1 FROM pgqueue.jobs WHERE queue = $1 AND dedupe_key = $2
                                    AND status IN ('queued', 'running', 'aborting'))",
            )
            .bind(queue)
            .bind(dedupe_key)
            .fetch_one(pool)
            .await
            .unwrap()
        })
        .await;
    }
    panic!("the scheduler published the armed occurrence before the lock landed, ten times over");
}

/// How late a cron may be that others, which are locked, must not hold back. A busy machine takes up part of it.
const FREE_CRON_GRACE: Duration = Duration::from_secs(3);

/// Has `queue` wait for locks for so long that a pass that did so could not publish a cron within [`FREE_CRON_GRACE`].
fn outlast_the_grace_of_free_crons(queue: &Queue) {
    pgqueue::__test_support::set_lock_timeouts(queue, FREE_CRON_GRACE * 4, FREE_CRON_GRACE * 4);
}

#[sqlx::test(migrations = "./migrations")]
async fn test_a_locked_cron_dedupe_key_does_not_hold_back_other_crons(pool: PgPool) {
    let db = TestDb::new(pool.clone()).await;
    outlast_the_grace_of_free_crons(&db.queue);
    let (locked, free) = ("dedupe-locked", "dedupe-free");
    let foreign = ["foreign-1", "foreign-2", "foreign-3"];
    let options = skip_options(1, Duration::from_secs(60));
    let mut builder = Worker::builder(db.queue.clone());
    for key in foreign {
        builder = builder.schedule_cron_with_options("0 0 1 1 *", dynamic_tick::job(()).dedupe_key(key), options);
    }
    let worker = builder
        .schedule_cron_with_options("0 0 1 1 *", dynamic_tick::job(()).dedupe_key(locked), options)
        .schedule_cron_with_options(
            "0 0 1 1 *",
            dynamic_tick::job(()).dedupe_key(free),
            skip_options(1, FREE_CRON_GRACE),
        )
        .state(Arc::new(AtomicU32::new(0)))
        .timers(timers())
        .poll_interval(Duration::from_millis(20))
        .build()
        .unwrap();
    let health = worker.health();
    let shutdown = CancellationToken::new();
    let run = tokio::spawn(worker.run_until(shutdown.clone()));
    for key in foreign.into_iter().chain([locked, free]) {
        wait_for_schedule(&pool, db.queue.name(), key).await;
    }

    // Hold one cron's dedupe lock and three direct-insert unique-index locks simultaneously.
    let mut holder = pool.begin().await.unwrap();
    db.queue
        .enqueue_in(&mut holder, dynamic_tick::job(()).dedupe_key(locked).delay(Duration::from_secs(60)))
        .await
        .unwrap();
    for key in foreign {
        sqlx::query("INSERT INTO pgqueue.jobs (queue, name, dedupe_key) VALUES ($1, 'foreign', $2)")
            .bind(db.queue.name())
            .bind(key)
            .execute(&mut *holder)
            .await
            .unwrap();
    }
    let all_keys = [foreign[0], foreign[1], foreign[2], locked, free];
    let armed: Vec<(String, jiff_sqlx::Timestamp)> = sqlx::query_as(
        "UPDATE pgqueue.cron_schedules
         SET next_run_at = clock_timestamp()
         WHERE queue = $1 AND dedupe_key = ANY($2)
         RETURNING dedupe_key, next_run_at",
    )
    .bind(db.queue.name())
    .bind(&all_keys[..])
    .fetch_all(&pool)
    .await
    .unwrap();
    let cursor_of = |name: &str| {
        armed
            .iter()
            .find(|(key, _)| key == name)
            .unwrap_or_else(|| panic!("missing armed cursor for {name}"))
            .1
            .to_jiff()
    };
    let held_cursor = cursor_of(locked);
    let cursors = foreign.map(|key| (key, cursor_of(key)));

    let published = tokio::time::timeout(Duration::from_secs(15), async {
        while cron_jobs_published(&pool, db.queue.name(), free).await == 0
            || !health.snapshot().failures.iter().any(|failure| {
                failure.component == WorkerComponent::Scheduler
                    && failure.message.contains("held a lock the cron needs")
            })
        {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await;
    let cursor_while_held = schedule_cursor(&pool, db.queue.name(), locked).await;
    let published_while_held = cron_jobs_published(&pool, db.queue.name(), locked).await;
    for (key, cursor) in cursors {
        assert_eq!(schedule_cursor(&pool, db.queue.name(), key).await, Some(cursor));
    }
    holder.rollback().await.unwrap();
    wait_until(Duration::from_secs(15), Duration::from_millis(20), "the released cron never resumed", || async {
        for key in foreign {
            if cron_jobs_published(&pool, db.queue.name(), key).await == 0 {
                return false;
            }
        }
        cron_jobs_published(&pool, db.queue.name(), locked).await > 0
            && !health.snapshot().failures.iter().any(|failure| failure.component == WorkerComponent::Scheduler)
    })
    .await;
    stop_run(&shutdown, run).await;
    assert!(published.is_ok(), "a held dedupe key prevented an unrelated cron from publishing");
    assert_eq!(published_while_held, 0, "contention must not publish the locked cron");
    assert_eq!(cursor_while_held, Some(held_cursor), "contention must preserve the occurrence for a later pass");
}

/// A schedule row held by another transaction must hold back neither startup nor other crons,
/// nor accumulate abandoned server lock waits or pool connections across passes.
#[sqlx::test(migrations = "./migrations")]
async fn test_a_locked_schedule_row_holds_back_neither_startup_nor_the_other_crons(pool: PgPool) {
    let db = TestDb::new(pool.clone()).await;
    let (locked, free) = ("reconcile-locked", "reconcile-free");
    let builder = |queue: Queue| {
        let options = skip_options(1, Duration::from_secs(60));
        Worker::builder(queue)
            .schedule_cron_with_options("0 0 1 1 *", dynamic_tick::job(()).dedupe_key(locked), options)
            .schedule_cron_with_options(
                "0 0 1 1 *",
                dynamic_tick::job(()).dedupe_key(free),
                skip_options(1, FREE_CRON_GRACE),
            )
            .state(Arc::new(AtomicU32::new(0)))
            .timers(WorkerTimers { schedule: Duration::from_millis(80), ..test_timers() })
            .poll_interval(Duration::from_millis(20))
    };
    let first = builder(db.queue.clone()).build().unwrap();
    let shutdown = CancellationToken::new();
    let run = tokio::spawn(first.run_until(shutdown.clone()));
    wait_for_schedule(&pool, db.queue.name(), locked).await;
    wait_for_schedule(&pool, db.queue.name(), free).await;
    stop_run(&shutdown, run).await;

    let mut holder = pool.begin().await.unwrap();
    sqlx::query("SELECT 1 FROM pgqueue.cron_schedules WHERE queue = $1 AND dedupe_key = $2 FOR UPDATE")
        .bind(db.queue.name())
        .bind(locked)
        .execute(&mut *holder)
        .await
        .unwrap();

    // Restarted while the row is held, on a pool small enough that every connection a pass left behind would show.
    let small = sqlx::postgres::PgPoolOptions::new()
        .max_connections(3)
        .acquire_timeout(Duration::from_secs(5))
        .connect_with(pool.connect_options().as_ref().clone())
        .await
        .unwrap();
    let queue = Queue::builder("postgres://unused").pool(small).connect().await.unwrap();
    outlast_the_grace_of_free_crons(&queue);
    let worker = builder(queue.clone()).build().unwrap();
    let health = worker.health();
    let shutdown = CancellationToken::new();
    set_cron_due(&pool, db.queue.name(), free, None).await;
    let run = tokio::spawn(worker.run_until(shutdown.clone()));

    wait_until(
        Duration::from_secs(15),
        Duration::from_millis(20),
        "the other cron was not published while one schedule row was held",
        || async { cron_jobs_published(&pool, db.queue.name(), free).await > 0 },
    )
    .await;
    let locked_reported = |snapshot: &pgqueue::WorkerHealthSnapshot| {
        snapshot.failures.iter().any(|failure| {
            failure.component == WorkerComponent::Scheduler
                && failure.message.contains(locked)
                && failure.message.contains("held a lock the cron needs")
        })
    };
    wait_until(
        Duration::from_secs(15),
        Duration::from_millis(20),
        "the held schedule row was never reported",
        || async { locked_reported(&health.snapshot()) },
    )
    .await;
    // The next occurrence also has only its grace. A full lock wait to reconcile the held row
    // on every tick would take the whole window again.
    set_cron_due(&pool, db.queue.name(), free, None).await;
    wait_until(
        Duration::from_secs(15),
        Duration::from_millis(20),
        "retrying reconciliation held back a later occurrence",
        || async { cron_jobs_published(&pool, db.queue.name(), free).await == 2 },
    )
    .await;
    // Passes later still, every reconciliation given up has ended its wait on the server, and the pool still answers.
    wait_for_scheduling_passes(&db.database, 2).await;
    let waiting = crate::lock_waiters(&pool, Some("%INSERT INTO pgqueue.cron_schedules%")).await;
    assert!(waiting <= 1, "{waiting} reconciliations are still waiting on the held row");
    tokio::time::timeout(Duration::from_secs(2), queue.counts())
        .await
        .expect("the worker's pool was taken by reconciliations waiting on the held row")
        .unwrap();

    holder.rollback().await.unwrap();
    wait_until(Duration::from_secs(15), Duration::from_millis(20), "the released row was never reconciled", || async {
        !health.snapshot().failures.iter().any(|failure| failure.component == WorkerComponent::Scheduler)
    })
    .await;
    set_cron_due(&pool, db.queue.name(), locked, None).await;
    wait_until(Duration::from_secs(15), Duration::from_millis(20), "the released cron never published", || async {
        cron_jobs_published(&pool, db.queue.name(), locked).await > 0
    })
    .await;
    stop_run(&shutdown, run).await;
}

/// Only the writes to the cron registry's two tables, out of everything a running worker writes.
fn cron_registry_writes(seen: Vec<(String, String)>) -> Vec<(String, String)> {
    seen.into_iter()
        .filter(|(writer, _)| writer.ends_with(" cron_schedules") || writer.ends_with(" cron_occurrences"))
        .collect()
}

/// Reconciliation and scheduling are transactions of the queue's own, so both bound how long
/// the server keeps one idle.
#[sqlx::test(migrations = "./migrations")]
async fn test_cron_transactions_bound_how_long_they_may_sit_idle(pool: PgPool) {
    crate::record_idle_bounds(&pool).await;
    let db = TestDb::new(pool.clone()).await;
    let key = "idle-bound";
    let worker = dynamic_worker(
        db.queue.clone(),
        "0 0 1 1 *",
        key,
        skip_options(1, Duration::from_secs(3600)),
        Arc::new(AtomicU32::new(0)),
    );
    let shutdown = CancellationToken::new();
    let run = tokio::spawn(worker.run_until(shutdown.clone()));
    wait_for_schedule(&pool, db.queue.name(), key).await;
    let reconciled = cron_registry_writes(crate::idle_bounds_seen(&pool).await);
    assert!(!reconciled.is_empty(), "reconciliation wrote nothing");
    assert!(
        reconciled.iter().all(|(_, setting)| setting == crate::QUEUE_TRANSACTION_IDLE_BOUND),
        "reconciliation ran without the idle bound: {reconciled:?}"
    );

    // Due now, and its own write forgotten in the same transaction, so what is recorded next is the scheduler's.
    let mut backdating = pool.begin().await.unwrap();
    let due_at = sqlx::query_scalar::<_, jiff_sqlx::Timestamp>(
        "UPDATE pgqueue.cron_schedules SET next_run_at = now() - interval '5 seconds'
         WHERE queue = $1 AND dedupe_key = $2
         RETURNING next_run_at",
    )
    .bind(db.queue.name())
    .bind(key)
    .fetch_one(&mut *backdating)
    .await
    .unwrap()
    .to_jiff();
    sqlx::query("DELETE FROM pgqueue.idle_bounds_seen").execute(&mut *backdating).await.unwrap();
    backdating.commit().await.unwrap();
    wait_until(Duration::from_secs(10), Duration::from_millis(10), "the due occurrence was not scheduled", || async {
        schedule_cursor(&pool, db.queue.name(), key).await.is_some_and(|cursor| cursor > due_at)
    })
    .await;
    stop_run(&shutdown, run).await;

    let scheduled = cron_registry_writes(crate::idle_bounds_seen(&pool).await);
    assert!(scheduled.iter().any(|(writer, _)| writer == "INSERT cron_occurrences"), "{scheduled:?}");
    assert!(
        scheduled.iter().all(|(_, setting)| setting == crate::QUEUE_TRANSACTION_IDLE_BOUND),
        "scheduling ran without the idle bound: {scheduled:?}"
    );
}

/// Deleting a schedule row degrades scheduler health with a diagnosis while missing,
/// and the running worker repairs the row, resumes publishing, and clears health once left intact.
#[sqlx::test(migrations = "./migrations")]
async fn test_cron_reports_and_repairs_a_deleted_schedule_row(pool: PgPool) {
    let db = TestDb::new(pool.clone()).await;
    let key = "repro-row-removed";
    let worker = cron_worker(&db.queue, "0 * * * *", key);
    let health = worker.health();
    let shutdown = CancellationToken::new();
    let run = tokio::spawn(worker.run_until(shutdown.clone()));

    let scheduler_failure = |snapshot: &pgqueue::WorkerHealthSnapshot| {
        snapshot.failures.iter().find(|failure| failure.component == WorkerComponent::Scheduler).cloned()
    };
    wait_for_schedule(&pool, db.queue.name(), key).await;
    assert!(scheduler_failure(&health.snapshot()).is_none());

    // Publish an initial occurrence before the schedule row disappears.
    set_cron_due(&pool, db.queue.name(), key, None).await;
    wait_until(Duration::from_secs(15), Duration::from_millis(10), "the due cron never published", || async {
        cron_jobs_published(&pool, db.queue.name(), key).await >= 1
    })
    .await;

    // Repeatedly deleting the row removes the race with self-repair so the refusal is observed.
    let (failure, snapshot) = wait_for_some(
        Duration::from_secs(15),
        Duration::from_millis(10),
        "a missing schedule row was never reported",
        || async {
            sqlx::query("DELETE FROM pgqueue.cron_schedules WHERE queue = $1 AND dedupe_key = $2")
                .bind(db.queue.name())
                .bind(key)
                .execute(&pool)
                .await
                .unwrap();
            let snapshot = health.snapshot();
            scheduler_failure(&snapshot).map(|failure| (failure, snapshot))
        },
    )
    .await;
    assert!(
        failure.message.contains("was not reconciled"),
        "the operator must be told the schedule row is missing: {}",
        failure.message
    );
    assert_eq!(snapshot.status, WorkerHealthStatus::Degraded);

    // Once deletes stop, the worker repairs its schedule row, publishes again, and clears health.
    let published = cron_jobs_published(&pool, db.queue.name(), key).await;
    wait_for_schedule(&pool, db.queue.name(), key).await;
    wait_until(
        Duration::from_secs(15),
        Duration::from_millis(10),
        "the cron never published again after losing its schedule row",
        || async {
            set_cron_due(&pool, db.queue.name(), key, None).await;
            cron_jobs_published(&pool, db.queue.name(), key).await > published
        },
    )
    .await;
    let snapshot = health.snapshot();
    assert!(
        !snapshot.failures.iter().any(|failure| failure.component == WorkerComponent::Scheduler),
        "a cron that repaired itself must stop degrading the worker: {:?}",
        snapshot.failures
    );

    stop_run(&shutdown, run).await;
}

/// Installs a `BEFORE INSERT` trigger that steals a cron's dedupe key inside the scheduler's own insert.
async fn install_dedupe_usurper(pool: &PgPool) {
    // noinspection SqlResolve
    sqlx::raw_sql(
        "CREATE FUNCTION pgqueue.repro_dedupe_usurper() RETURNS trigger
         LANGUAGE plpgsql AS $$
         BEGIN
             INSERT INTO pgqueue.jobs (queue, name, dedupe_key, status, scheduled_at)
             VALUES (NEW.queue, 'usurper', NEW.dedupe_key, 'queued', now() + interval '1 day')
             ON CONFLICT DO NOTHING;
             RETURN NEW;
         END $$;
         CREATE TRIGGER repro_dedupe_usurper
         BEFORE INSERT ON pgqueue.jobs
         FOR EACH ROW WHEN (NEW.kind = 'cron')
         EXECUTE FUNCTION pgqueue.repro_dedupe_usurper();",
    )
    .execute(pool)
    .await
    .expect("install the dedupe usurper trigger");
}

fn ticker_worker(db: &TestDb) -> Worker {
    Worker::builder(db.queue.clone())
        .register_cron(repro_ticker)
        .timers(WorkerTimers { schedule: Duration::from_millis(50), ..test_timers() })
        .build()
        .expect("build cron worker")
}

/// A dedupe holder that appears after the scheduler's pre-check is skipped cleanly without degrading health;
/// if that usurper disappears again before being re-read, scheduler health degrades with a diagnosis.
#[sqlx::test(migrations = "./migrations")]
async fn test_cron_scheduling_handles_a_late_dedupe_usurper_and_its_disappearance(pool: PgPool) {
    let db = TestDb::new(pool.clone()).await;
    install_dedupe_usurper(&pool).await;

    let shutdown = CancellationToken::new();
    let worker = ticker_worker(&db);
    let health = worker.health();
    let run = tokio::spawn(worker.run_until(shutdown.clone()));

    wait_for_schedule(&pool, db.queue.name(), "cron:repro_ticker").await;
    set_cron_due(&pool, db.queue.name(), "cron:repro_ticker", None).await;

    // 1. Live usurper: skipped cleanly, scheduler stays healthy, cursor advances.
    wait_until(
        Duration::from_secs(10),
        Duration::from_millis(20),
        "the scheduler never committed an occurrence whose dedupe key was stolen",
        || async {
            assert!(!run.is_finished(), "the worker stopped instead of skipping the stolen occurrence");
            sqlx::query_scalar::<_, i64>("SELECT count(*) FROM pgqueue.jobs WHERE queue = $1 AND name = 'usurper'")
                .bind(db.queue.name())
                .fetch_one(&pool)
                .await
                .unwrap()
                > 0
        },
    )
    .await;
    let snapshot = health.snapshot();
    assert!(
        !snapshot.failures.iter().any(|failure| failure.component == WorkerComponent::Scheduler),
        "a skipped held key must not degrade the scheduler: {:?}",
        snapshot.failures
    );
    let due: bool = sqlx::query_scalar("SELECT next_run_at > now() FROM pgqueue.cron_schedules WHERE queue = $1")
        .bind(db.queue.name())
        .fetch_one(&pool)
        .await
        .unwrap();
    assert!(due, "the cron cursor must advance past a skipped occurrence");

    // 2. Usurper retires before the holder re-read: scheduler degrades with a diagnosis instead of stopping.
    let release_trigger = "CREATE FUNCTION pgqueue.repro_dedupe_release() RETURNS trigger
         LANGUAGE plpgsql AS $$
         BEGIN
             IF NOT EXISTS (SELECT 1 FROM inserted) THEN
                 UPDATE pgqueue.jobs SET status = 'complete', completed_at = now()
                 WHERE name = 'usurper' AND status = 'queued';
             END IF;
             RETURN NULL;
         END $$;
         CREATE TRIGGER repro_dedupe_release
         AFTER INSERT ON pgqueue.jobs
         REFERENCING NEW TABLE AS inserted
         FOR EACH STATEMENT EXECUTE FUNCTION pgqueue.repro_dedupe_release();"
        .to_string();
    sqlx::raw_sql(sqlx::AssertSqlSafe(release_trigger)).execute(&pool).await.unwrap();
    sqlx::query("DELETE FROM pgqueue.jobs WHERE queue = $1 AND name = 'usurper'")
        .bind(db.queue.name())
        .execute(&pool)
        .await
        .unwrap();
    set_cron_due(&pool, db.queue.name(), "cron:repro_ticker", None).await;

    let failure = wait_for_some(
        Duration::from_secs(10),
        Duration::from_millis(20),
        "the scheduler never reported the lost dedupe key",
        || async {
            assert!(!run.is_finished(), "the worker stopped instead of degrading its scheduler");
            health.snapshot().failures.into_iter().find(|failure| failure.component == WorkerComponent::Scheduler)
        },
    )
    .await;
    assert!(failure.message.contains("lost its dedupe key"), "{}", failure.message);

    stop_run(&shutdown, run).await;
}

/// The `SELECT` that `schedule_cron` opens its transaction with. Identified by
/// `now() AS now`, which only that statement selects.
const CRON_SCHEDULE_READ: &str = "%next_run_at, now() AS now%cron_schedules%";

/// The pooled pre-filter that replaced it on the not-due path.
const CRON_DUE_FILTER: &str = "%LEFT JOIN pgqueue.cron_schedules%";
