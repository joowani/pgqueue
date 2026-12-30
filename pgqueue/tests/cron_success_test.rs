//! When each cron last succeeded: how the finish of its runs records it, and what `Queue::cron_schedules` reports.

use std::time::Duration;

use jiff::Timestamp;
use pgqueue::{
    Attempt, CronMisfirePolicy, CronOptions, CronScheduleInfo, Error, JobStatus, Queue, Worker, WorkerTimers,
};
use sqlx::PgPool;
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

use crate::cron_test::{set_cron_due, wait_for_schedule};
use crate::{
    EnqueueResultTestExt, RecordedEvents, TestDb, hold_row_locks, leased_consumer, limited_role_url, stop_run,
    test_timers, wait_for_lock_waiter, wait_until,
};

const KEY: &str = "report";

/// Fails when it is told to.
#[pgqueue::job]
async fn report(succeed: bool) -> anyhow::Result<u32> {
    anyhow::ensure!(succeed, "told to fail");
    Ok(1)
}

/// The same job keeping no result, so completing it deletes its row.
#[pgqueue::job(result_ttl_ms = 0)]
async fn kept_nowhere(_: ()) -> anyhow::Result<()> {
    Ok(())
}

fn options(revision: u64) -> CronOptions {
    CronOptions { revision, misfire: CronMisfirePolicy::FireOnce }
}

/// Runs a worker that registers `report` on `expression` just long enough to store the schedule.
async fn reconcile(db: &TestDb, expression: &str, revision: u64) {
    let worker = Worker::builder(db.queue.clone())
        .schedule_cron_with_options(expression, report::job(true).dedupe_key(KEY), options(revision))
        .timers(WorkerTimers { schedule: Duration::from_millis(40), ..test_timers() })
        .build()
        .unwrap();
    let shutdown = CancellationToken::new();
    let run = tokio::spawn(worker.run_until(shutdown.clone()));
    wait_until(Duration::from_secs(15), Duration::from_millis(10), "the cron was not reconciled", || async {
        sqlx::query_scalar::<_, bool>(
            "SELECT EXISTS (SELECT 1 FROM pgqueue.cron_schedules WHERE dedupe_key = $1 AND revision = $2)",
        )
        .bind(KEY)
        .bind(revision as i64)
        .fetch_one(&db.pool)
        .await
        .unwrap()
    })
    .await;
    stop_run(&shutdown, run).await;
}

/// Stores a run of the cron `key`, or with no key one retried by hand, and claims it.
async fn claim_run(db: &TestDb, key: Option<&str>) -> Attempt {
    sqlx::query(
        "INSERT INTO pgqueue.jobs (queue, name, kind, cron_expr, payload, dedupe_key, result_ttl_ms)
         VALUES ($1, 'report', 'cron', '0 3 1 1 *', 'true', $2, 60000)",
    )
    .bind(db.queue.name())
    .bind(key)
    .execute(&db.pool)
    .await
    .unwrap();
    let mut claimed = leased_consumer(&db.queue, Uuid::now_v7()).await.dequeue(10).await.unwrap();
    assert_eq!(claimed.len(), 1);
    claimed.remove(0)
}

async fn only_cron(queue: &Queue) -> CronScheduleInfo {
    let mut crons = queue.cron_schedules().await.unwrap();
    assert_eq!(crons.len(), 1, "{crons:?}");
    crons.remove(0)
}

async fn hold_schedule(pool: &PgPool, key: &str) -> sqlx::PgTransaction<'static> {
    let mut holder = pool.begin().await.unwrap();
    let held = sqlx::query("SELECT 1 FROM pgqueue.cron_schedules WHERE dedupe_key = $1 FOR UPDATE")
        .bind(key)
        .execute(&mut *holder)
        .await
        .unwrap();
    assert_eq!(held.rows_affected(), 1);
    holder
}

async fn database_now(pool: &PgPool) -> Timestamp {
    sqlx::query_scalar::<_, jiff_sqlx::Timestamp>("SELECT clock_timestamp()").fetch_one(pool).await.unwrap().to_jiff()
}

fn at(timestamp: &str) -> Timestamp {
    timestamp.parse().unwrap()
}

/// A worker records the success of a run it completes, one whose row is deleted on completion included. A failed run, a
/// skipped one and a job of the same name enqueued directly record nothing.
#[sqlx::test(migrations = "./migrations")]
async fn test_a_worker_records_only_successful_runs_of_a_cron(pool: PgPool) {
    let db = TestDb::new(pool.clone()).await;
    let worker = Worker::builder(db.queue.clone())
        .schedule_cron_with_options("0 3 1 1 *", report::job(true).dedupe_key("succeeds"), options(1))
        .schedule_cron_with_options("0 3 1 1 *", report::job(false).dedupe_key("fails"), options(1))
        .schedule_cron_with_options("0 3 1 1 *", report::job(true).dedupe_key("one-off"), options(1))
        .schedule_cron_with_options("0 3 1 1 *", kept_nowhere::job(()).dedupe_key("deleted"), options(1))
        .schedule_cron_with_options(
            "0 3 1 1 *",
            report::job(true).dedupe_key("skipped"),
            CronOptions { revision: 1, misfire: CronMisfirePolicy::Skip { grace: Some(Duration::from_millis(1)) } },
        )
        .timers(WorkerTimers { schedule: Duration::from_millis(40), ..test_timers() })
        .poll_interval(Duration::from_millis(20))
        .concurrency(4)
        .build()
        .unwrap();
    let shutdown = CancellationToken::new();
    let run = tokio::spawn(worker.run_until(shutdown.clone()));
    let started = database_now(&pool).await;
    for key in ["succeeds", "fails", "one-off", "deleted", "skipped"] {
        wait_for_schedule(&pool, db.queue.name(), key).await;
    }
    for cron in db.queue.cron_schedules().await.unwrap() {
        assert_eq!(cron.last_success_at, None);
        assert_eq!(cron.next_success_due_at, cron.next_run_at, "a new cron is first due at its first occurrence");
    }

    let direct = db.queue.enqueue(report::job(true)).await.unwrap().unwrap();
    direct.wait(Some(Duration::from_secs(15))).await.unwrap();
    for key in ["succeeds", "fails", "deleted"] {
        set_cron_due(&pool, db.queue.name(), key, None).await;
    }
    // Due longer ago than its grace, so its worker moves on to the next occurrence without a run.
    let missed = started - jiff::SignedDuration::from_hours(1);
    set_cron_due(&pool, db.queue.name(), "skipped", Some(missed)).await;
    wait_until(Duration::from_secs(15), Duration::from_millis(10), "the due crons did not all run", || async {
        let (failed, recorded, due) = sqlx::query_as::<_, (i64, i64, i64)>(
            "SELECT (SELECT count(*) FROM pgqueue.jobs WHERE status = 'failed'),
                    (SELECT count(*) FROM pgqueue.cron_schedules WHERE last_success_at IS NOT NULL),
                    (SELECT count(*) FROM pgqueue.cron_schedules WHERE next_run_at <= clock_timestamp())",
        )
        .fetch_one(&pool)
        .await
        .unwrap();
        failed == 1 && recorded >= 2 && due == 0
    })
    .await;
    stop_run(&shutdown, run).await;

    let crons = db.queue.cron_schedules().await.unwrap();
    let listed = crons.iter().map(|cron| (&*cron.name, &*cron.dedupe_key)).collect::<Vec<_>>();
    assert_eq!(
        listed,
        [
            ("kept_nowhere", "deleted"),
            ("report", "fails"),
            ("report", "one-off"),
            ("report", "skipped"),
            ("report", "succeeds")
        ]
    );
    let now = database_now(&pool).await;
    for cron in &crons {
        assert_eq!(cron.expression, "0 3 1 1 *");
        let succeeded = ["succeeds", "deleted"].contains(&&*cron.dedupe_key);
        assert_eq!(cron.last_success_at.is_some_and(|at| at > started && at <= now), succeeded, "{cron:?}");
        assert!(cron.next_success_due_at > now, "{cron:?}");
    }
    assert!(
        !sqlx::query_scalar::<_, bool>("SELECT EXISTS (SELECT 1 FROM pgqueue.jobs WHERE name = 'kept_nowhere')")
            .fetch_one(&pool)
            .await
            .unwrap()
    );
}

/// The due time is the first occurrence after the last success, or after the cron began to count when that is later.
#[sqlx::test(migrations = "./migrations")]
async fn test_the_next_success_is_due_at_the_first_occurrence_after_the_last(pool: PgPool) {
    let db = TestDb::new(pool.clone()).await;
    reconcile(&db, "0 3 * * 1", 1).await;
    for (last_success_at, tracked_since, due) in [
        // Monday 2 March 2026, a minute into the run; then one that finished only after the next occurrence.
        (Some("2026-03-02T03:01:00Z"), "2026-01-01T00:00:00Z", "2026-03-09T03:00:00Z"),
        (Some("2026-03-09T03:01:00Z"), "2026-01-01T00:00:00Z", "2026-03-16T03:00:00Z"),
        // A new expression came after the last success.
        (Some("2026-03-02T03:01:00Z"), "2026-04-01T00:00:00Z", "2026-04-06T03:00:00Z"),
        (None, "2026-04-06T03:00:00Z", "2026-04-13T03:00:00Z"),
    ] {
        sqlx::query(
            "UPDATE pgqueue.cron_schedules SET last_success_at = $1::timestamptz, tracked_since = $2::timestamptz",
        )
        .bind(last_success_at.map(|value| jiff_sqlx::ToSqlx::to_sqlx(at(value))))
        .bind(jiff_sqlx::ToSqlx::to_sqlx(at(tracked_since)))
        .execute(&pool)
        .await
        .unwrap();
        let cron = only_cron(&db.queue).await;
        assert_eq!(cron.last_success_at, last_success_at.map(at));
        assert_eq!(cron.next_success_due_at, at(due));
    }

    // One queue's crons only, until they are removed. The code no longer registers this one.
    let other = db.another_queue(|builder| builder.name("other")).await;
    assert_eq!(other.cron_schedules().await.unwrap(), []);
    assert!(db.queue.remove_cron_schedule(KEY).await.unwrap());
    assert_eq!(db.queue.cron_schedules().await.unwrap(), []);
}

/// Only a direct SQL write can store an expression this version cannot read. It must not pass for a healthy cron.
#[sqlx::test(migrations = "./migrations")]
async fn test_listing_crons_reports_an_unreadable_expression(pool: PgPool) {
    let db = TestDb::new(pool.clone()).await;
    reconcile(&db, "0 3 1 1 *", 1).await;
    sqlx::query("UPDATE pgqueue.cron_schedules SET expression = 'whenever'").execute(&pool).await.unwrap();
    let error = db.queue.cron_schedules().await.unwrap_err();
    assert!(matches!(&error, Error::Config(message) if message.contains(KEY)), "{error}");
}

/// A cron overdue under its old expression is not overdue under a new one before that has had an occurrence. A revision
/// that keeps the expression keeps counting, or every deploy would put off the report of a cron that is failing.
#[sqlx::test(migrations = "./migrations")]
async fn test_only_a_new_expression_restarts_when_a_cron_is_due(pool: PgPool) {
    let db = TestDb::new(pool.clone()).await;
    reconcile(&db, "0 3 1 1 *", 1).await;
    sqlx::query(
        "UPDATE pgqueue.cron_schedules
         SET last_success_at = now() - interval '400 days', tracked_since = now() - interval '500 days'",
    )
    .execute(&pool)
    .await
    .unwrap();
    let overdue = only_cron(&db.queue).await;
    assert!(overdue.next_success_due_at < database_now(&pool).await);

    reconcile(&db, "0 3 1 1 *", 2).await;
    assert_eq!(only_cron(&db.queue).await.next_success_due_at, overdue.next_success_due_at);

    let before = database_now(&pool).await;
    reconcile(&db, "0 4 1 1 *", 3).await;
    let rescheduled = only_cron(&db.queue).await;
    assert_eq!(rescheduled.last_success_at, overdue.last_success_at);
    assert!(rescheduled.next_success_due_at > before);
}

/// An operator who retries a failed run fixes the cron. The retry carries no key, so it is matched by what it runs, and
/// credits nothing when that leaves two crons to choose from.
#[sqlx::test(migrations = "./migrations")]
async fn test_a_run_retried_by_hand_counts_as_its_crons_success(pool: PgPool) {
    let db = TestDb::new(pool.clone()).await;
    reconcile(&db, "0 3 1 1 *", 1).await;
    let failed = claim_run(&db, Some(KEY)).await;
    assert!(failed.finish(JobStatus::Failed, None, Some("broken")).await.unwrap());
    assert_eq!(only_cron(&db.queue).await.last_success_at, None);

    let retry = db.queue.retry_job_occurrence(failed.job().id, "fixed").await.unwrap().unwrap();
    let mut claimed = leased_consumer(&db.queue, Uuid::now_v7()).await.dequeue(1).await.unwrap();
    let attempt = claimed.remove(0);
    assert_eq!((attempt.job().id, &attempt.job().dedupe_key), (retry, &None));
    assert!(attempt.finish(JobStatus::Complete, None, None).await.unwrap());
    let recorded = only_cron(&db.queue).await.last_success_at;
    assert!(recorded.is_some());

    // A twin under another key, and crons of the same job with another payload and with other meta.
    sqlx::query(
        "INSERT INTO pgqueue.cron_schedules
             (queue, dedupe_key, name, expression, definition, revision, misfire_policy, next_run_at)
         SELECT queue, twin.key, name, expression, definition || twin.changes, revision, misfire_policy, next_run_at
         FROM pgqueue.cron_schedules,
              (VALUES ('twin', '{}'::jsonb), ('other', '{\"payload\": false}'), ('tenant', '{\"meta\": {\"tenant\": 7}}'))
                  AS twin(key, changes)",
    )
    .execute(&pool)
    .await
    .unwrap();
    assert!(claim_run(&db, None).await.finish(JobStatus::Complete, None, None).await.unwrap());
    let crons = db.queue.cron_schedules().await.unwrap();
    assert_eq!(crons.iter().filter_map(|cron| cron.last_success_at).collect::<Vec<_>>(), [recorded.unwrap()]);

    sqlx::query("DELETE FROM pgqueue.cron_schedules WHERE dedupe_key = 'twin'").execute(&pool).await.unwrap();
    assert!(claim_run(&db, None).await.finish(JobStatus::Complete, None, None).await.unwrap());
    let crons = db.queue.cron_schedules().await.unwrap();
    let credited = crons.iter().filter(|cron| cron.last_success_at > recorded).collect::<Vec<_>>();
    assert_eq!(credited.iter().map(|cron| &*cron.dedupe_key).collect::<Vec<_>>(), [KEY]);

    // Once its own cron is gone, a run is not another's success.
    assert!(db.queue.remove_cron_schedule(KEY).await.unwrap());
    assert!(claim_run(&db, None).await.finish(JobStatus::Complete, None, None).await.unwrap());
    let crons = db.queue.cron_schedules().await.unwrap();
    assert!(crons.iter().all(|cron| cron.last_success_at.is_none()), "{crons:?}");
}

/// A role that may only insert jobs can give one a cron's key. Only a run of what the cron's schedule publishes may
/// count, or such a role could hide that the cron keeps failing.
#[sqlx::test(migrations = "./migrations")]
async fn test_only_what_a_cron_publishes_counts_as_its_success(pool: PgPool) {
    let db = TestDb::new(pool.clone()).await;
    reconcile(&db, "0 3 1 1 *", 1).await;
    for forged in [
        "name = 'kept_nowhere'",
        "cron_expr = '0 4 1 1 *'",
        "payload = 'false'",
        "meta = '{\"tenant\": 7}'",
    ] {
        let run = claim_run(&db, Some(KEY)).await;
        sqlx::query(sqlx::AssertSqlSafe(format!("UPDATE pgqueue.jobs SET {forged} WHERE id = $1")))
            .bind(run.job().id)
            .execute(&pool)
            .await
            .unwrap();
        assert!(run.finish(JobStatus::Complete, None, None).await.unwrap());
        assert_eq!(only_cron(&db.queue).await.last_success_at, None, "{forged}");
    }
    assert!(claim_run(&db, Some(KEY)).await.finish(JobStatus::Complete, None, None).await.unwrap());
    assert!(only_cron(&db.queue).await.last_success_at.is_some());
}

/// The scheduler locks a cron's schedule and then the job that holds its key. A finish that locked the job first and
/// then waited for the schedule would deadlock with it.
#[sqlx::test(migrations = "./migrations")]
async fn test_a_finish_waiting_for_a_locked_schedule_does_not_hold_its_job(pool: PgPool) {
    let db = TestDb::new(pool.clone()).await;
    reconcile(&db, "0 3 1 1 *", 1).await;
    let attempt = claim_run(&db, Some(KEY)).await;
    let id = attempt.job().id;

    let mut scheduler = hold_schedule(&pool, KEY).await;
    let finishing = tokio::spawn(async move { attempt.finish(JobStatus::Complete, None, None).await });
    wait_for_lock_waiter(&db, "%pgqueue.finish_cron(%", "the finish did not wait for the schedule").await;
    sqlx::query("SELECT 1 FROM pgqueue.jobs WHERE id = $1 FOR UPDATE NOWAIT")
        .bind(id)
        .execute(&mut *scheduler)
        .await
        .expect("the waiting finish holds the job");
    scheduler.commit().await.unwrap();
    assert!(finishing.await.unwrap().unwrap());
    assert!(only_cron(&db.queue).await.last_success_at.is_some());
}

/// An abort that lands before the success is recorded settles the job, so its worker must not wait for the schedule to
/// learn that.
#[sqlx::test(migrations = "./migrations")]
async fn test_a_finish_refused_by_an_abort_does_not_wait_for_a_locked_schedule(pool: PgPool) {
    let db = TestDb::new(pool.clone()).await;
    reconcile(&db, "0 3 1 1 *", 1).await;
    let attempt = claim_run(&db, Some(KEY)).await;
    let holder = hold_schedule(&pool, KEY).await;
    assert!(db.queue.abort_job(attempt.job().id, "stop").await.unwrap());
    let finished = tokio::time::timeout(Duration::from_secs(5), attempt.finish(JobStatus::Complete, None, None));
    assert!(!finished.await.expect("the finish waited for the schedule").unwrap());
    holder.rollback().await.unwrap();
    assert_eq!(only_cron(&db.queue).await.last_success_at, None);
}

/// The batch itself steps over the run of a locked schedule. Waiting for it, or failing over it, would hold up or undo
/// the other jobs of the batch.
#[sqlx::test(migrations = "./migrations")]
async fn test_a_batch_leaves_out_only_the_run_of_a_locked_schedule(pool: PgPool) {
    let db = TestDb::new(pool.clone()).await;
    reconcile(&db, "0 3 1 1 *", 1).await;
    let worker_id = Uuid::now_v7();
    db.queue.enqueue(report::job(true)).await.unwrap().unwrap();
    let plain = leased_consumer(&db.queue, worker_id).await.dequeue(1).await.unwrap().remove(0);
    sqlx::query(
        "INSERT INTO pgqueue.jobs (queue, name, kind, cron_expr, payload, dedupe_key)
         VALUES ('default', 'report', 'cron', '0 3 1 1 *', 'true', $1)",
    )
    .bind(KEY)
    .execute(&pool)
    .await
    .unwrap();
    let run = leased_consumer(&db.queue, worker_id).await.dequeue(1).await.unwrap().remove(0);

    let holder = hold_schedule(&pool, KEY).await;
    let batch = sqlx::query_scalar::<_, Uuid>(
        "SELECT id FROM pgqueue.finish_batch($1, ARRAY['complete', 'complete'], ARRAY['1', '1'],
             ARRAY[NULL, NULL]::text[], ARRAY[1, 1], $2, 'default', 'swept', '\"swept\"', 'done', NULL)",
    )
    .bind([plain.job().id, run.job().id])
    .bind(worker_id)
    .fetch_all(&pool);
    let finished = tokio::time::timeout(Duration::from_secs(5), batch).await.expect("the batch waited").unwrap();
    assert_eq!(finished, [plain.job().id]);
    assert_eq!(db.queue.fetch_job(run.job().id).await.unwrap().unwrap().status, JobStatus::Running);

    holder.rollback().await.unwrap();
    assert!(run.finish(JobStatus::Complete, None, None).await.unwrap());
    assert!(only_cron(&db.queue).await.last_success_at.is_some());
}

/// A schedule added and locked after the finish found none leaves the outcome unrecorded for now. Reported as a job
/// lost to somebody else instead, the worker would go on to abort it.
#[sqlx::test(migrations = "./migrations")]
async fn test_a_schedule_added_during_a_finish_does_not_pass_for_a_lost_job(pool: PgPool) {
    let db = TestDb::new(pool.clone()).await;
    reconcile(&db, "0 3 1 1 *", 1).await;
    let attempt = claim_run(&db, Some(KEY)).await;
    let id = attempt.job().id;
    sqlx::raw_sql(
        "CREATE TABLE removed AS SELECT * FROM pgqueue.cron_schedules;
         DELETE FROM pgqueue.cron_schedules;",
    )
    .execute(&pool)
    .await
    .unwrap();

    let job_holder = hold_row_locks(&pool, &[id]).await;
    let attempt = std::sync::Arc::new(attempt);
    let finishing = tokio::spawn({
        let attempt = attempt.clone();
        async move { attempt.finish(JobStatus::Complete, None, None).await }
    });
    wait_for_lock_waiter(&db, "%pgqueue.finish_cron(%", "the finish did not wait for the job").await;
    sqlx::query("INSERT INTO pgqueue.cron_schedules SELECT * FROM removed").execute(&pool).await.unwrap();
    let schedule_holder = hold_schedule(&pool, KEY).await;
    job_holder.rollback().await.unwrap();
    let error = finishing.await.unwrap().unwrap_err();
    assert!(matches!(&error, Error::Db(sqlx::Error::Database(error)) if error.code().as_deref() == Some("55P03")));
    assert_eq!(db.queue.fetch_job(id).await.unwrap().unwrap().status, JobStatus::Running);

    schedule_holder.rollback().await.unwrap();
    assert!(attempt.finish(JobStatus::Complete, None, None).await.unwrap());
    assert!(only_cron(&db.queue).await.last_success_at.is_some());
}

/// A schedule somebody holds delays only its own cron: jobs finished in the same batch are recorded at once, and the
/// cron's run with its success once the schedule is free.
#[sqlx::test(migrations = "./migrations")]
async fn test_a_locked_schedule_delays_only_its_own_runs(pool: PgPool) {
    let db = TestDb::new(pool.clone()).await;
    reconcile(&db, "0 3 1 1 *", 1).await;
    let holder = hold_schedule(&pool, KEY).await;
    sqlx::query(
        "INSERT INTO pgqueue.jobs (queue, name, kind, cron_expr, payload, dedupe_key, result_ttl_ms)
         SELECT 'default', 'report', kind, CASE kind WHEN 'cron' THEN '0 3 1 1 *' END, 'true',
                CASE kind WHEN 'cron' THEN $1 END, 60000
         FROM (SELECT 'cron' AS kind UNION ALL SELECT 'job' FROM generate_series(1, 20)) AS kinds",
    )
    .bind(KEY)
    .execute(&pool)
    .await
    .unwrap();
    let worker = Worker::builder(db.queue.clone())
        .register_job(report)
        .timers(test_timers())
        .poll_interval(Duration::from_millis(20))
        .concurrency(21)
        .build()
        .unwrap();
    let shutdown = CancellationToken::new();
    let run = tokio::spawn(worker.run_until(shutdown.clone()));
    let completed = async |kind: &'static str| {
        sqlx::query_scalar::<_, i64>("SELECT count(*) FROM pgqueue.jobs WHERE kind = $1 AND status = 'complete'")
            .bind(kind)
            .fetch_one(&pool)
            .await
            .unwrap()
    };
    wait_until(Duration::from_secs(15), Duration::from_millis(10), "the plain jobs did not finish", || async {
        completed("job").await == 20
    })
    .await;
    wait_for_lock_waiter(&db, "%pgqueue.finish_cron(%", "the run's finish did not wait for the schedule").await;
    assert_eq!(completed("cron").await, 0);

    holder.rollback().await.unwrap();
    wait_until(Duration::from_secs(15), Duration::from_millis(10), "the run did not finish", || async {
        completed("cron").await == 1
    })
    .await;
    assert!(only_cron(&db.queue).await.last_success_at.is_some());
    stop_run(&shutdown, run).await;
}

/// A run retried by hand has no dedupe key and no attempt to spare, so the sweeper takes it from a live worker once its
/// timeout has passed. Neither its worker nor a custom consumer must wait for a schedule until then and lose the
/// outcome.
#[sqlx::test(migrations = "./migrations")]
async fn test_a_retried_run_finishes_while_its_schedule_stays_locked(pool: PgPool) {
    let db = TestDb::new(pool.clone()).await;
    reconcile(&db, "0 3 1 1 *", 1).await;
    let consumed = claim_run(&db, None).await;
    let holder = hold_schedule(&pool, KEY).await;
    let finished = tokio::time::timeout(Duration::from_secs(5), consumed.finish(JobStatus::Complete, None, None));
    assert!(finished.await.expect("the finish waited for the schedule").unwrap());
    sqlx::query(
        "INSERT INTO pgqueue.jobs (queue, name, kind, cron_expr, payload, result_ttl_ms)
         VALUES ('default', 'report', 'cron', '0 3 1 1 *', 'true', 60000)",
    )
    .execute(&pool)
    .await
    .unwrap();
    let (warnings, _recording) = RecordedEvents::start("message");
    let worker = Worker::builder(db.queue.clone())
        .register_job(report)
        .timers(test_timers())
        .poll_interval(Duration::from_millis(20))
        .build()
        .unwrap();
    let shutdown = CancellationToken::new();
    let run = tokio::spawn(worker.run_until(shutdown.clone()));
    wait_until(Duration::from_secs(15), Duration::from_millis(10), "the run waited for the schedule", || async {
        sqlx::query_scalar::<_, i64>("SELECT count(*) FROM pgqueue.jobs WHERE status = 'complete'")
            .fetch_one(&pool)
            .await
            .unwrap()
            == 2
    })
    .await;
    stop_run(&shutdown, run).await;
    assert_eq!(warnings.matching("its success was not recorded").len(), 1);
    // In its first try, since the pause before another can outlast the sweeper's patience.
    assert_eq!(warnings.matching("failed to finalize job"), Vec::<String>::new());
    holder.rollback().await.unwrap();
    assert_eq!(only_cron(&db.queue).await.last_success_at, None);
}

/// A burst ends once it has failed to record an outcome for its `dequeue_timeout`, and leaves the job to be recovered.
/// A locked schedule must not cost it the outcome of a run that succeeded.
#[sqlx::test(migrations = "./migrations")]
async fn test_a_burst_finishes_a_run_whose_schedule_stays_locked(pool: PgPool) {
    let db = TestDb::new(pool.clone()).await;
    reconcile(&db, "0 3 1 1 *", 1).await;
    let holder = hold_schedule(&pool, KEY).await;
    sqlx::query(
        "INSERT INTO pgqueue.jobs (queue, name, kind, cron_expr, payload, dedupe_key, result_ttl_ms)
         VALUES ('default', 'report', 'cron', '0 3 1 1 *', 'true', $1, 60000)",
    )
    .bind(KEY)
    .execute(&pool)
    .await
    .unwrap();
    let (warnings, _recording) = RecordedEvents::start("message");
    let worker = Worker::builder(db.queue.clone())
        .register_job(report)
        .timers(test_timers())
        .poll_interval(Duration::from_millis(20))
        .burst(true)
        .dequeue_timeout(Duration::from_millis(100))
        .build()
        .unwrap();
    let run = tokio::time::timeout(Duration::from_secs(30), worker.run_until(CancellationToken::new()));
    run.await.expect("the burst did not end").unwrap();
    let completed = sqlx::query_scalar::<_, i64>("SELECT count(*) FROM pgqueue.jobs WHERE status = 'complete'");
    assert_eq!(completed.fetch_one(&pool).await.unwrap(), 1);
    assert_eq!(warnings.matching("its success was not recorded").len(), 1);
    // In its first try, since any failure can be the last that a short `dequeue_timeout` leaves time for.
    assert_eq!(warnings.matching("failed to finalize job"), Vec::<String>::new());
    holder.rollback().await.unwrap();
    assert_eq!(only_cron(&db.queue).await.last_success_at, None);
}

/// A worker that is shutting down has no time to wait for a schedule. It records the run's outcome, which nothing could
/// recover, over the success, and says so. So it does when a timeout of the session's own ends the wait first.
#[sqlx::test(migrations = "./migrations")]
async fn test_a_stopping_worker_finishes_a_run_whose_schedule_is_locked(pool: PgPool) {
    for timeout in [
        ("lock_timeout", "0"),
        ("lock_timeout", "100ms"),
        ("statement_timeout", "300ms"),
    ] {
        let session = pool.connect_options().as_ref().clone().options([timeout]);
        let session = sqlx::postgres::PgPoolOptions::new().max_connections(5).connect_with(session).await.unwrap();
        let db = TestDb::new(session).await;
        reconcile(&db, "0 3 1 1 *", 1).await;
        let holder = hold_schedule(&pool, KEY).await;
        let id = sqlx::query_scalar::<_, Uuid>(
            "INSERT INTO pgqueue.jobs (queue, name, kind, cron_expr, payload, dedupe_key, result_ttl_ms)
             VALUES ('default', 'report', 'cron', '0 3 1 1 *', 'true', $1, 60000)
             RETURNING id",
        )
        .bind(KEY)
        .fetch_one(&pool)
        .await
        .unwrap();
        let (warnings, _recording) = RecordedEvents::start("message");
        let worker = Worker::builder(db.queue.clone())
            .register_job(report)
            .timers(test_timers())
            .poll_interval(Duration::from_millis(20))
            .build()
            .unwrap();
        let shutdown = CancellationToken::new();
        let run = tokio::spawn(worker.run_until(shutdown.clone()));
        wait_for_lock_waiter(&db, "%pgqueue.finish_cron(%", "the run's finish did not wait for the schedule").await;
        stop_run(&shutdown, run).await;
        let status = db.queue.fetch_job(id).await.unwrap().unwrap().status;
        assert_eq!(status, JobStatus::Complete, "with {timeout:?}");
        assert_eq!(warnings.matching("its success was not recorded").len(), 1);
        holder.rollback().await.unwrap();
        assert_eq!(only_cron(&db.queue).await.last_success_at, None);
    }
}

/// A role that may not write a schedule, or read what recording a success needs, can still finish the runs of a cron
/// that another process schedules.
#[sqlx::test(migrations = "./migrations")]
async fn test_a_role_without_schedule_access_finishes_cron_runs(pool: PgPool) {
    let db = TestDb::new(pool.clone()).await;
    reconcile(&db, "0 3 1 1 *", 1).await;
    let admin = crate::admin_url();
    let (server, _) = admin.rsplit_once('/').unwrap();
    let admin = format!("{server}/{}", db.database);
    let client = limited_role_url(&admin, 10).await;
    let limited = TestDb {
        queue: Queue::builder(&client).connect().await.unwrap(),
        pool: pool.clone(),
        database: db.database.clone(),
    };

    let role = crate::role_of(&client);
    for access in [
        String::new(),
        format!(r#"GRANT UPDATE ON pgqueue.cron_schedules TO "{role}""#),
        format!(r#"GRANT SELECT (queue, dedupe_key), UPDATE ON pgqueue.cron_schedules TO "{role}""#),
        format!(
            r#"GRANT SELECT, UPDATE ON pgqueue.cron_schedules TO "{role}";
               ALTER TABLE pgqueue.cron_schedules ENABLE ROW LEVEL SECURITY;
               CREATE POLICY readable ON pgqueue.cron_schedules FOR SELECT USING (true);"#
        ),
        format!(
            r#"GRANT SELECT, UPDATE ON pgqueue.cron_schedules TO "{role}";
               CREATE POLICY refused ON pgqueue.cron_schedules FOR UPDATE USING (true) WITH CHECK (false);"#
        ),
        format!(
            r#"GRANT SELECT, UPDATE ON pgqueue.cron_schedules TO "{role}";
               CREATE TABLE permissions (allowed boolean);
               CREATE POLICY failing ON pgqueue.cron_schedules AS RESTRICTIVE
                   USING (EXISTS (SELECT FROM permissions WHERE allowed));"#
        ),
    ] {
        let grants = format!(r#"REVOKE ALL ON pgqueue.cron_schedules FROM "{role}"; {access}"#);
        sqlx::raw_sql(sqlx::AssertSqlSafe(grants)).execute(&pool).await.unwrap();
        // A scheduled run, and one retried by hand.
        for key in [Some(KEY), None] {
            let finished = claim_run(&limited, key).await.finish(JobStatus::Complete, None, None).await;
            assert!(finished.unwrap_or_else(|error| panic!("{access:?}, {key:?}: {error}")));
            let attempt = claim_run(&limited, key).await;
            let finished = sqlx::query(
                "SELECT * FROM pgqueue.finish_batch(ARRAY[$1], ARRAY['complete'], ARRAY['1'], ARRAY[NULL::text],
                     ARRAY[1], $2, 'default', 'swept', '\"swept\"', 'done', NULL)",
            )
            .bind(attempt.job().id)
            .bind(attempt.job().worker_id)
            .execute(limited.queue.pool())
            .await
            .unwrap_or_else(|error| panic!("{access:?}, {key:?}: {error}"));
            assert_eq!(finished.rows_affected(), 1, "{access:?}, {key:?}");
        }
        assert_eq!(only_cron(&db.queue).await.last_success_at, None, "{access:?}");
    }
}
