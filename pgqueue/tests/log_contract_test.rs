//! The log lines that production alerts match exactly. They are a public contract: a change to one's target, level,
//! message, listed fields or enclosing span silently turns somebody's alert off, so it needs a breaking release.

use std::sync::{Arc, Mutex};
use std::time::Duration;

use pgqueue::__test_support::WorkerShutdownTimeouts;
use pgqueue::{CronMisfirePolicy, CronOptions, Queue, Worker};
use serde_json::{Map, Value, json};
use sqlx::PgPool;
use tokio_util::sync::CancellationToken;
use tracing_subscriber::filter::LevelFilter;
use tracing_subscriber::layer::{Context, SubscriberExt};
use uuid::Uuid;

use crate::cron_test::{set_cron_due, wait_for_schedule};
use crate::worker_test::{
    SilenceableRelay, hold_commits, relayed_queue_named, release_commits, roll_back_the_held_commit,
    wait_for_held_commits,
};
use crate::{EnqueueResultTestExt, QueueProtocolTestExt, TestDb, stop_run, test_timers, wait_until, with_config};

#[pgqueue::job]
async fn contract_job(succeed: bool) -> anyhow::Result<()> {
    anyhow::ensure!(succeed, "told to fail");
    Ok(())
}

/// The fields of a span or an event with the types a JSON log formatter gives them.
#[derive(Clone, Default)]
struct Fields(Map<String, Value>);

impl tracing::field::Visit for Fields {
    fn record_bool(&mut self, field: &tracing::field::Field, value: bool) {
        self.0.insert(field.name().to_owned(), json!(value));
    }

    fn record_u64(&mut self, field: &tracing::field::Field, value: u64) {
        self.0.insert(field.name().to_owned(), json!(value));
    }

    fn record_str(&mut self, field: &tracing::field::Field, value: &str) {
        self.0.insert(field.name().to_owned(), json!(value));
    }

    fn record_debug(&mut self, field: &tracing::field::Field, value: &dyn std::fmt::Debug) {
        self.0.insert(field.name().to_owned(), json!(format!("{value:?}")));
    }
}

/// One event as a JSON log formatter writes it.
#[derive(Clone)]
pub(crate) struct Line {
    target: String,
    level: tracing::Level,
    pub(crate) fields: Map<String, Value>,
    /// The enclosing spans' names and fields, outermost first.
    spans: Vec<(&'static str, Map<String, Value>)>,
}

#[derive(Clone, Default)]
pub(crate) struct Lines(Arc<Mutex<Vec<Line>>>);

impl Lines {
    /// Records what this thread logs, and what the tasks a test spawns log: `#[sqlx::test]` runs them all on it.
    pub(crate) fn start() -> (Self, tracing::subscriber::DefaultGuard) {
        Self::start_at(LevelFilter::TRACE)
    }

    /// [`Self::start`] for an application that keeps only what `filter` lets through.
    fn start_at(filter: LevelFilter) -> (Self, tracing::subscriber::DefaultGuard) {
        let lines = Self::default();
        let subscriber = tracing_subscriber::registry().with(filter).with(lines.clone());
        (lines, tracing::subscriber::set_default(subscriber))
    }

    /// The lines that say exactly `message`.
    pub(crate) fn saying(&self, message: &str) -> Vec<Line> {
        let lines = self.0.lock().unwrap();
        lines.iter().filter(|line| line.fields.get("message") == Some(&json!(message))).cloned().collect()
    }

    /// Whether a field of any line has `text` in it.
    pub(crate) fn mention(&self, text: &str) -> bool {
        let lines = self.0.lock().unwrap();
        lines.iter().flat_map(|line| line.fields.values()).any(|value| value.to_string().contains(text))
    }

    /// Waits until exactly `count` lines say `message`.
    pub(crate) async fn wait_for(&self, message: &str, count: usize) {
        let missing = format!("{message:?} was not logged {count} times");
        wait_until(Duration::from_secs(15), Duration::from_millis(5), &missing, || async {
            self.saying(message).len() == count
        })
        .await;
    }
}

/// What becomes of a worker or its connections while a commit that [`hold_commits`] holds up is under way. In each case
/// the server goes through with it.
#[derive(Clone, Copy, Debug, PartialEq)]
enum MidCommit {
    Nothing,
    ConnectionsAreCut,
    /// The server takes no new ones for a moment either, as in a failover.
    ConnectionsAreCutAndRefused,
    ConnectionsGoSilent,
    /// The pass that commits is cut off before the worker would give up on a silent connection.
    ConnectionsGoSilentLateInAPass,
    ProxyLosesItsServer,
    WorkerIsStopped,
}

impl MidCommit {
    const ALL: [Self; 7] = [
        Self::Nothing,
        Self::ConnectionsAreCut,
        Self::ConnectionsAreCutAndRefused,
        Self::ConnectionsGoSilent,
        Self::ConnectionsGoSilentLateInAPass,
        Self::ProxyLosesItsServer,
        Self::WorkerIsStopped,
    ];

    /// A queue for it to happen to.
    async fn queue(self, pool: &PgPool, name: &str) -> (SilenceableRelay, Queue) {
        let (relay, queue) = relayed_queue_named(pool, 4, name).await;
        if self == Self::ConnectionsGoSilent {
            pgqueue::__test_support::set_io_timeout(&queue, Duration::from_millis(200));
        }
        (relay, queue)
    }

    /// How long a pass that it happens in may take. In the short one, the first of two commits gets half of it, the
    /// second half of the rest, and either needs a second more for the pool's other silent connections.
    fn pass_timeout(self) -> Duration {
        Duration::from_secs(if self == Self::ConnectionsGoSilentLateInAPass { 16 } else { 60 })
    }

    async fn happen(self, pool: &PgPool, relay: &SilenceableRelay, shutdown: &CancellationToken) {
        let committing = wait_for_held_commits(pool, 1).await;
        let connected: Vec<i32> =
            sqlx::query_scalar("SELECT pid FROM pg_stat_activity WHERE datname = current_database()")
                .fetch_all(pool)
                .await
                .unwrap();
        let opened = relay.opened_connections();
        match self {
            Self::Nothing => {}
            Self::ConnectionsAreCut => relay.cut_open_connections(),
            Self::ConnectionsAreCutAndRefused => {
                relay.refuse_new_connections();
                relay.cut_open_connections();
            }
            Self::ConnectionsGoSilent | Self::ConnectionsGoSilentLateInAPass => relay.silence_open_connections(),
            Self::ProxyLosesItsServer => relay.lose_server(),
            Self::WorkerIsStopped => {
                shutdown.cancel();
                // Long enough for the worker to give up on the commit, if it would.
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
        }
        release_commits(pool).await;
        if self == Self::ConnectionsAreCutAndRefused {
            wait_until(
                Duration::from_secs(10),
                Duration::from_millis(5),
                "no connection was refused twice",
                || async { relay.opened_connections() >= opened + 2 },
            )
            .await;
            relay.relay_new_connections();
        }
        if matches!(self, Self::ConnectionsGoSilent | Self::ConnectionsGoSilentLateInAPass) {
            // By the time the worker notices, others may have run a job that was committed, and deleted it.
            wait_until(Duration::from_secs(10), Duration::from_millis(5), "the commit did not end", || async {
                sqlx::query_scalar::<_, bool>(
                    "SELECT count(*) = 0 FROM pg_stat_activity WHERE pid = ANY($1) AND backend_xid IS NOT NULL",
                )
                .bind(&committing)
                .fetch_one(pool)
                .await
                .unwrap()
            })
            .await;
            sqlx::query("DELETE FROM pgqueue.jobs WHERE status = 'queued'").execute(pool).await.unwrap();
            // Whatever else went silent in the middle of a transaction, such as a heartbeat, would hold its locks for
            // half a minute, and the worker's shutdown with them.
            sqlx::query(
                "SELECT pg_terminate_backend(pid) FROM pg_stat_activity
                 WHERE pid = ANY($1) AND xact_start IS NOT NULL AND pid <> pg_backend_pid()",
            )
            .bind(&connected)
            .execute(pool)
            .await
            .unwrap();
        }
    }
}

/// Gives a stopping worker time for the slow commits, even on a busy machine.
const PATIENT_SHUTDOWN: Duration = Duration::from_secs(10);

impl<S> tracing_subscriber::layer::Layer<S> for Lines
where
    S: tracing::Subscriber + for<'a> tracing_subscriber::registry::LookupSpan<'a>,
{
    fn on_new_span(&self, attrs: &tracing::span::Attributes<'_>, id: &tracing::span::Id, ctx: Context<'_, S>) {
        let mut fields = Fields::default();
        attrs.record(&mut fields);
        ctx.span(id).unwrap().extensions_mut().insert(fields);
    }

    fn on_event(&self, event: &tracing::Event<'_>, ctx: Context<'_, S>) {
        let mut fields = Fields::default();
        event.record(&mut fields);
        let spans = ctx.event_scope(event).into_iter().flat_map(|scope| scope.from_root());
        self.0.lock().unwrap().push(Line {
            target: event.metadata().target().to_owned(),
            level: *event.metadata().level(),
            fields: fields.0,
            spans: spans
                .map(|span| (span.name(), span.extensions().get::<Fields>().cloned().unwrap_or_default().0))
                .collect(),
        });
    }
}

#[sqlx::test(migrations = "./migrations")]
async fn test_a_failed_job_logs_its_contract_line(pool: PgPool) {
    let db = TestDb::new(pool).await;
    // Whatever the application keeps of the line's level, it keeps the span that says which job failed.
    for filter in [LevelFilter::TRACE, LevelFilter::ERROR] {
        db.queue.enqueue(contract_job::job(false)).await.unwrap().unwrap();
        let (lines, _recording) = Lines::start_at(filter);
        let worker = Worker::builder(db.queue.clone())
            .register_job(contract_job)
            .timers(test_timers())
            .burst(true)
            .dequeue_timeout(Duration::from_millis(50))
            .build()
            .unwrap();
        worker.run_until(CancellationToken::new()).await.unwrap();

        let logged = lines.saying("job failed");
        assert_eq!(logged.len(), 1);
        assert_eq!((&*logged[0].target, logged[0].level), ("pgqueue::worker", tracing::Level::ERROR));
        let (span, fields) = logged[0].spans.last().expect("the line is inside a span");
        assert_eq!((*span, &fields["job.name"]), ("job.run", &json!("contract_job")));
    }
}

/// Whatever happens as the publication is committed, since no later pass finds the occurrence due.
#[sqlx::test(migrations = "./migrations")]
async fn test_a_published_cron_occurrence_logs_its_contract_line(pool: PgPool) {
    hold_commits(&pool, "TG_OP = 'INSERT'").await;
    let bursts = [false, true].into_iter().flat_map(|burst| MidCommit::ALL.map(|event| (burst, event)));
    for (burst, event) in bursts {
        let queue_name = format!("{event:?}-{burst}");
        let (relay, queue) = event.queue(&pool, &queue_name).await;
        let build = |burst: bool| {
            let worker = Worker::builder(queue.clone())
                .schedule_cron_with_options(
                    "0 3 1 1 *",
                    contract_job::job(true).dedupe_key("contract"),
                    CronOptions { revision: 1, misfire: CronMisfirePolicy::FireOnce },
                )
                .timers(test_timers());
            let worker = if burst { worker.burst(true).dequeue_timeout(Duration::from_millis(50)) } else { worker };
            let worker = pgqueue::__test_support::worker_cron_pass_timeout(worker, event.pass_timeout());
            let timeouts =
                WorkerShutdownTimeouts { shutdown_step: PATIENT_SHUTDOWN, ..WorkerShutdownTimeouts::default() };
            pgqueue::__test_support::worker_shutdown_timeouts(worker, timeouts).build().unwrap()
        };
        // Stores the schedule, of which nothing is due yet.
        build(true).run_until(CancellationToken::new()).await.unwrap();
        set_cron_due(&pool, &queue_name, "contract", None).await;

        let (lines, _recording) = Lines::start();
        let shutdown = CancellationToken::new();
        let run = tokio::spawn(build(burst).run_until(shutdown.clone()));
        event.happen(&pool, &relay, &shutdown).await;
        lines.wait_for("published cron occurrence", 1).await;
        stop_run(&shutdown, run).await;

        let logged = lines.saying("published cron occurrence");
        assert_eq!(logged.len(), 1);
        assert_eq!((&*logged[0].target, logged[0].level), ("pgqueue::worker", tracing::Level::INFO));
        assert_eq!(logged[0].fields["cron"], json!("contract_job"));
    }
}

/// A session that the server ends in the middle of a commit published nothing. The pass that repeats it logs its own.
#[sqlx::test(migrations = "./migrations")]
async fn test_a_publication_that_was_rolled_back_is_not_logged(pool: PgPool) {
    hold_commits(&pool, "TG_OP = 'INSERT'").await;
    let db = TestDb::new(pool.clone()).await;
    let worker = Worker::builder(db.queue.clone())
        .schedule_cron_with_options(
            "0 3 1 1 *",
            contract_job::job(true).dedupe_key("contract"),
            CronOptions { revision: 1, misfire: CronMisfirePolicy::FireOnce },
        )
        .timers(test_timers())
        .build()
        .unwrap();
    let (lines, _recording) = Lines::start();
    let shutdown = CancellationToken::new();
    let run = tokio::spawn(worker.run_until(shutdown.clone()));
    wait_for_schedule(&pool, db.queue.name(), "contract").await;
    set_cron_due(&pool, db.queue.name(), "contract", None).await;
    roll_back_the_held_commit(&pool).await;
    lines.wait_for("published cron occurrence", 1).await;
    stop_run(&shutdown, run).await;

    let published: Uuid = sqlx::query_scalar("SELECT id FROM pgqueue.jobs").fetch_one(&pool).await.unwrap();
    let logged = lines.saying("published cron occurrence");
    assert_eq!(logged.iter().map(|line| &line.fields["job.id"]).collect::<Vec<_>>(), [&json!(published)]);
}

/// Leaves `queue` with two jobs of a worker that is gone, of which the sweeper retries one and aborts the other.
async fn leave_jobs_stuck(pool: &PgPool, queue: &Queue) {
    for (name, max_attempts) in [("sweep-retried", 2), ("sweep-aborted", 1)] {
        let stuck = with_config(name, |config| {
            config.max_attempts = max_attempts;
            config.timeout = Some(Duration::from_millis(20));
        });
        queue.enqueue_raw(stuck).await.unwrap().unwrap();
    }
    assert_eq!(queue.dequeue(2, Uuid::now_v7()).await.unwrap().len(), 2);
    sqlx::query("UPDATE pgqueue.jobs SET started_at = now() - interval '1 minute' WHERE queue = $1")
        .bind(queue.name())
        .execute(pool)
        .await
        .unwrap();
}

/// Whatever happens as a recovery is committed, since no later pass finds the job stuck.
#[sqlx::test(migrations = "./migrations")]
async fn test_a_swept_job_logs_its_contract_line(pool: PgPool) {
    hold_commits(&pool, "OLD.status = 'aborting'").await;
    for event in MidCommit::ALL {
        let (relay, queue) = event.queue(&pool, &format!("{event:?}")).await;
        leave_jobs_stuck(&pool, &queue).await;
        let mut sweeper = pgqueue::__test_support::sweeper_pass_deadline(queue.sweeper(), event.pass_timeout());
        let worker = Worker::builder(queue).register_job(contract_job).timers(test_timers());
        let timeouts = WorkerShutdownTimeouts { shutdown_step: PATIENT_SHUTDOWN, ..WorkerShutdownTimeouts::default() };
        let worker = pgqueue::__test_support::worker_shutdown_timeouts(worker, timeouts).build().unwrap();

        let (lines, _recording) = Lines::start();
        let shutdown = CancellationToken::new();
        let stopping = shutdown.clone();
        let sweeping = tokio::spawn(async move {
            // A worker's own passes are never this short.
            if event == MidCommit::ConnectionsGoSilentLateInAPass {
                let _ = sweeper.sweep().await;
            } else {
                pgqueue::__test_support::run_worker_sweeper(worker, stopping, Duration::from_secs(60)).await;
            }
        });
        for batch in 0..2 {
            lines.wait_for("swept stuck job", batch).await;
            event.happen(&pool, &relay, &shutdown).await;
        }
        lines.wait_for("swept stuck job", 2).await;
        shutdown.cancel();
        tokio::time::timeout(Duration::from_secs(20), sweeping).await.expect("the sweeper did not stop").unwrap();

        let logged = lines.saying("swept stuck job");
        for line in &logged {
            assert_eq!((&*line.target, line.level), ("pgqueue::sweeper", tracing::Level::WARN));
        }
        // A boolean and not its text, which a filter on `retried = false` would not match.
        let fields = logged.iter().map(|line| (&line.fields["job.name"], &line.fields["retried"])).collect::<Vec<_>>();
        assert_eq!(
            fields,
            [
                (&json!("sweep-retried"), &json!(true)),
                (&json!("sweep-aborted"), &json!(false))
            ],
            "{event:?}"
        );
    }
}

/// A session that the server ends in the middle of a commit recovered nothing. The pass goes on with its other batch,
/// and the pass that repeats the recovery logs its own.
#[sqlx::test(migrations = "./migrations")]
async fn test_a_recovery_that_was_rolled_back_is_not_logged(pool: PgPool) {
    hold_commits(&pool, "OLD.status = 'aborting'").await;
    let db = TestDb::new(pool.clone()).await;
    leave_jobs_stuck(&pool, &db.queue).await;
    let (lines, _recording) = Lines::start();
    let mut sweeper = db.queue.sweeper();
    let (failed, ()) = tokio::join!(sweeper.sweep(), roll_back_the_held_commit(&pool));
    failed.expect_err("the commit was rolled back");
    let logged = || {
        let lines = lines.saying("swept stuck job");
        lines.iter().map(|line| line.fields["job.name"].clone()).collect::<Vec<_>>()
    };
    assert_eq!(logged(), ["sweep-aborted"]);

    assert_eq!(sweeper.sweep().await.unwrap().swept.len(), 1);
    assert_eq!(logged(), ["sweep-aborted", "sweep-retried"]);
    sweeper.release().await;
}

#[sqlx::test(migrations = "./migrations")]
async fn test_a_swept_job_logs_its_contract_line_even_if_the_pass_then_fails(pool: PgPool) {
    let db = TestDb::new(pool.clone()).await;
    leave_jobs_stuck(&pool, &db.queue).await;
    sqlx::raw_sql(
        "CREATE FUNCTION refuse() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RAISE EXCEPTION 'refused'; END $$;
         CREATE TRIGGER refuse BEFORE UPDATE ON pgqueue.jobs FOR EACH ROW WHEN (NEW.status = 'aborted')
         EXECUTE FUNCTION refuse()",
    )
    .execute(&pool)
    .await
    .unwrap();
    let (lines, _recording) = Lines::start();
    db.queue.sweeper().sweep().await.expect_err("the abort is refused");

    let logged = lines.saying("swept stuck job");
    assert_eq!(logged.len(), 1);
    assert_eq!(logged[0].fields["job.name"], json!("sweep-retried"));
}

#[sqlx::test(migrations = "./migrations")]
async fn test_an_unreadable_claim_logs_its_contract_line(pool: PgPool) {
    let db = TestDb::new(pool.clone()).await;
    // Nested past what serde_json reads, which PostgreSQL stores all the same.
    sqlx::query(
        "INSERT INTO pgqueue.jobs (queue, name, payload)
         VALUES ('default', 'unreadable', (repeat('[', 200) || repeat(']', 200))::jsonb)",
    )
    .execute(&pool)
    .await
    .unwrap();
    let (lines, _recording) = Lines::start();
    assert!(db.queue.dequeue(1, Uuid::now_v7()).await.unwrap().is_empty());

    let logged = lines.saying("failed a claimed job whose stored JSON this client cannot read");
    assert_eq!(logged.len(), 1);
    assert_eq!((&*logged[0].target, logged[0].level), ("pgqueue::database", tracing::Level::WARN));
}
