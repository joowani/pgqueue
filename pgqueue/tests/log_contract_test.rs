//! The log lines that production alerts match exactly. They are a public contract: a change to one's target, level,
//! message, listed fields or enclosing span silently turns somebody's alert off, so it needs a breaking release.

use std::sync::{Arc, Mutex};
use std::time::Duration;

use pgqueue::{CronMisfirePolicy, CronOptions, Worker, WorkerTimers};
use serde_json::{Map, Value, json};
use sqlx::PgPool;
use tokio_util::sync::CancellationToken;
use tracing_subscriber::layer::{Context, SubscriberExt};
use uuid::Uuid;

use crate::cron_test::{set_cron_due, wait_for_schedule};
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

    fn record_str(&mut self, field: &tracing::field::Field, value: &str) {
        self.0.insert(field.name().to_owned(), json!(value));
    }

    fn record_debug(&mut self, field: &tracing::field::Field, value: &dyn std::fmt::Debug) {
        self.0.insert(field.name().to_owned(), json!(format!("{value:?}")));
    }
}

/// One event as a JSON log formatter writes it.
#[derive(Clone)]
struct Line {
    target: String,
    level: tracing::Level,
    fields: Map<String, Value>,
    /// The enclosing spans' names and fields, outermost first.
    spans: Vec<(&'static str, Map<String, Value>)>,
}

#[derive(Clone, Default)]
struct Lines(Arc<Mutex<Vec<Line>>>);

impl Lines {
    /// Records what this thread logs, and what the tasks a test spawns log: `#[sqlx::test]` runs them all on it.
    fn start() -> (Self, tracing::subscriber::DefaultGuard) {
        let lines = Self::default();
        let guard = tracing::subscriber::set_default(tracing_subscriber::registry().with(lines.clone()));
        (lines, guard)
    }

    /// The lines that say exactly `message`.
    fn saying(&self, message: &str) -> Vec<Line> {
        let lines = self.0.lock().unwrap();
        lines.iter().filter(|line| line.fields.get("message") == Some(&json!(message))).cloned().collect()
    }
}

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
    db.queue.enqueue(contract_job::job(false)).await.unwrap().unwrap();
    let (lines, _recording) = Lines::start();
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

#[sqlx::test(migrations = "./migrations")]
async fn test_a_published_cron_occurrence_logs_its_contract_line(pool: PgPool) {
    let db = TestDb::new(pool.clone()).await;
    let (lines, _recording) = Lines::start();
    let worker = Worker::builder(db.queue.clone())
        .schedule_cron_with_options(
            "0 3 1 1 *",
            contract_job::job(true).dedupe_key("contract"),
            CronOptions { revision: 1, misfire: CronMisfirePolicy::FireOnce },
        )
        .timers(WorkerTimers { schedule: Duration::from_millis(40), ..test_timers() })
        .build()
        .unwrap();
    let shutdown = CancellationToken::new();
    let run = tokio::spawn(worker.run_until(shutdown.clone()));
    wait_for_schedule(&pool, db.queue.name(), "contract").await;
    set_cron_due(&pool, db.queue.name(), "contract", None).await;
    wait_until(Duration::from_secs(15), Duration::from_millis(10), "the publication was not logged", || async {
        !lines.saying("published cron occurrence").is_empty()
    })
    .await;
    stop_run(&shutdown, run).await;

    let logged = lines.saying("published cron occurrence");
    assert_eq!(logged.len(), 1);
    assert_eq!((&*logged[0].target, logged[0].level), ("pgqueue::worker", tracing::Level::INFO));
    assert_eq!(logged[0].fields["cron"], json!("contract_job"));
}

#[sqlx::test(migrations = "./migrations")]
async fn test_a_swept_job_logs_its_contract_line(pool: PgPool) {
    let db = TestDb::new(pool.clone()).await;
    for (name, max_attempts) in [("sweep-retried", 2), ("sweep-aborted", 1)] {
        let stuck = with_config(name, |config| {
            config.max_attempts = max_attempts;
            config.timeout = Some(Duration::from_millis(20));
        });
        db.queue.enqueue_raw(stuck).await.unwrap().unwrap();
    }
    assert_eq!(db.queue.dequeue(2, Uuid::now_v7()).await.unwrap().len(), 2);
    sqlx::query("UPDATE pgqueue.jobs SET started_at = now() - interval '1 minute'").execute(&pool).await.unwrap();
    let (lines, _recording) = Lines::start();
    assert_eq!(db.queue.sweeper().sweep().await.unwrap().swept.len(), 2);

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
        ]
    );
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
