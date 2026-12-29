//! The link from each attempt's span to the span that enqueued its job.

use std::sync::{Arc, Mutex};
use std::time::Duration;

use opentelemetry::Context;
use opentelemetry::trace::{
    SpanContext, SpanId, TraceContextExt, TraceFlags, TraceId, TraceState, TracerProvider as _,
};
use opentelemetry_sdk::trace::{
    InMemorySpanExporter, InMemorySpanExporterBuilder, Sampler, SdkTracerProvider, SpanData,
};
use pgqueue::{CronMisfirePolicy, CronOptions, JobContext, JobState, JobStatus, Queue, Worker, WorkerTimers};
use serde_json::{Value, json};
use sqlx::PgPool;
use tokio_util::sync::CancellationToken;
use tracing::Instrument;
use tracing_opentelemetry::OpenTelemetrySpanExt;
use tracing_subscriber::layer::SubscriberExt;
use uuid::Uuid;

use crate::cron_test::{set_cron_due, wait_for_schedule};
use crate::{EnqueueResultTestExt, TestDb, leased_consumer, stop_run, test_timers, wait_until};

/// The `meta` each attempt's handler saw.
type SeenMeta = JobState<Arc<Mutex<Vec<Value>>>>;

/// Fails its first `failures` attempts.
#[pgqueue::job(max_attempts = 3, retry_delay_ms = 0)]
async fn traced(failures: u32, ctx: JobContext, seen: SeenMeta) -> anyhow::Result<()> {
    seen.0.lock().unwrap().push(ctx.job().meta.clone());
    anyhow::ensure!(ctx.attempt() > failures, "told to fail");
    Ok(())
}

/// Exports this thread's spans to memory, those of the tasks a test spawns included: `#[sqlx::test]` runs them all on
/// this thread.
struct Exported {
    spans: InMemorySpanExporter,
    _provider: SdkTracerProvider,
    _recording: tracing::subscriber::DefaultGuard,
}

impl Exported {
    fn start() -> Self {
        let spans = InMemorySpanExporterBuilder::new().build();
        // Set here, or the `OTEL_*` variables of the environment would decide them.
        let provider = SdkTracerProvider::builder()
            .with_simple_exporter(spans.clone())
            .with_sampler(Sampler::AlwaysOn)
            .with_max_links_per_span(8)
            .build();
        let layer = tracing_opentelemetry::layer().with_tracer(provider.tracer("test"));
        let recording = tracing::subscriber::set_default(tracing_subscriber::registry().with(layer));
        Self { spans, _provider: provider, _recording: recording }
    }

    /// The ended `job.run` spans, oldest first.
    fn attempts(&self) -> Vec<SpanData> {
        self.spans.get_finished_spans().unwrap().into_iter().filter(|span| span.name == "job.run").collect()
    }
}

/// A span like the one an HTTP server opens for a request that carries a trace of its caller's.
fn request() -> (tracing::Span, SpanContext) {
    let caller = SpanContext::new(
        TraceId::from_hex("0af7651916cd43dd8448eb211c80319c").unwrap(),
        SpanId::from_hex("b7ad6b7169203331").unwrap(),
        TraceFlags::SAMPLED,
        true,
        TraceState::from_key_value([("vendor", "a"), ("other", "b")]).unwrap(),
    );
    let span = tracing::info_span!("request");
    span.set_parent(Context::new().with_remote_span_context(caller)).unwrap();
    let context = span.context().span().span_context().clone();
    assert!(context.is_valid());
    (span, context)
}

fn saved(context: &SpanContext) -> Value {
    json!({
        "traceparent": format!("00-{}-{}-01", context.trace_id(), context.span_id()),
        "tracestate": "vendor=a,other=b",
    })
}

async fn stored_meta(queue: &Queue, id: Uuid) -> Value {
    queue.fetch_job(id).await.unwrap().unwrap().meta
}

/// Runs everything queued.
async fn run_all(queue: &Queue) -> Vec<Value> {
    let seen = Arc::new(Mutex::new(Vec::new()));
    let worker = Worker::builder(queue.clone())
        .register_job(traced)
        .state(seen.clone())
        .timers(test_timers())
        .poll_interval(Duration::from_millis(20))
        .burst(true)
        .dequeue_timeout(Duration::from_millis(300))
        .build()
        .unwrap();
    worker.run_until(CancellationToken::new()).await.unwrap();
    std::mem::take(&mut *seen.lock().unwrap())
}

/// Every way to enqueue saves the caller's context, and every attempt links to it without joining its trace.
#[sqlx::test(migrations = "./migrations")]
async fn test_each_attempt_links_to_the_request_that_enqueued_its_job(pool: PgPool) {
    let exported = Exported::start();
    let db = TestDb::new(pool.clone()).await;
    let (span, context) = request();
    let queue = &db.queue;
    let ids = async {
        let mut ids = vec![queue.enqueue(traced::job(1).meta(json!({ "tenant": 7 }))).await.unwrap().unwrap().id()];
        for enqueued in queue.enqueue_batch([traced::job(0), traced::job(0).dedupe_key("keyed")]).await.unwrap() {
            ids.push(enqueued.unwrap().id());
        }
        let mut transaction = pool.begin().await.unwrap();
        ids.push(queue.enqueue_in(&mut transaction, traced::job(0)).await.unwrap().unwrap().id());
        for enqueued in queue.enqueue_batch_in(&mut transaction, [traced::job(0)]).await.unwrap() {
            ids.push(enqueued.unwrap().id());
        }
        transaction.commit().await.unwrap();
        // No worker runs yet, so the wait ends only once its job is seen stored.
        tokio::select! {
            result = queue.enqueue_and_wait(traced::job(0), None) => panic!("no worker ran the job: {result:?}"),
            () = wait_until(Duration::from_secs(15), Duration::from_millis(10), "no awaited job was stored", || async {
                let jobs = sqlx::query_scalar::<_, i64>("SELECT count(*) FROM pgqueue.jobs").fetch_one(&pool);
                jobs.await.unwrap() == ids.len() as i64 + 1
            }) => {}
        }
        ids
    }
    .instrument(span)
    .await;
    assert_eq!(stored_meta(queue, ids[0]).await, json!({ "tenant": 7, "pgqueue:trace": saved(&context) }));
    let stored = sqlx::query_scalar::<_, Value>("SELECT meta -> 'pgqueue:trace' FROM pgqueue.jobs")
        .fetch_all(&pool)
        .await
        .unwrap();
    assert_eq!(stored, vec![saved(&context); ids.len() + 1]);

    let seen = run_all(queue).await;
    let attempts = exported.attempts();
    assert_eq!(attempts.len(), stored.len() + 1, "one job ran twice");
    for attempt in &attempts {
        let links = attempt.links.iter().map(|link| &link.span_context).collect::<Vec<_>>();
        assert_eq!(links.len(), 1, "{attempt:?}");
        assert_eq!((links[0].trace_id(), links[0].span_id()), (context.trace_id(), context.span_id()));
        assert_eq!(links[0].trace_state().header(), "vendor=a,other=b");
        assert_ne!(attempt.span_context.trace_id(), context.trace_id(), "the attempt joined the request's trace");
        assert_ne!(attempt.parent_span_id, context.span_id());
    }
    assert_eq!(seen.iter().filter(|meta| **meta == json!({ "tenant": 7 })).count(), 2, "{seen:?}");
    assert_eq!(seen.iter().filter(|meta| **meta == json!({})).count(), stored.len() - 1, "{seen:?}");
}

/// A context in `meta` copied from a stored job names the request that enqueued that job, not this one.
#[sqlx::test(migrations = "./migrations")]
async fn test_an_enqueue_does_not_keep_a_copied_context(pool: PgPool) {
    let exported = Exported::start();
    let db = TestDb::new(pool.clone()).await;
    let (span, context) = request();
    let first = db.queue.enqueue(traced::job(0).meta(json!({ "tenant": 7 }))).instrument(span).await.unwrap();
    let copied = stored_meta(&db.queue, first.unwrap().id()).await;
    assert_eq!(copied, json!({ "tenant": 7, "pgqueue:trace": saved(&context) }));

    let again = db.queue.enqueue(traced::job(0).meta(copied.clone())).await.unwrap().unwrap().id();
    assert_eq!(stored_meta(&db.queue, again).await, json!({ "tenant": 7 }));
    let batch = db.queue.enqueue_batch([traced::job(0).meta(copied)]).await.unwrap();
    for enqueued in batch {
        assert_eq!(stored_meta(&db.queue, enqueued.unwrap().id()).await, json!({ "tenant": 7 }));
    }
    assert_eq!(run_all(&db.queue).await, vec![json!({ "tenant": 7 }); 3]);
    assert_eq!(exported.attempts().iter().map(|attempt| attempt.links.len()).sum::<usize>(), 1);
}

/// Tracing never changes a caller's own `meta` or refuses a job.
#[sqlx::test(migrations = "./migrations")]
async fn test_an_enqueue_without_a_context_or_room_for_one_stores_meta_as_given(pool: PgPool) {
    let exported = Exported::start();
    let db = TestDb::new(pool.clone()).await;
    let outside = db.queue.enqueue(traced::job(0)).await.unwrap().unwrap().id();
    assert_eq!(stored_meta(&db.queue, outside).await, json!({}));

    let (span, _) = request();
    // One byte short of the limit, counting the quotes, the braces, the key and its colon.
    let full = json!({ "full": "x".repeat(pgqueue::__test_support::max_json_document_bytes() - 11) });
    for meta in [Value::Null, json!([1, 2]), json!("text"), json!(7), full] {
        let id =
            db.queue.enqueue(traced::job(0).meta(meta.clone())).instrument(span.clone()).await.unwrap().unwrap().id();
        assert!(stored_meta(&db.queue, id).await == meta, "the stored meta differs");
        let batch = db.queue.enqueue_batch([traced::job(0).meta(meta.clone())]).instrument(span.clone()).await.unwrap();
        for enqueued in batch {
            assert!(stored_meta(&db.queue, enqueued.unwrap().id()).await == meta, "the stored meta differs");
        }
    }
    assert_eq!(run_all(&db.queue).await.len(), 11);
    assert!(exported.attempts().iter().all(|attempt| attempt.links.is_empty()));
}

/// A deduplicated enqueue changes nothing about the job it found, and a retry by hand still belongs to the request that
/// first asked for the job.
#[sqlx::test(migrations = "./migrations")]
async fn test_a_job_keeps_the_context_of_its_first_enqueue(pool: PgPool) {
    let _exported = Exported::start();
    let db = TestDb::new(pool.clone()).await;
    let (first, context) = request();
    let (second, _) = request();
    let id = db.queue.enqueue(traced::job(0).dedupe_key("same")).instrument(first).await.unwrap().unwrap().id();
    let again = async {
        let single = db.queue.enqueue(traced::job(0).dedupe_key("same")).await.unwrap();
        let batch = db.queue.enqueue_batch([traced::job(0).dedupe_key("same")]).await.unwrap();
        single.is_deduplicated() && batch.iter().all(|enqueued| enqueued.is_deduplicated())
    };
    assert!(again.instrument(second.clone()).await);
    assert_eq!(stored_meta(&db.queue, id).await, json!({ "pgqueue:trace": saved(&context) }));

    let attempt = leased_consumer(&db.queue, Uuid::now_v7()).await.dequeue(1).await.unwrap().remove(0);
    assert!(attempt.finish(JobStatus::Failed, None, Some("broken")).await.unwrap());
    let retry = db.queue.retry_job_occurrence(id, "fixed").instrument(second).await.unwrap().unwrap();
    assert_eq!(stored_meta(&db.queue, retry).await, json!({ "pgqueue:trace": saved(&context) }));
}

/// A cron belongs to no request, even when its worker is built and run inside a span or its `meta` was copied from a
/// job that did. A context in the definition would make every start conflict with the one before.
#[sqlx::test(migrations = "./migrations")]
async fn test_a_cron_stores_no_context(pool: PgPool) {
    let exported = Exported::start();
    let db = TestDb::new(pool.clone()).await;
    for start in 0..2 {
        let (span, context) = request();
        let worker = span.in_scope(|| {
            let meta = json!({ "tenant": 7, "pgqueue:trace": saved(&context) });
            Worker::builder(db.queue.clone())
                .schedule_cron_with_options(
                    "0 3 1 1 *",
                    traced::job(0).dedupe_key("cron").meta(meta),
                    CronOptions {
                        revision: 1,
                        misfire: CronMisfirePolicy::Skip { grace: Some(Duration::from_secs(60)) },
                    },
                )
                .state(Arc::new(Mutex::new(Vec::<Value>::new())))
                .timers(WorkerTimers { schedule: Duration::from_millis(40), ..test_timers() })
                .poll_interval(Duration::from_millis(20))
                .build()
                .unwrap()
        });
        let health = worker.health();
        let shutdown = CancellationToken::new();
        let run = tokio::spawn(worker.run_until(shutdown.clone()).instrument(span));
        wait_for_schedule(&pool, db.queue.name(), "cron").await;
        set_cron_due(&pool, db.queue.name(), "cron", None).await;
        wait_until(Duration::from_secs(15), Duration::from_millis(10), "the cron did not run", || async {
            exported.attempts().len() == start + 1
        })
        .await;
        assert!(health.snapshot().failures.is_empty(), "{:?}", health.snapshot().failures);
        stop_run(&shutdown, run).await;
        let (definition, published) = sqlx::query_as::<_, (Value, Value)>(
            "SELECT definition -> 'meta', (SELECT jsonb_agg(DISTINCT meta) FROM pgqueue.jobs)
             FROM pgqueue.cron_schedules",
        )
        .fetch_one(&pool)
        .await
        .unwrap();
        assert_eq!((definition, published), (json!({ "tenant": 7 }), json!([{ "tenant": 7 }])));
    }
    assert!(exported.attempts().iter().all(|attempt| attempt.links.is_empty()));
}

/// Any SQL writer can store the reserved key. A value that is no trace context costs the job nothing but its link.
#[sqlx::test(migrations = "./migrations")]
async fn test_a_malformed_context_is_ignored(pool: PgPool) {
    let exported = Exported::start();
    let db = TestDb::new(pool.clone()).await;
    let malformed = [
        json!(null),
        json!("text"),
        json!({}),
        json!({ "traceparent": "00-zz-zz-01" }),
    ];
    for context in &malformed {
        let id = db.queue.enqueue(traced::job(0)).await.unwrap().unwrap().id();
        sqlx::query("UPDATE pgqueue.jobs SET meta = jsonb_build_object('pgqueue:trace', $2::jsonb) WHERE id = $1")
            .bind(id)
            .bind(context)
            .execute(&pool)
            .await
            .unwrap();
    }
    assert_eq!(run_all(&db.queue).await, vec![json!({}); malformed.len()]);
    let attempts = exported.attempts();
    assert_eq!(attempts.len(), malformed.len());
    assert!(attempts.iter().all(|attempt| attempt.links.is_empty()));
}
