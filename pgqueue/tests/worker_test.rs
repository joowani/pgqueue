//! End-to-end worker tests: processing, retries, timeouts, panics, aborts,
//! burst mode, and graceful shutdown against real Postgres.

use std::collections::HashSet;
use std::future::Future;
use std::sync::atomic::{AtomicU32, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use crate::log_contract_test::Lines;
use crate::{
    DEQUEUE_CLAIM, DEQUEUE_PROBE, FINISH_STATEMENT, Stats, claim_in, expire_worker, hold_gate, hold_row_lock,
    install_statement_gate, leased_consumer, lock_waiters, new_job, test_timers, wait_for_advisory_waiter,
    wait_for_lock_waiter,
};
use crate::{
    EnqueueResultTestExt, HandlerGate, QueueProtocolTestExt, TestDb, backdate_job_liveness, list_workers,
    pool_with_max, stop_run, wait_for_some, wait_for_worker_intake_closed, wait_until,
};
use pgqueue::__test_support::WorkerShutdownTimeouts;
use pgqueue::Sweeper;
use pgqueue::{
    Error, JobContext, JobError, JobErrorKind, JobRequest, JobRetention, JobState, JobStatus, Queue, Worker,
    WorkerBuilder, WorkerComponent, WorkerHealthStatus, WorkerTimers,
};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use sqlx::{PgConnection, PgPool, Row};
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

/// Shared, clonable log of what handlers saw.
type Log = Arc<Mutex<Vec<String>>>;

#[derive(Debug, Clone, Serialize, Deserialize)]
struct Payload {
    tag: String,
}

#[pgqueue::job(max_attempts = 1)]
async fn record(args: Payload, log: JobState<Log>, ctx: JobContext) -> anyhow::Result<String> {
    // Exercise the full JobContext surface.
    anyhow::ensure!(ctx.attempt() >= 1);
    anyhow::ensure!(ctx.worker_id() != Uuid::nil());
    anyhow::ensure!(ctx.queue().name() == "default");
    anyhow::ensure!(!ctx.cancellation().is_cancelled());
    anyhow::ensure!(ctx.job().name == "record");
    anyhow::ensure!(format!("{ctx:?}").contains("record"));
    log.0.lock().map_err(|_| anyhow::anyhow!("record log lock poisoned"))?.push(args.tag.clone());
    Ok(format!("done:{}", args.tag))
}

#[pgqueue::job(max_attempts = 2)]
async fn always_fails(_: ()) -> anyhow::Result<()> {
    anyhow::bail!("boom")
}

#[pgqueue::job(name = "registration_collision")]
async fn registration_collision_a(_: ()) {}

#[pgqueue::job(name = "registration_collision")]
async fn registration_collision_b(_: ()) {}

#[pgqueue::job(max_attempts = 1, timeout_ms = 200)]
async fn sleeps_forever(_: ()) -> anyhow::Result<()> {
    std::future::pending().await
}

#[pgqueue::job(max_attempts = 1, timeout_ms = 30_000)]
async fn slow_but_abortable(_: ()) -> anyhow::Result<()> {
    std::future::pending().await
}

#[derive(Clone)]
struct SlotFillProbe {
    barrier: Arc<tokio::sync::Barrier>,
}

#[pgqueue::job]
async fn fills_worker_slot(_: (), probe: JobState<SlotFillProbe>) -> anyhow::Result<()> {
    probe.0.barrier.wait().await;
    Ok(())
}

#[pgqueue::job(max_attempts = 1)]
async fn cancels_observer_token(_: (), ctx: JobContext) -> anyhow::Result<()> {
    let cancellation = ctx.cancellation();
    cancellation.cancel();
    anyhow::ensure!(cancellation.is_cancelled());
    Ok(())
}

#[derive(Clone)]
struct CancellationObservedProbe {
    started: Arc<tokio::sync::Semaphore>,
    observed: Arc<tokio::sync::Semaphore>,
}

impl Default for CancellationObservedProbe {
    fn default() -> Self {
        Self { started: Arc::new(tokio::sync::Semaphore::new(0)), observed: Arc::new(tokio::sync::Semaphore::new(0)) }
    }
}

impl CancellationObservedProbe {
    fn report_started(&self) {
        self.started.add_permits(1);
    }

    fn report_observed(&self) {
        self.observed.add_permits(1);
    }

    async fn started(&self) {
        tokio::time::timeout(Duration::from_secs(5), self.started.acquire())
            .await
            .expect("handler did not start")
            .unwrap()
            .forget();
    }

    async fn observed(&self) {
        tokio::time::timeout(Duration::from_secs(2), self.observed.acquire())
            .await
            .expect("handler did not observe cancellation at shutdown start")
            .unwrap()
            .forget();
    }
}

#[pgqueue::job(max_attempts = 1, timeout_ms = 30_000)]
async fn observes_shutdown_cancellation(
    _: (),
    probe: JobState<CancellationObservedProbe>,
    ctx: JobContext,
) -> anyhow::Result<()> {
    probe.0.report_started();
    let cancellation = ctx.cancellation();
    cancellation.cancelled().await;
    probe.0.report_observed();
    Ok(())
}

/// Reacts to shutdown the way [`JobContext::cancellation`] documents, reporting
/// the unfinished attempt as explicitly aborted.
#[pgqueue::job(max_attempts = 1, timeout_ms = 30_000)]
async fn errs_on_shutdown_cancellation(
    _: (),
    probe: JobState<CancellationObservedProbe>,
    ctx: JobContext,
) -> Result<(), JobError> {
    probe.0.report_started();
    ctx.cancellation().cancelled().await;
    probe.0.report_observed();
    Err(JobError::new(JobErrorKind::Aborted, "stopped for shutdown"))
}

#[pgqueue::job(max_attempts = 2, retry_delay_ms = 0)]
async fn gives_up_as_aborted(_: ()) -> Result<(), JobError> {
    Err(JobError::new(JobErrorKind::Aborted, "gave up"))
}

/// Produces a genuine handler failure after shutdown has begun. Waiting for the
/// token makes the overlap deterministic; the error is deliberately not an
/// `Aborted` classification, so shutdown must not rewrite its meaning.
#[pgqueue::job(max_attempts = 1, timeout_ms = 30_000)]
async fn fails_during_shutdown(
    _: (),
    probe: JobState<CancellationObservedProbe>,
    ctx: JobContext,
) -> anyhow::Result<()> {
    probe.0.report_started();
    ctx.cancellation().cancelled().await;
    probe.0.report_observed();
    anyhow::bail!("cleanup failed")
}

#[derive(Clone, Default)]
struct HandlerTickProbe {
    started: Arc<tokio::sync::Notify>,
    ticks: Arc<AtomicUsize>,
}

#[derive(Clone)]
struct KeyedTickProbe(Arc<[(tokio::sync::Notify, AtomicUsize); 2]>);

impl Default for KeyedTickProbe {
    fn default() -> Self {
        Self(Arc::new(std::array::from_fn(|_| (tokio::sync::Notify::new(), AtomicUsize::new(0)))))
    }
}

impl KeyedTickProbe {
    async fn wait_started(&self, tag: u8) {
        tokio::time::timeout(Duration::from_secs(5), self.0[usize::from(tag)].0.notified())
            .await
            .expect("handler did not start");
    }

    fn ticks(&self, tag: u8) -> usize {
        self.0[usize::from(tag)].1.load(Ordering::SeqCst)
    }
}

/// Waits until a handler that ticks every 20 ms has been force-stopped. One quiet window does not show that: a loaded
/// runtime that did not poll the task for 40 ms looks the same, and would pass a test whose handler still runs. Three
/// consecutive 40 ms windows span six tick periods and cannot be a scheduling artefact.
async fn wait_for_ticks_to_stop(ticks: impl Fn() -> usize, message: &str) {
    wait_until(Duration::from_secs(30), Duration::from_millis(20), message, || async {
        for _ in 0..3 {
            let before = ticks();
            tokio::time::sleep(Duration::from_millis(40)).await;
            if ticks() != before {
                return false;
            }
        }
        true
    })
    .await;
}

/// Never looks at its cancellation token: only a forced stop ends it. Each tick
/// stands in for an externally visible side effect.
#[pgqueue::job(max_attempts = 1, timeout_ms = 60_000)]
async fn ticks_until_forced_to_stop(tag: u8, probe: JobState<KeyedTickProbe>) -> anyhow::Result<()> {
    let slot = &probe.0.0[usize::from(tag)];
    slot.0.notify_one();
    loop {
        tokio::time::sleep(Duration::from_millis(20)).await;
        slot.1.fetch_add(1, Ordering::SeqCst);
    }
}

#[derive(Clone, Default)]
struct CooperativeTickProbe {
    started: Arc<tokio::sync::Notify>,
    cancelled: Arc<tokio::sync::Notify>,
    ticks: Arc<AtomicUsize>,
}

/// Reports the cooperative cancellation a user abort raises and then keeps
/// working through it, so only a forced stop ends it. Each tick stands in for
/// an externally visible side effect.
#[pgqueue::job(max_attempts = 1, timeout_ms = 60_000)]
async fn ticks_through_a_cooperative_abort(
    _: (),
    probe: JobState<CooperativeTickProbe>,
    ctx: JobContext,
) -> anyhow::Result<()> {
    probe.0.started.notify_one();
    let cancellation = ctx.cancellation();
    let mut reported = false;
    loop {
        tokio::time::sleep(Duration::from_millis(20)).await;
        if !reported && cancellation.is_cancelled() {
            reported = true;
            probe.0.cancelled.notify_one();
        }
        probe.0.ticks.fetch_add(1, Ordering::SeqCst);
    }
}

#[derive(Clone, Default)]
struct AbortCleanupProbe {
    started: Arc<tokio::sync::Notify>,
    observed: Arc<tokio::sync::Notify>,
    cleaned: Arc<tokio::sync::Notify>,
}

#[pgqueue::job(max_attempts = 1, timeout_ms = 30_000)]
async fn cleans_up_after_user_abort(_: (), probe: JobState<AbortCleanupProbe>, ctx: JobContext) -> anyhow::Result<()> {
    probe.0.started.notify_one();
    let cancellation = ctx.cancellation();
    cancellation.cancelled().await;
    probe.0.observed.notify_one();
    tokio::time::sleep(Duration::from_millis(25)).await;
    probe.0.cleaned.notify_one();
    Ok(())
}

#[derive(Clone, Default)]
struct ForcedAbortProbe {
    started: Arc<tokio::sync::Notify>,
    observed: Arc<tokio::sync::Notify>,
    dropped: Arc<tokio::sync::Notify>,
}

struct ForcedAbortDrop(Arc<tokio::sync::Notify>);

impl Drop for ForcedAbortDrop {
    fn drop(&mut self) {
        self.0.notify_one();
    }
}

#[pgqueue::job(max_attempts = 1, timeout_ms = 30_000)]
async fn exceeds_abort_grace(_: (), probe: JobState<ForcedAbortProbe>, ctx: JobContext) -> anyhow::Result<()> {
    let _drop = ForcedAbortDrop(probe.0.dropped.clone());
    probe.0.started.notify_one();
    let cancellation = ctx.cancellation();
    cancellation.cancelled().await;
    probe.0.observed.notify_one();
    std::future::pending().await
}

#[pgqueue::job(max_attempts = 1)]
async fn panics(_: ()) -> anyhow::Result<()> {
    panic!("kaboom {}", 42); // String panic payload
}

#[pgqueue::job(max_attempts = 1)]
async fn panics_static(_: ()) -> anyhow::Result<()> {
    panic!("static kaboom"); // &'static str panic payload
}

#[pgqueue::job(max_attempts = 1)]
async fn panics_weird(_: ()) -> anyhow::Result<()> {
    std::panic::panic_any(42u32); // non-string panic payload
}

/// Panics whenever it is dropped, with another one like it.
struct PanicsOnDrop;

impl Drop for PanicsOnDrop {
    fn drop(&mut self) {
        std::panic::panic_any(PanicsOnDrop);
    }
}

#[pgqueue::job(max_attempts = 1)]
async fn panics_twice(_: ()) -> anyhow::Result<()> {
    std::panic::panic_any(PanicsOnDrop); // panic payload that panics as it is dropped
}

#[pgqueue::job(max_attempts = 1)]
async fn panics_when_stopped(_: (), gate: JobState<HandlerGate>) -> anyhow::Result<()> {
    let _panics = PanicsOnDrop;
    gate.0.park().await;
    Ok(())
}

#[pgqueue::job(max_attempts = 5)]
async fn needs_missing_state(_: (), missing: JobState<Uuid>) -> anyhow::Result<()> {
    let _ = missing;
    Ok(())
}

#[pgqueue::job(max_attempts = 5)]
async fn decodes_payload(args: Payload) -> anyhow::Result<()> {
    let _ = args;
    Ok(())
}

/// Fails as a job does that waited for one whose payload did not decode.
#[pgqueue::job]
async fn waited_for_a_payload_error(_: ()) -> Result<(), Error> {
    let reason = "payload decode: invalid type: string \"alice@example.com\", expected struct Payload";
    Err(JobError::new(JobErrorKind::Decode, reason).into())
}

#[pgqueue::job(max_attempts = 5)]
async fn returns_decode_error(_: ()) -> Result<(), JobError> {
    Err(JobError::new(JobErrorKind::Decode, "handler decode failure"))
}

#[pgqueue::job]
async fn counts(_: (), counter: JobState<Arc<AtomicU32>>) -> anyhow::Result<u32> {
    Ok(counter.0.fetch_add(1, Ordering::SeqCst) + 1)
}

#[pgqueue::job(max_attempts = 2, timeout_ms = 30_000)]
async fn swept_once(_: (), attempts: JobState<Arc<AtomicU32>>) -> anyhow::Result<()> {
    if attempts.0.fetch_add(1, Ordering::SeqCst) == 0 {
        std::future::pending::<()>().await;
    }
    Ok(())
}

#[derive(Clone)]
struct MissingRowProbe {
    started: tokio::sync::mpsc::UnboundedSender<u8>,
    dropped: tokio::sync::mpsc::UnboundedSender<u8>,
}

struct MissingRowDrop {
    tag: u8,
    dropped: tokio::sync::mpsc::UnboundedSender<u8>,
}

impl Drop for MissingRowDrop {
    fn drop(&mut self) {
        let _ = self.dropped.send(self.tag);
    }
}

/// A minute's timeout, so the worker's own deadline never ends it inside a test: only recovery — the sweeper, or the
/// row deleted — can.
#[pgqueue::job(max_attempts = 1, timeout_ms = 60_000)]
async fn waits_after_row_deletion(tag: u8, probe: JobState<MissingRowProbe>) -> anyhow::Result<()> {
    let _drop = MissingRowDrop { tag, dropped: probe.0.dropped.clone() };
    let _ = probe.0.started.send(tag);
    std::future::pending().await
}

#[pgqueue::job(max_attempts = 1, timeout_ms = 30_000)]
async fn succeeds_during_abort(_: (), state: JobState<HandlerGate>) -> anyhow::Result<String> {
    state.0.park().await;
    Ok("handler finished".to_string())
}

#[pgqueue::job(max_attempts = 1, timeout_ms = 30_000)]
async fn succeeds_as_sweeper_marks(_: (), state: JobState<HandlerGate>) -> anyhow::Result<()> {
    state.0.park().await;
    Ok(())
}

#[pgqueue::job(max_attempts = 1, timeout_ms = 30_000)]
async fn finishes_on_cancellation(_: (), ctx: JobContext, state: JobState<HandlerGate>) -> anyhow::Result<()> {
    state.0.report_started();
    ctx.cancellation().cancelled().await;
    Ok(())
}

/// Holds up the whole runtime of a test for longer than a shutdown waits for its intake to close.
#[pgqueue::job(max_attempts = 1, timeout_ms = 30_000)]
async fn blocks_on_cancellation(_: (), ctx: JobContext, state: JobState<HandlerGate>) -> Result<(), JobError> {
    state.0.report_started();
    ctx.cancellation().cancelled().await;
    std::thread::sleep(Duration::from_millis(2500));
    Err(JobError::new(JobErrorKind::Aborted, "stopped for shutdown"))
}

#[pgqueue::job(max_attempts = 1, timeout_ms = 30_000)]
async fn fails_during_abort(_: (), state: JobState<HandlerGate>) -> anyhow::Result<()> {
    state.0.park().await;
    anyhow::bail!("handler failed while abort was pending")
}

#[pgqueue::job(max_attempts = 2, timeout_ms = 30_000)]
async fn fails_as_sweeper_marks(_: (), state: JobState<HandlerGate>, ctx: JobContext) -> anyhow::Result<()> {
    if ctx.attempt() == 1 {
        state.0.park().await;
        anyhow::bail!("handler failed as sweep abort landed");
    }
    Ok(())
}

/// A gate for each of the two attempts.
#[derive(Clone, Default)]
struct SweepFailureReasonRace {
    first: HandlerGate,
    second: HandlerGate,
}

/// Fails the first attempt on cue, then parks the second so the row the retry
/// produced can be read while it still carries the reason the first one ended.
#[pgqueue::job(max_attempts = 3, timeout_ms = 30_000)]
async fn fails_then_parks_as_sweeper_marks(
    _: (),
    state: JobState<SweepFailureReasonRace>,
    ctx: JobContext,
) -> anyhow::Result<()> {
    if ctx.attempt() == 1 {
        state.0.first.park().await;
        anyhow::bail!("the real handler failure");
    }
    state.0.second.park().await;
    Ok(())
}

fn test_worker(queue: Queue) -> WorkerBuilder {
    Worker::builder(queue)
        .timers(test_timers())
        .poll_interval(Duration::from_millis(50))
        .abort_grace(Duration::from_millis(100))
        .shutdown_grace(Duration::from_secs(5))
}

/// Keeps recovery out of tests that isolate the user-abort path. The default one-millisecond sweep grace can let a
/// saturated runner mistake a delayed test heartbeat for a dead worker and settle the row before the abort reaches it.
async fn build_abort_test_db(pool: PgPool) -> TestDb {
    TestDb::with(pool, |builder| builder.sweep_grace(Duration::from_secs(60))).await
}

async fn wait_for_worker_lease(queue: &Queue, worker_id: Uuid) {
    wait_for_some(Duration::from_secs(5), Duration::from_millis(10), "worker did not register its lease", || async {
        list_workers(queue).await.iter().any(|worker| worker.id == worker_id).then_some(())
    })
    .await;
}

/// Polls until the job reaches a terminal status (or the deadline passes).
async fn wait_terminal(queue: &Queue, id: Uuid, secs: u64) -> pgqueue::JobRow {
    wait_for_some(Duration::from_secs(secs), Duration::from_millis(25), &format!("job {id} never finished"), || async {
        queue.fetch_job(id).await.unwrap().filter(|row| row.status.is_terminal())
    })
    .await
}

async fn wait_status(queue: &Queue, id: Uuid, status: JobStatus, secs: u64) -> pgqueue::JobRow {
    wait_for_some(
        Duration::from_secs(secs),
        Duration::from_millis(25),
        &format!("job {id} never reached {status}"),
        || async { queue.fetch_job(id).await.unwrap().filter(|row| row.status == status) },
    )
    .await
}

#[pgqueue::job]
async fn reports_its_attempt(_: (), seen: JobState<Arc<AtomicU32>>, ctx: JobContext) {
    seen.0.store(ctx.attempt(), Ordering::SeqCst);
    tracing::info!("handler line");
}

/// The attempt numbers one `job.run` span or one event carried, as the subscriber received them.
#[derive(Clone, Debug, Default)]
struct AttemptFields {
    message: String,
    attempt: Option<i64>,
    claim: Option<i64>,
    job_id: Option<String>,
}

impl tracing::field::Visit for AttemptFields {
    // The typed `record_*` methods all default to this one, so it sees `message` and every integer, signed or not.
    // A value that is no integer records as `None`, failing the assertion rather than panicking a worker's task.
    fn record_debug(&mut self, field: &tracing::field::Field, value: &dyn std::fmt::Debug) {
        let value = format!("{value:?}");
        match field.name() {
            "message" => self.message = value,
            "attempt" => self.attempt = value.parse().ok(),
            "claim" => self.claim = value.parse().ok(),
            "job.id" => self.job_id = Some(value),
            _ => {}
        }
    }
}

/// One event as the subscriber received it: its own fields, and those of the `job.run` span it was emitted under, if
/// any.
struct RecordedEvent {
    fields: AttemptFields,
    run: Option<AttemptFields>,
}

/// The `job.run` span fields an event was filed under: `(attempt, claim, job.id)`.
type RunScope = (Option<i64>, Option<i64>, Option<String>);

/// Records the attempt numbers of every `job.run` span opened and every event emitted while it is the default
/// subscriber.
#[derive(Clone, Default)]
struct RecordedAttempts {
    spans: Arc<Mutex<Vec<AttemptFields>>>,
    events: Arc<Mutex<Vec<RecordedEvent>>>,
}

impl RecordedAttempts {
    /// Starts recording, returning the recorder and the guard that stops it. Thread-local, so it takes precedence over
    /// the suite's global subscriber without disturbing tests on other threads — and still sees a worker's processors,
    /// because `#[sqlx::test]` runs a current-thread runtime that polls every spawned task on this thread.
    fn start() -> (Self, tracing::subscriber::DefaultGuard) {
        use tracing_subscriber::layer::SubscriberExt;

        let recorded = Self::default();
        let guard =
            tracing::subscriber::set_default(tracing_subscriber::registry::Registry::default().with(recorded.clone()));
        (recorded, guard)
    }

    fn spans(&self) -> Vec<(Option<i64>, Option<i64>)> {
        self.spans.lock().expect("recorded spans").iter().map(|span| (span.attempt, span.claim)).collect()
    }

    fn events(&self, message: &str) -> Vec<(Option<i64>, Option<i64>)> {
        let events = self.events.lock().expect("recorded events");
        events
            .iter()
            .filter(|event| event.fields.message == message)
            .map(|event| (event.fields.attempt, event.fields.claim))
            .collect()
    }

    /// The `job.run` span each event logged as `message` was filed under, `None` for one emitted outside any.
    fn runs(&self, message: &str) -> Vec<Option<RunScope>> {
        let events = self.events.lock().expect("recorded events");
        events
            .iter()
            .filter(|event| event.fields.message == message)
            .map(|event| event.run.as_ref().map(|run| (run.attempt, run.claim, run.job_id.clone())))
            .collect()
    }
}

impl<S> tracing_subscriber::layer::Layer<S> for RecordedAttempts
where
    S: tracing::Subscriber + for<'a> tracing_subscriber::registry::LookupSpan<'a>,
{
    fn on_new_span(
        &self,
        attrs: &tracing::span::Attributes<'_>,
        id: &tracing::span::Id,
        ctx: tracing_subscriber::layer::Context<'_, S>,
    ) {
        if attrs.metadata().name() == "job.run" {
            let mut fields = AttemptFields::default();
            attrs.record(&mut fields);
            // Kept on the span too, for the events filed under it to be matched back to it.
            if let Some(span) = ctx.span(id) {
                span.extensions_mut().insert(fields.clone());
            }
            self.spans.lock().expect("recorded spans").push(fields);
        }
    }

    fn on_event(&self, event: &tracing::Event<'_>, ctx: tracing_subscriber::layer::Context<'_, S>) {
        let mut fields = AttemptFields::default();
        event.record(&mut fields);
        let run = ctx.event_scope(event).and_then(|scope| {
            scope
                .from_root()
                .find(|span| span.name() == "job.run")
                .and_then(|span| span.extensions().get::<AttemptFields>().cloned())
        });
        self.events.lock().expect("recorded events").push(RecordedEvent { fields, run });
    }
}

/// Every line a handler and its finalization log is filed under the `job.run` span, whose `attempt` read `attempts`,
/// the claim counter: a job refunded three times ran its first attempt under `attempt=4` while `ctx.attempt()` said 1,
/// so an operator matching the handler's logs to the worker's, or alerting on a retried attempt, saw a retry that never
/// happened. The claim number stays on the span as `claim`, because that is what identifies the attempt to the fence
/// and the abort poll.
///
/// The handler's own lines are the ones that matter most there, and they were filed under no span at all: the handler
/// runs in a task of its own, and a spawned task does not inherit its spawner's span, so a log or trace filtered by
/// `job.id` showed the worker's verdict on an attempt without a single line of the handler's explaining it.
#[sqlx::test(migrations = "./migrations")]
async fn test_job_run_span_reports_the_attempt_the_handler_sees(pool: PgPool) {
    let db = TestDb::new(pool.clone()).await;
    let handle = db.queue.enqueue(reports_its_attempt::job(())).await.unwrap().unwrap();
    let job_id = handle.id().to_string();
    for _ in 0..3 {
        let claimed = db.queue.dequeue(1, Uuid::now_v7()).await.unwrap();
        assert!(db.queue.requeue_shutdown(&claimed[0], "cancelled").await.unwrap());
    }

    let seen = Arc::new(AtomicU32::new(0));
    let (recorded, guard) = RecordedAttempts::start();
    test_worker(db.queue.clone())
        .register_job(reports_its_attempt)
        .state(seen.clone())
        .burst(true)
        .dequeue_timeout(Duration::from_millis(50))
        .run()
        .await
        .unwrap();
    drop(guard);

    let seen = i64::from(seen.load(Ordering::SeqCst));
    assert_eq!(seen, 1, "the handler ran its first attempt");
    assert_eq!(
        recorded.spans(),
        [(Some(seen), Some(4))],
        "the span must name the attempt `ctx.attempt()` reports, and the claim it fences on"
    );
    let attempt = Some((Some(seen), Some(4), Some(job_id)));
    let handler = std::slice::from_ref(&attempt);
    assert_eq!(recorded.runs("handler line"), handler, "the handler's own line must be filed under its span");
    assert_eq!(recorded.runs("job complete"), [attempt], "and so must the line its finalization logs");
    let row = handle.fetch_job().await.unwrap();
    assert_eq!((row.status, row.attempts, row.refunds, row.max_attempts), (JobStatus::Complete, 4, 3, 4));
}

#[sqlx::test(migrations = "./migrations")]
async fn test_notification_listener_recovers_after_postgres_terminates_connection(pool: PgPool) {
    let db = TestDb::new(pool.clone()).await;
    assert!(pgqueue::__test_support::set_listener_reconnect_delays(
        &db.queue,
        Duration::from_millis(50),
        Duration::from_millis(200),
    ));
    let counter = Arc::new(AtomicU32::new(0));
    let worker = test_worker(db.queue.clone())
        .register_job(counts)
        .state(counter.clone())
        .poll_interval(Duration::from_secs(30))
        .build()
        .unwrap();
    let health = worker.health();
    let shutdown = CancellationToken::new();
    let run = tokio::spawn(worker.run_until(shutdown.clone()));
    wait_until(Duration::from_secs(3), Duration::from_millis(10), "worker did not report ready health", || async {
        health.snapshot().status == WorkerHealthStatus::Ready
    })
    .await;

    let initial_pid = wait_for_some(
        Duration::from_secs(5),
        Duration::from_millis(20),
        "notification listener did not subscribe",
        || async {
            sqlx::query_scalar::<_, i32>(
                "SELECT pid FROM pg_stat_activity \
                 WHERE datname = current_database() AND query LIKE 'LISTEN %' \
                 ORDER BY backend_start LIMIT 1",
            )
            .fetch_optional(&pool)
            .await
            .unwrap()
        },
    )
    .await;
    let mut health_changes = health.clone();
    let degraded = tokio::spawn(async move {
        loop {
            let snapshot = health_changes.changed().await;
            if snapshot.failures.iter().any(|failure| failure.component == WorkerComponent::Notification) {
                return;
            }
        }
    });
    tokio::task::yield_now().await;

    let terminated = sqlx::query_scalar::<_, bool>("SELECT pg_terminate_backend($1)")
        .bind(initial_pid)
        .fetch_one(&pool)
        .await
        .unwrap();
    assert!(terminated);
    tokio::time::timeout(Duration::from_secs(5), degraded)
        .await
        .expect("notification failure was not reported")
        .unwrap();

    wait_for_some(
        Duration::from_secs(5),
        Duration::from_millis(20),
        "notification listener did not reconnect",
        || async {
            sqlx::query_scalar::<_, i32>(
                "SELECT pid FROM pg_stat_activity \
                 WHERE datname = current_database() AND query LIKE 'LISTEN %' \
                 ORDER BY backend_start LIMIT 1",
            )
            .fetch_optional(&pool)
            .await
            .unwrap()
            .filter(|pid| *pid != initial_pid)
        },
    )
    .await;
    wait_until(Duration::from_secs(5), Duration::from_millis(20), "notification health did not recover", || async {
        health.snapshot().status == WorkerHealthStatus::Ready
    })
    .await;

    let handle = db.queue.enqueue(counts::job(())).await.unwrap().unwrap();
    // The counter is bumped *inside* the handler, so it goes up one full
    // `Database::finish` round trip before the row is terminal. Waiting on the
    // counter alone and then asserting the status raced that round trip and
    // read `running`, so the terminal row is part of what is waited for.
    wait_for_some(
        Duration::from_secs(5),
        Duration::from_millis(20),
        "reconnected listener did not wake the worker",
        || {
            let counter = counter.clone();
            let handle = handle.clone();
            async move {
                (counter.load(Ordering::SeqCst) == 1 && handle.fetch_job().await.ok()?.status == JobStatus::Complete)
                    .then_some(())
            }
        },
    )
    .await;

    stop_run(&shutdown, run).await;
}

/// Covers worker lifecycle health (`Starting -> Ready -> Stopped`), pre-cancelled `run_until`, lease TTL = 3x
/// `worker_info`, typed end-to-end processing, and self-cancelling an observer token.
#[sqlx::test(migrations = "./migrations")]
async fn test_worker_lifecycle_health_lease_ttl_and_typed_jobs(pool: PgPool) {
    let db = TestDb::new(pool.clone()).await;

    // Pre-cancelled `run_until` returns immediately without starting or registering a lease.
    let counter = Arc::new(AtomicU32::new(0));
    let precancel_handle = db.queue.enqueue(counts::job(())).await.unwrap().unwrap();
    let precancel_worker = test_worker(db.queue.clone()).register_job(counts).state(counter.clone()).build().unwrap();
    let precancel_id = precancel_worker.id();
    let precancel = CancellationToken::new();
    precancel.cancel();
    tokio::time::timeout(Duration::from_secs(1), precancel_worker.run_until(precancel))
        .await
        .expect("pre-cancelled worker should stop promptly")
        .expect("pre-cancelled worker should stop cleanly");
    assert_eq!(counter.load(Ordering::SeqCst), 0);
    let row = precancel_handle.fetch_job().await.unwrap();
    assert_eq!((row.status, row.attempts, row.max_attempts), (JobStatus::Queued, 0, 1));
    let worker_exists = sqlx::query_scalar::<_, bool>("SELECT EXISTS (SELECT 1 FROM pgqueue.workers WHERE id = $1)")
        .bind(precancel_id)
        .fetch_one(&pool)
        .await
        .unwrap();
    assert!(!worker_exists);
    sqlx::query("DELETE FROM pgqueue.jobs WHERE id = $1").bind(precancel_handle.id()).execute(&pool).await.unwrap();

    // Live lifecycle: health transitions, 3x worker_info lease TTL, typed jobs, and observer token isolation.
    let log: Log = Arc::new(Mutex::new(Vec::new()));
    let mut handles = Vec::new();
    for i in 0..3 {
        let handle = db.queue.enqueue(record::job(Payload { tag: format!("job{i}") })).await.unwrap().unwrap();
        handles.push(handle);
    }
    let observer_handle = db.queue.enqueue(cancels_observer_token::job(())).await.unwrap().unwrap();

    let worker = test_worker(db.queue.clone())
        .register_job(record)
        .register_job(cancels_observer_token)
        .state(log.clone())
        .concurrency(2)
        .timers(WorkerTimers { worker_info: Duration::from_millis(300), ..test_timers() })
        .build()
        .unwrap();
    let worker_id = worker.id();
    assert_ne!(worker_id, Uuid::nil());
    assert_eq!(worker.queue().name(), "default");
    assert!(format!("{worker:?}").contains("Worker"));
    let health = worker.health();
    assert_eq!(health.snapshot().status, WorkerHealthStatus::Starting);

    let token = CancellationToken::new();
    let run = tokio::spawn(worker.run_until(token.clone()));
    wait_until(Duration::from_secs(3), Duration::from_millis(10), "worker did not report ready health", || async {
        health.snapshot().status == WorkerHealthStatus::Ready
    })
    .await;

    let lease = wait_for_some(
        Duration::from_secs(5),
        Duration::from_millis(10),
        "worker did not register its lease",
        || async { list_workers(&db.queue).await.into_iter().find(|worker| worker.id == worker_id) },
    )
    .await;
    let ttl = lease.expires_at.duration_since(lease.heartbeat_at);
    assert!(
        ttl > jiff::SignedDuration::from_millis(850) && ttl < jiff::SignedDuration::from_millis(1_050),
        "a lease must last three worker_info intervals, not {ttl:?}"
    );

    for (i, handle) in handles.iter().enumerate() {
        let row = wait_terminal(&db.queue, handle.id(), 10).await;
        assert_eq!(row.status, JobStatus::Complete, "{:?}", row.error);
        assert_eq!(row.result, Some(json!(format!("done:job{i}"))));
        assert!(row.completed_at.is_some());
        assert!(row.worker_id.is_some());
    }
    let observer_row = wait_terminal(&db.queue, observer_handle.id(), 10).await;
    assert_eq!((observer_row.status, observer_row.attempts), (JobStatus::Complete, 1));

    let mut seen = log.lock().unwrap().clone();
    seen.sort();
    assert_eq!(seen, vec!["job0", "job1", "job2"]);

    stop_run(&token, run).await;
    assert_eq!(health.snapshot().status, WorkerHealthStatus::Stopped);
    assert_eq!(db.queue.stats().complete, 4);
    assert_eq!(db.queue.stats().retried, 0);
}

/// Cooperative shutdown delivers cancellation to every running handler and preserves each handler's distinct outcome:
/// clean completion, `Aborted` refund, genuine non-aborted failure, and an unseen user abort that the requeue refuses.
#[sqlx::test(migrations = "./migrations")]
async fn test_cooperative_shutdown_handles_completion_requeue_failure_and_user_abort(pool: PgPool) {
    let db = build_abort_test_db(pool.clone()).await;
    let h_complete = db.queue.enqueue(observes_shutdown_cancellation::job(())).await.unwrap().unwrap();
    let h_requeue = db.queue.enqueue(errs_on_shutdown_cancellation::job(())).await.unwrap().unwrap();
    let h_fail = db.queue.enqueue(fails_during_shutdown::job(())).await.unwrap().unwrap();
    let h_abort = db.queue.enqueue(errs_on_shutdown_cancellation::job(())).await.unwrap().unwrap();

    let probe = CancellationObservedProbe::default();
    let worker = test_worker(db.queue.clone())
        .register_job(observes_shutdown_cancellation)
        .register_job(errs_on_shutdown_cancellation)
        .register_job(fails_during_shutdown)
        .state(probe.clone())
        // Keep the abort poll asleep so `h_abort` reaches shutdown requeue with an unseen user abort.
        .timers(WorkerTimers { abort: Duration::from_secs(600), ..test_timers() })
        .concurrency(4)
        .shutdown_grace(Duration::from_secs(5))
        .build()
        .unwrap();
    let shutdown = CancellationToken::new();
    let run = tokio::spawn(worker.run_until(shutdown.clone()));

    for _ in 0..4 {
        probe.started().await;
    }
    assert!(h_abort.abort("user abort during shutdown").await.unwrap());
    shutdown.cancel();
    for _ in 0..4 {
        probe.observed().await;
    }
    stop_run(&shutdown, run).await;

    assert_eq!(h_complete.fetch_job().await.unwrap().status, JobStatus::Complete);

    let requeued = h_requeue.fetch_job().await.unwrap();
    assert_eq!((requeued.status, requeued.attempts, requeued.max_attempts), (JobStatus::Queued, 1, 2));
    assert_eq!(requeued.error.as_deref(), Some("aborted: stopped for shutdown"));

    let failed = h_fail.fetch_job().await.unwrap();
    assert_eq!((failed.status, failed.attempts, failed.max_attempts), (JobStatus::Failed, 1, 1));
    assert_eq!(failed.error.as_deref(), Some("failed: cleanup failed"));

    let aborted = h_abort.fetch_job().await.unwrap();
    assert_eq!((aborted.status, aborted.attempts, aborted.max_attempts), (JobStatus::Aborted, 1, 1));
    assert_eq!(aborted.error.as_deref(), Some("user abort during shutdown"), "the operator's reason must survive");

    let stats = db.queue.stats();
    assert_eq!((stats.complete, stats.failed, stats.aborted, stats.retried), (1, 1, 1, 1));
}

/// Forced shutdown refunds non-cooperative in-flight jobs without failure backoff, and finishes any unseen user abort
/// that the shutdown requeue refuses under the operator's reason.
#[sqlx::test(migrations = "./migrations")]
async fn test_forced_shutdown_requeues_inflight_jobs_and_finishes_pending_user_aborts(pool: PgPool) {
    let db = build_abort_test_db(pool.clone()).await;
    let h_requeue =
        db.queue.enqueue(slow_but_abortable::job(()).retry_delay(Duration::from_secs(60 * 60))).await.unwrap().unwrap();
    let scheduled_at = h_requeue.fetch_job().await.unwrap().scheduled_at;
    let h_abort = db.queue.enqueue(ticks_until_forced_to_stop::job(0)).await.unwrap().unwrap();

    let probe = KeyedTickProbe::default();
    let worker = test_worker(db.queue.clone())
        .register_job(slow_but_abortable)
        .register_job(ticks_until_forced_to_stop)
        .state(probe.clone())
        .timers(WorkerTimers { abort: Duration::from_secs(600), ..test_timers() })
        .concurrency(2)
        .shutdown_grace(Duration::from_millis(100))
        .build()
        .unwrap();
    let shutdown = CancellationToken::new();
    let run = tokio::spawn(worker.run_until(shutdown.clone()));

    wait_status(&db.queue, h_requeue.id(), JobStatus::Running, 10).await;
    probe.wait_started(0).await;
    assert!(h_abort.abort("user abort during shutdown").await.unwrap());
    stop_run(&shutdown, run).await;

    let requeued = h_requeue.fetch_job().await.unwrap();
    assert_eq!((requeued.status, requeued.attempts, requeued.max_attempts), (JobStatus::Queued, 1, 2));
    assert_eq!(requeued.error.as_deref(), Some("cancelled"));
    assert_eq!(requeued.scheduled_at, scheduled_at, "shutdown does not apply failure backoff");

    let aborted = h_abort.fetch_job().await.unwrap();
    assert_eq!((aborted.status, aborted.attempts, aborted.max_attempts), (JobStatus::Aborted, 1, 1));
    assert_eq!(aborted.error.as_deref(), Some("user abort during shutdown"), "the operator's reason must survive");

    let stats = db.queue.stats();
    assert_eq!((stats.aborted, stats.retried), (1, 1));
}

/// Deleting a running job row, finishing it out from under the worker via recovery, or deleting a row that already has
/// a pending user abort must all force-stop the handler immediately without waiting out `abort_grace`.
#[sqlx::test(migrations = "./migrations")]
async fn test_lost_or_recovery_finished_rows_stop_handlers_without_abort_grace(pool: PgPool) {
    let db = TestDb::new(pool.clone()).await;
    let deleted_id = db.queue.enqueue(ticks_until_forced_to_stop::job(0)).await.unwrap().unwrap().id();
    let swept_id = db.queue.enqueue(ticks_until_forced_to_stop::job(1)).await.unwrap().unwrap().id();
    let pending_deleted = db.queue.enqueue(ticks_through_a_cooperative_abort::job(())).await.unwrap().unwrap();
    let tick_probe = KeyedTickProbe::default();
    let coop_probe = CooperativeTickProbe::default();
    let worker = test_worker(db.queue.clone())
        .register_job(ticks_until_forced_to_stop)
        .register_job(ticks_through_a_cooperative_abort)
        .state(tick_probe.clone())
        .state(coop_probe.clone())
        .concurrency(3)
        // Long enough that any handler waiting out `abort_grace` would still be ticking when this test finishes.
        .abort_grace(Duration::from_secs(60))
        .shutdown_grace(Duration::from_secs(5))
        .build()
        .unwrap();
    let shutdown = CancellationToken::new();
    let run = tokio::spawn(worker.run_until(shutdown.clone()));

    tick_probe.wait_started(0).await;
    tick_probe.wait_started(1).await;
    tokio::time::timeout(Duration::from_secs(5), coop_probe.started.notified())
        .await
        .expect("cooperative handler did not start");

    assert!(pending_deleted.abort("user abort").await.unwrap());
    tokio::time::timeout(Duration::from_secs(5), coop_probe.cancelled.notified())
        .await
        .expect("the user abort never reached the handler");

    assert_eq!(
        sqlx::query("DELETE FROM pgqueue.jobs WHERE id = ANY($1)")
            .bind(&[deleted_id, pending_deleted.id()][..])
            .execute(db.queue.pool())
            .await
            .unwrap()
            .rows_affected(),
        2
    );
    // The row exactly as `abort_stuck_abandoned_batch` leaves it.
    assert_eq!(
        sqlx::query(
            "UPDATE pgqueue.jobs
             SET status = 'aborted', error = 'swept', result = NULL, completed_at = now(), touched_at = now()
             WHERE id = $1 AND status = 'running'",
        )
        .bind(swept_id)
        .execute(db.queue.pool())
        .await
        .unwrap()
        .rows_affected(),
        1
    );

    tokio::join!(
        wait_for_ticks_to_stop(|| tick_probe.ticks(0), "handler kept running after its job row was deleted",),
        wait_for_ticks_to_stop(|| tick_probe.ticks(1), "handler kept running on a row recovery had finished",),
        wait_for_ticks_to_stop(
            || coop_probe.ticks.load(Ordering::SeqCst),
            "handler kept running after its user-aborting job row was deleted",
        ),
    );
    let row = db.queue.fetch_job(swept_id).await.unwrap().unwrap();
    assert_eq!(row.status, JobStatus::Aborted);
    assert_eq!(row.error.as_deref(), Some("swept"), "the owner must not overwrite recovery's finish");

    stop_run(&shutdown, run).await;
}

#[sqlx::test(migrations = "./migrations")]
async fn test_processors_observe_refills_without_polling_after_startup_race(pool: PgPool) {
    const CONCURRENCY: usize = 32;

    let db = TestDb::new(pool.clone()).await;
    let probe = SlotFillProbe { barrier: Arc::new(tokio::sync::Barrier::new(CONCURRENCY + 1)) };
    let mut handles = Vec::with_capacity(CONCURRENCY);
    for _ in 0..CONCURRENCY {
        handles.push(db.queue.enqueue(fills_worker_slot::job(())).await.unwrap().unwrap());
    }
    let worker = test_worker(db.queue.clone())
        .register_job(fills_worker_slot)
        .state(probe.clone())
        .concurrency(CONCURRENCY)
        // This test isolates refill notifications. A 300 ms lease can expire
        // while the completions wait for the fixture's five pooled connections
        // on CI, letting the startup sweep recover otherwise successful jobs.
        .timers(WorkerTimers { worker_info: Duration::from_secs(10), ..test_timers() })
        .poll_interval(Duration::from_secs(30))
        .build()
        .unwrap();
    let shutdown = CancellationToken::new();
    let run = tokio::spawn(worker.run_until(shutdown.clone()));

    tokio::time::timeout(Duration::from_secs(5), probe.barrier.wait())
        .await
        .expect("a processor missed the refill notification");
    for handle in handles {
        let row = wait_terminal(&db.queue, handle.id(), 10).await;
        assert_eq!(row.status, JobStatus::Complete);
    }

    stop_run(&shutdown, run).await;
}

#[sqlx::test(migrations = "./migrations")]
async fn test_one_connection_pool_still_processes_jobs_after_listener_start(pool: PgPool) {
    let pool = pool_with_max(&pool, 1).await;
    let db = TestDb::new(pool).await;
    let handle = db.queue.enqueue(counts::job(())).await.unwrap().unwrap();
    let counter = Arc::new(AtomicU32::new(0));
    let worker = test_worker(db.queue.clone())
        .register_job(counts)
        .state(counter.clone())
        .burst(true)
        .dequeue_timeout(Duration::from_millis(400))
        .max_burst_jobs(1)
        .build()
        .unwrap();

    tokio::time::timeout(Duration::from_secs(10), worker.run_until(CancellationToken::new()))
        .await
        .expect("the LISTEN connection must not consume the only pooled connection")
        .unwrap();

    assert_eq!(counter.load(Ordering::SeqCst), 1);
    assert_eq!(handle.fetch_job().await.unwrap().status, JobStatus::Complete);
}

/// Retrying failures, non-shutdown `Aborted` errors spending their attempts, and all panic payload shapes failing
/// cleanly without killing the worker.
#[sqlx::test(migrations = "./migrations")]
async fn test_worker_retries_failures_and_contains_panics_and_aborted_errors(pool: PgPool) {
    let db = TestDb::with(pool.clone(), |builder| builder.sweep_grace(Duration::from_secs(60))).await;
    let retrying = db.queue.enqueue(always_fails::job(())).await.unwrap().unwrap();
    let aborted_err = db.queue.enqueue(gives_up_as_aborted::job(())).await.unwrap().unwrap();
    let boom = db.queue.enqueue(panics::job(())).await.unwrap().unwrap();
    let boom_static = db.queue.enqueue(panics_static::job(())).await.unwrap().unwrap();
    let boom_weird = db.queue.enqueue(panics_weird::job(())).await.unwrap().unwrap();
    let boom_twice = db.queue.enqueue(panics_twice::job(())).await.unwrap().unwrap();
    let stopped = db.queue.enqueue(panics_when_stopped::job(())).await.unwrap().unwrap();

    let log: Log = Arc::new(Mutex::new(Vec::new()));
    let gate = HandlerGate::default();
    let worker = test_worker(db.queue.clone())
        .register_job(always_fails)
        .register_job(gives_up_as_aborted)
        .register_job(panics)
        .register_job(panics_static)
        .register_job(panics_weird)
        .register_job(panics_twice)
        .register_job(panics_when_stopped)
        .register_job(record)
        .state(log)
        .state(gate.clone())
        .abort_grace(Duration::ZERO)
        .concurrency(2)
        .build()
        .unwrap();
    let token = CancellationToken::new();
    let run = tokio::spawn(worker.run_until(token.clone()));

    let row = wait_terminal(&db.queue, retrying.id(), 10).await;
    assert_eq!((row.status, row.attempts), (JobStatus::Failed, 2), "one retry (max_attempts = 2)");
    assert_eq!(row.error.as_deref(), Some("failed: boom"));

    let row = wait_terminal(&db.queue, aborted_err.id(), 10).await;
    assert_eq!((row.status, row.attempts, row.max_attempts), (JobStatus::Failed, 2, 2));

    let row = wait_terminal(&db.queue, boom.id(), 10).await;
    assert_eq!((row.status, row.error.as_deref()), (JobStatus::Failed, Some("panic: kaboom 42")));

    let row = wait_terminal(&db.queue, boom_static.id(), 10).await;
    assert_eq!((row.status, row.error.as_deref()), (JobStatus::Failed, Some("panic: static kaboom")));

    let row = wait_terminal(&db.queue, boom_weird.id(), 10).await;
    assert_eq!((row.status, row.error.as_deref()), (JobStatus::Failed, Some("panic: handler panicked")));

    let row = wait_terminal(&db.queue, boom_twice.id(), 10).await;
    assert_eq!((row.status, row.error.as_deref()), (JobStatus::Failed, Some("panic: handler panicked")));

    gate.started().await;
    assert!(stopped.abort("stopped by an operator").await.unwrap());
    let row = wait_terminal(&db.queue, stopped.id(), 10).await;
    assert_eq!((row.status, row.error.as_deref()), (JobStatus::Aborted, Some("stopped by an operator")));

    // Enqueued after every panic has settled so completion proves the worker survived them.
    let fine = db.queue.enqueue(record::job(Payload { tag: "survivor".into() })).await.unwrap().unwrap();
    assert_eq!(wait_terminal(&db.queue, fine.id(), 10).await.status, JobStatus::Complete);

    stop_run(&token, run).await;
    let stats = db.queue.stats();
    assert_eq!((stats.complete, stats.failed, stats.retried, stats.aborted), (1, 6, 2, 1));
}

/// The subject is the *worker's own* attempt timeout, so the sweeper must not
/// race it. Every other queue here uses `sweep_grace(MIN_SWEEP_GRACE)`, which under
/// parallel load let the sweep leader's abort land inside `sleeps_forever`'s
/// 200ms timeout and settle the job `Aborted` instead of `Failed`. Both
/// outcomes are intended product behaviour; only one of them is under test.
#[sqlx::test(migrations = "./migrations")]
async fn test_worker_times_out_slow_job(pool: PgPool) {
    let db = TestDb::with(pool.clone(), |builder| builder.sweep_grace(Duration::from_secs(60))).await;
    let handle = db.queue.enqueue(sleeps_forever::job(())).await.unwrap().unwrap();

    let worker = test_worker(db.queue.clone()).register_job(sleeps_forever).build().unwrap();
    let token = CancellationToken::new();
    let run = tokio::spawn(worker.run_until(token.clone()));

    let row = wait_terminal(&db.queue, handle.id(), 10).await;
    assert_eq!(row.status, JobStatus::Failed);
    assert!(row.error.as_deref().unwrap_or_default().starts_with("timeout:"), "{:?}", row.error);

    stop_run(&token, run).await;
}

/// User aborts run concurrently across cleanup-within-grace, overrun-past-grace, and zero-grace configurations.
#[sqlx::test(migrations = "./migrations")]
async fn test_user_abort_honors_abort_grace_variants(pool: PgPool) {
    const ABORT_GRACE: Duration = Duration::from_millis(250);
    let db = build_abort_test_db(pool_with_max(&pool, 10).await).await;
    let q_cleanup = db.another_queue(|b| b.name("abort_cleanup").sweep_grace(Duration::from_secs(60))).await;
    let q_exceed = db.another_queue(|b| b.name("abort_exceed").sweep_grace(Duration::from_secs(60))).await;
    let q_zero = db.another_queue(|b| b.name("abort_zero").sweep_grace(Duration::from_secs(60))).await;

    let cleanup = async {
        let handle = q_cleanup.enqueue(cleans_up_after_user_abort::job(())).await.unwrap().unwrap();
        let probe = AbortCleanupProbe::default();
        let worker = test_worker(q_cleanup.clone())
            .register_job(cleans_up_after_user_abort)
            .state(probe.clone())
            .abort_grace(Duration::from_secs(2))
            .build()
            .unwrap();
        let shutdown = CancellationToken::new();
        let run = tokio::spawn(worker.run_until(shutdown.clone()));

        tokio::time::timeout(Duration::from_secs(5), probe.started.notified()).await.expect("handler did not start");
        assert!(handle.abort("cleanup requested").await.unwrap());
        tokio::time::timeout(Duration::from_secs(2), probe.observed.notified())
            .await
            .expect("handler did not observe the user abort");
        tokio::time::timeout(Duration::from_secs(2), probe.cleaned.notified())
            .await
            .expect("handler cleanup did not finish within abort grace");

        let row = wait_terminal(&q_cleanup, handle.id(), 5).await;
        assert_eq!(row.status, JobStatus::Aborted);
        assert_eq!(row.error.as_deref(), Some("cleanup requested"));
        assert!(row.result.is_none());
        stop_run(&shutdown, run).await;
        assert_eq!(q_cleanup.stats().aborted, 1);
    };

    let exceed = async {
        let handle = q_exceed.enqueue(exceeds_abort_grace::job(())).await.unwrap().unwrap();
        let probe = ForcedAbortProbe::default();
        let worker = test_worker(q_exceed.clone())
            .register_job(exceeds_abort_grace)
            .state(probe.clone())
            .timers(WorkerTimers { abort: Duration::from_millis(20), ..test_timers() })
            .abort_grace(ABORT_GRACE)
            .build()
            .unwrap();
        let shutdown = CancellationToken::new();
        let run = tokio::spawn(worker.run_until(shutdown.clone()));

        tokio::time::timeout(Duration::from_secs(5), probe.started.notified()).await.expect("handler did not start");
        let requested = tokio::time::Instant::now();
        assert!(handle.abort("cleanup timed out").await.unwrap());
        tokio::time::timeout(Duration::from_secs(2), probe.observed.notified())
            .await
            .expect("handler did not get a cooperative cancellation opportunity");
        tokio::time::timeout(Duration::from_secs(5), probe.dropped.notified())
            .await
            .expect("handler was not forcibly stopped after abort grace");
        let stopped_after = requested.elapsed();
        assert!(stopped_after >= ABORT_GRACE, "the handler was stopped {stopped_after:?} after the abort request");

        let row = wait_terminal(&q_exceed, handle.id(), 5).await;
        assert_eq!(row.status, JobStatus::Aborted);
        assert_eq!(row.error.as_deref(), Some("cleanup timed out"));
        stop_run(&shutdown, run).await;
    };

    let zero = async {
        let handle = q_zero.enqueue(exceeds_abort_grace::job(())).await.unwrap().unwrap();
        let probe = ForcedAbortProbe::default();
        let worker = test_worker(q_zero.clone())
            .register_job(exceeds_abort_grace)
            .state(probe.clone())
            .abort_grace(Duration::ZERO)
            .build()
            .unwrap();
        let shutdown = CancellationToken::new();
        let run = tokio::spawn(worker.run_until(shutdown.clone()));

        tokio::time::timeout(Duration::from_secs(5), probe.started.notified()).await.expect("handler did not start");
        assert!(handle.abort("no cleanup grace").await.unwrap());
        tokio::time::timeout(Duration::from_secs(2), probe.dropped.notified())
            .await
            .expect("handler was not stopped for zero abort grace");

        let row = wait_terminal(&q_zero, handle.id(), 5).await;
        assert_eq!(row.status, JobStatus::Aborted);
        assert_eq!(row.error.as_deref(), Some("no cleanup grace"));
        stop_run(&shutdown, run).await;
    };

    tokio::join!(cleanup, exceed, zero);
}

#[sqlx::test(migrations = "./migrations")]
async fn test_pending_abort_wins_over_concurrent_handler_outcomes(pool: PgPool) {
    let db = build_abort_test_db(pool.clone()).await;
    let fail_handle = db.queue.enqueue(fails_during_abort::job(())).await.unwrap().unwrap();
    let ok_handle = db.queue.enqueue(succeeds_during_abort::job(())).await.unwrap().unwrap();
    let state = HandlerGate::default();
    let worker = test_worker(db.queue.clone())
        .register_job(fails_during_abort)
        .register_job(succeeds_during_abort)
        .state(state.clone())
        .concurrency(2)
        .timers(WorkerTimers { abort: Duration::from_secs(3_600), ..test_timers() })
        .build()
        .unwrap();
    let token = CancellationToken::new();
    let run = tokio::spawn(worker.run_until(token.clone()));

    state.started().await;
    state.started().await;
    // Let the abort loop consume its immediate first interval tick before aborting.
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert!(fail_handle.abort("operator abort won").await.unwrap());
    assert!(ok_handle.abort("operator abort won").await.unwrap());
    state.release();
    state.release();

    let fail_row = wait_terminal(&db.queue, fail_handle.id(), 5).await;
    assert_eq!((fail_row.status, fail_row.error.as_deref()), (JobStatus::Aborted, Some("operator abort won")));

    let ok_row = wait_terminal(&db.queue, ok_handle.id(), 5).await;
    assert_eq!((ok_row.status, ok_row.error.as_deref()), (JobStatus::Aborted, Some("operator abort won")));
    assert!(ok_row.result.is_none());

    stop_run(&token, run).await;
}

/// Inserts `count` already-expired terminal job rows for the sweeper to purge.
async fn insert_expired_jobs(db: &TestDb, count: i64) {
    sqlx::query(
        "INSERT INTO pgqueue.jobs (queue, name, payload, status, expires_at, max_attempts)
         SELECT 'default', 'purge_me', '{}'::jsonb, 'complete',
                now() - interval '1 second', 1
         FROM generate_series(1, $1)",
    )
    .bind(count as i32)
    .execute(db.queue.pool())
    .await
    .expect("insert expired jobs");
}

async fn count_jobs_named(db: &TestDb, name: &str) -> i64 {
    sqlx::query_scalar::<_, i64>("SELECT count(*) FROM pgqueue.jobs WHERE name = $1")
        .bind(name)
        .fetch_one(db.queue.pool())
        .await
        .expect("count jobs")
}

#[sqlx::test(migrations = "./migrations")]
async fn test_sweep_operations_selectively_drain_full_batches_and_manage_leadership(pool: PgPool) {
    let db = TestDb::with(pool.clone(), |builder| builder.sweep_batch_size(1)).await;

    // `SweepOperations::NONE` neither acquires nor releases leadership, and does not contend with a leader.
    let mut idle = db.queue.sweeper();
    let idle_report = idle.sweep_operations(pgqueue::SweepOperations::NONE).await.unwrap();
    assert!(!idle_report.leader);
    assert!(!idle_report.has_more_work());

    let mut leader = db.queue.sweeper();
    let leader_report = leader.sweep().await.unwrap();
    assert!(leader_report.leader, "the no-op pass must leave leadership available");

    let retained_report = leader.sweep_operations(pgqueue::SweepOperations::NONE).await.unwrap();
    assert!(retained_report.leader, "a no-op pass must not release leadership already held");
    assert!(!retained_report.has_more_work());

    let idle_report = idle.sweep_operations(pgqueue::SweepOperations::NONE).await.unwrap();
    assert!(!idle_report.leader, "a no-op pass must not contend with the existing leader");

    // A sweep reports only the operations that filled their batch, so a selective drain skips everything else.
    insert_expired_jobs(&db, 2).await;
    sqlx::query(
        "INSERT INTO pgqueue.cron_occurrences (queue, dedupe_key, scheduled_at, expires_at)
         SELECT 'default', 'cron:expired', now() - make_interval(secs => i),
                now() - interval '1 second'
         FROM generate_series(1, 2) AS s(i)",
    )
    .execute(db.queue.pool())
    .await
    .unwrap();

    let report = leader.sweep().await.unwrap();
    assert!(report.leader);
    assert_eq!(report.purged_jobs, 1);
    assert!(report.has_more_work());
    assert!(report.unfinished.expired_jobs);
    assert!(report.unfinished.cron_occurrences);
    assert!(!report.unfinished.workers);
    assert!(!report.unfinished.stuck_jobs);

    let only_jobs = pgqueue::SweepOperations { expired_jobs: true, ..pgqueue::SweepOperations::NONE };
    let next = leader.sweep_operations(only_jobs).await.unwrap();
    assert_eq!(next.purged_jobs, 1);
    assert_eq!(next.unfinished, only_jobs, "a full batch may have more work");
    assert_eq!(count_jobs_named(&db, "purge_me").await, 0);

    let drained = leader.sweep_operations(only_jobs).await.unwrap();
    assert_eq!(drained.purged_jobs, 0);
    assert_eq!(drained.unfinished, pgqueue::SweepOperations::NONE);
    assert!(!drained.has_more_work());
    assert_eq!(
        sqlx::query_scalar::<_, i64>("SELECT count(*) FROM pgqueue.cron_occurrences")
            .fetch_one(db.queue.pool())
            .await
            .unwrap(),
        1,
        "the drain left the cron occurrence purge out, so it did not run"
    );
    leader.release().await;
}

#[sqlx::test(migrations = "./migrations")]
async fn test_sweep_drain_stops_at_the_pass_budget(pool: PgPool) {
    // One row per pass makes the drain's pass budget directly observable, so the backlog outruns that budget by enough
    // that draining it whole is impossible in one tick.
    const BACKLOG: i64 = 300;
    const MAX_SWEEP_DRAIN_PASSES: i64 = 256;

    let db = TestDb::with(pool.clone(), |builder| builder.sweep_batch_size(1)).await;
    insert_expired_jobs(&db, BACKLOG).await;
    let worker = Worker::builder(db.queue.clone())
        .timers(WorkerTimers {
            abort: Duration::from_secs(600),
            schedule: Duration::from_secs(600),
            sweep: Duration::from_secs(600),
            worker_info: Duration::from_secs(600),
        })
        .poll_interval(Duration::from_secs(600))
        .register_job(counts)
        .state(Arc::new(AtomicU32::new(0)))
        .build()
        .unwrap();
    let shutdown = CancellationToken::new();
    // Far longer than the drain takes, so that the pass budget ends it and not the clock.
    let run =
        tokio::spawn(pgqueue::__test_support::run_worker_sweeper(worker, shutdown.clone(), Duration::from_secs(60)));

    wait_until(Duration::from_secs(5), Duration::from_millis(20), "sweeper never drained a batch", || async {
        count_jobs_named(&db, "purge_me").await < BACKLOG
    })
    .await;
    let mut remaining = count_jobs_named(&db, "purge_me").await;
    let settled = tokio::time::Instant::now() + Duration::from_secs(15);
    loop {
        tokio::time::sleep(Duration::from_millis(100)).await;
        let next = count_jobs_named(&db, "purge_me").await;
        if next == remaining {
            break;
        }
        assert!(tokio::time::Instant::now() < settled, "the sweep drain never settled: {next} of {BACKLOG} left");
        remaining = next;
    }

    let purged = BACKLOG - remaining;
    assert!(
        (1..=MAX_SWEEP_DRAIN_PASSES).contains(&purged),
        "one tick purged {purged} of {BACKLOG} rows, outside the 1..={MAX_SWEEP_DRAIN_PASSES} pass budget"
    );

    shutdown.cancel();
    tokio::time::timeout(Duration::from_secs(10), run).await.expect("the sweeper did not stop").unwrap();
}

/// A sweeper that never catches up is otherwise invisible: retention silently falls behind and the only symptom is a
/// table that keeps growing.
#[sqlx::test(migrations = "./migrations")]
async fn test_sweeper_reports_unhealthy_when_it_stays_behind(pool: PgPool) {
    // Far more expired rows than three drains can retire at one row per pass, so every tick ends on a budget with work
    // still pending.
    const BACKLOG: i64 = 1_200;

    let db = TestDb::with(pool.clone(), |builder| builder.sweep_batch_size(1)).await;
    insert_expired_jobs(&db, BACKLOG).await;
    let worker = Worker::builder(db.queue.clone())
        .timers(WorkerTimers {
            abort: Duration::from_secs(600),
            schedule: Duration::from_secs(600),
            sweep: Duration::from_millis(50),
            worker_info: Duration::from_secs(600),
        })
        .poll_interval(Duration::from_secs(600))
        .register_job(counts)
        .state(Arc::new(AtomicU32::new(0)))
        .build()
        .unwrap();
    let health = worker.health();
    let shutdown = CancellationToken::new();
    let run =
        tokio::spawn(pgqueue::__test_support::run_worker_sweeper(worker, shutdown.clone(), Duration::from_millis(150)));

    wait_until(
        Duration::from_secs(30),
        Duration::from_millis(20),
        "sweeper never reported that it was falling behind",
        || async {
            health
                .snapshot()
                .failures
                .iter()
                .any(|failure| failure.component == WorkerComponent::Sweeper && failure.message.contains("behind"))
        },
    )
    .await;

    shutdown.cancel();
    tokio::time::timeout(Duration::from_secs(10), run).await.expect("the sweeper did not stop").unwrap();
}

/// All four handler-vs-sweeper-abort races share one sweep leader and one worker: a user abort overriding the
/// sweeper-marked window (even with undecodable `meta`), a retryable failure preserving the handler's error and
/// succeeding on attempt 2, a successful handler finishing through a sweeper abort, and a final failure preserving its
/// error through a sweeper abort.
#[sqlx::test(migrations = "./migrations")]
async fn test_sweeper_marked_abort_races_with_handler_outcomes(pool: PgPool) {
    let db = TestDb::with(pool.clone(), |builder| builder.sweep_grace(Duration::from_secs(60))).await;
    let mut sweeper = db.queue.sweeper();
    assert!(sweeper.sweep().await.unwrap().leader);

    let h_user_abort = db.queue.enqueue(fails_as_sweeper_marks::job(())).await.unwrap().unwrap();
    let h_retry_err = db.queue.enqueue(fails_then_parks_as_sweeper_marks::job(())).await.unwrap().unwrap();
    let h_ok = db.queue.enqueue(succeeds_as_sweeper_marks::job(())).await.unwrap().unwrap();
    let h_final_fail = db.queue.enqueue(fails_as_sweeper_marks::job(()).max_attempts(1)).await.unwrap().unwrap();

    let gate = HandlerGate::default();
    let retry_race = SweepFailureReasonRace::default();
    // Keep the abort poll asleep so every handler settles against its sweeper-marked `aborting` row directly.
    let worker = test_worker(db.queue.clone())
        .register_job(fails_as_sweeper_marks)
        .register_job(fails_then_parks_as_sweeper_marks)
        .register_job(succeeds_as_sweeper_marks)
        .state(gate.clone())
        .state(retry_race.clone())
        .concurrency(4)
        .timers(WorkerTimers { abort: Duration::from_secs(3_600), ..test_timers() })
        .build()
        .unwrap();
    let worker_id = worker.id();
    let token = CancellationToken::new();
    let run = tokio::spawn(worker.run_until(token.clone()));

    for _ in 0..3 {
        gate.started().await;
    }
    retry_race.first.started().await;
    wait_for_worker_lease(&db.queue, worker_id).await;

    let ids = [
        h_user_abort.id(),
        h_retry_err.id(),
        h_ok.id(),
        h_final_fail.id(),
    ];
    for id in ids {
        backdate_job_liveness(&db, id).await;
    }
    let cancelling: HashSet<Uuid> = sweeper.sweep().await.unwrap().cancelling.into_iter().collect();
    assert_eq!(cancelling, HashSet::from(ids));

    assert!(
        db.queue.abort_job(h_user_abort.id(), "operator said stop").await.unwrap(),
        "the abort claims the sweeper-marked row"
    );
    // Classifying a refused retry must not depend on decoding a document changed by a SQL writer.
    sqlx::query("UPDATE pgqueue.jobs SET meta = (repeat('[', 130) || '0' || repeat(']', 130))::jsonb WHERE id = $1")
        .bind(h_user_abort.id())
        .execute(&pool)
        .await
        .unwrap();

    for _ in 0..3 {
        gate.release();
    }
    retry_race.first.release();

    let error = h_user_abort.wait(Some(Duration::from_secs(5))).await.unwrap_err();
    assert!(matches!(error, Error::Job(ref error) if error.kind == JobErrorKind::Aborted), "{error}");
    assert!(error.to_string().contains("operator said stop"), "{error}");
    let attempts = sqlx::query_scalar::<_, i32>("SELECT attempts FROM pgqueue.jobs WHERE id = $1")
        .bind(h_user_abort.id())
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(attempts, 1, "the user-aborted job never ran again");

    let ok_row = wait_terminal(&db.queue, h_ok.id(), 5).await;
    assert_eq!((ok_row.status, ok_row.attempts), (JobStatus::Complete, 1));

    let final_row = wait_terminal(&db.queue, h_final_fail.id(), 5).await;
    assert_eq!(final_row.status, JobStatus::Failed);
    assert_eq!(final_row.error.as_deref(), Some("failed: handler failed as sweep abort landed"));

    // Read the retried row while attempt 2 is parked so the real handler failure is observed before completion.
    retry_race.second.started().await;
    let mid_retry = db.queue.fetch_job(h_retry_err.id()).await.unwrap().expect("the requeued job row");
    assert_eq!(mid_retry.attempts, 2);
    assert_eq!(
        mid_retry.error.as_deref(),
        Some("failed: the real handler failure"),
        "the retry must report why the attempt failed, not the sweeper's marker"
    );
    retry_race.second.release();
    let retried_row = wait_terminal(&db.queue, h_retry_err.id(), 10).await;
    assert_eq!((retried_row.status, retried_row.attempts), (JobStatus::Complete, 2));
    assert_eq!(db.queue.counts().await.unwrap().queued, 0);

    stop_run(&token, run).await;
    sweeper.release().await;
}

/// Deterministic extract, decode, and unstorable-output failures must fail on attempt 1 without spending retries,
/// sanitize NUL bytes in errors, keep `Finalize` health clean, and release their processor slot for the follow-up job.
#[sqlx::test(migrations = "./migrations")]
async fn test_worker_finalizes_deterministic_extract_decode_and_unstorable_outcomes(pool: PgPool) {
    let db = TestDb::with(pool.clone(), |builder| builder.sweep_grace(Duration::from_secs(60))).await;
    let missing_state_id = db.queue.enqueue(needs_missing_state::job(())).await.unwrap().job_id();
    let bad_payload_id =
        db.queue.enqueue_raw(JobRequest::new("decodes_payload", json!({"wrong": "shape"}))).await.unwrap().job_id();
    let decode_err_id = db.queue.enqueue(returns_decode_error::job(())).await.unwrap().job_id();
    let nul_result_id = db.queue.enqueue(repro_nul_result::job(())).await.unwrap().job_id();
    let nul_error_id = db.queue.enqueue(repro_nul_error::job(())).await.unwrap().job_id();
    let mut num_ids = Vec::new();
    for number in ["1e200000", "1e-20000", "1e308"] {
        num_ids.push(db.queue.enqueue(arbitrary_number::job(number.into())).await.unwrap().job_id());
    }
    let nul_job_err_id = db.queue.enqueue(repro_nul_job_error::job(())).await.unwrap().job_id();
    let deep_result_id = db.queue.enqueue(repro_deep_result::job(())).await.unwrap().job_id();
    let canary_id = db.queue.enqueue(repro_noop::job(())).await.unwrap().job_id();

    let worker = test_worker(db.queue.clone())
        .register_job(needs_missing_state)
        .register_job(decodes_payload)
        .register_job(returns_decode_error)
        .register_job(repro_nul_result)
        .register_job(repro_nul_error)
        .register_job(arbitrary_number)
        .register_job(repro_nul_job_error)
        .register_job(repro_deep_result)
        .register_job(repro_noop)
        // One slot, so the trailing canary runs only once every earlier failure has released its slot.
        .concurrency(1)
        .build()
        .unwrap();
    let health = worker.health();
    let token = CancellationToken::new();
    let run = tokio::spawn(worker.run_until(token.clone()));

    let missing_row = wait_terminal(&db.queue, missing_state_id, 15).await;
    let payload_row = wait_terminal(&db.queue, bad_payload_id, 15).await;
    let decode_row = wait_terminal(&db.queue, decode_err_id, 15).await;
    let nul_result_row = wait_terminal(&db.queue, nul_result_id, 15).await;
    let nul_error_row = wait_terminal(&db.queue, nul_error_id, 15).await;
    let mut num_rows = Vec::new();
    for id in num_ids {
        num_rows.push(wait_terminal(&db.queue, id, 15).await);
    }
    let nul_job_err_row = wait_terminal(&db.queue, nul_job_err_id, 15).await;
    let deep_row = wait_terminal(&db.queue, deep_result_id, 15).await;
    let canary_row = wait_terminal(&db.queue, canary_id, 15).await;
    stop_run(&token, run).await;

    assert_eq!((missing_row.status, missing_row.attempts), (JobStatus::Failed, 1));
    let missing_err = missing_row.error.as_deref().unwrap_or_default();
    assert!(missing_err.starts_with("extract:") && missing_err.contains("Uuid"), "{missing_err:?}");

    assert_eq!((payload_row.status, payload_row.attempts), (JobStatus::Failed, 1));
    assert!(payload_row.error.as_deref().unwrap_or_default().starts_with("decode:"), "{:?}", payload_row.error);

    assert_eq!((decode_row.status, decode_row.attempts), (JobStatus::Failed, 1));
    assert_eq!(decode_row.error.as_deref(), Some("decode: handler decode failure"));

    assert_eq!((nul_result_row.status, nul_result_row.attempts), (JobStatus::Failed, 1));
    assert_eq!(nul_result_row.error.as_deref(), Some("decode: result encode: job result must not contain NUL"));
    assert!(nul_result_row.result.is_none(), "{:?}", nul_result_row.result);

    assert_eq!(
        (nul_error_row.status, nul_error_row.error.as_deref()),
        (JobStatus::Failed, Some("failed: bad\u{fffd}message"))
    );

    for row in &num_rows[..2] {
        assert_eq!((row.status, row.attempts), (JobStatus::Failed, 1));
        assert!(row.error.as_deref().unwrap().starts_with("decode: result encode:"));
        assert!(row.result.is_none());
    }
    assert_eq!(num_rows[2].status, JobStatus::Complete);
    assert_eq!(num_rows[2].result.as_ref().unwrap().to_string(), format!("1{}", "0".repeat(308)));

    assert_eq!(
        (nul_job_err_row.status, nul_job_err_row.error.as_deref()),
        (JobStatus::Failed, Some("failed: bad\u{fffd}input"))
    );

    assert_eq!((deep_row.status, deep_row.attempts), (JobStatus::Failed, 1));
    assert_eq!(
        deep_row.error.as_deref(),
        Some("decode: result encode: job result must not nest deeper than 127 levels")
    );
    assert!(deep_row.result.is_none(), "{:?}", deep_row.result);

    assert_eq!(canary_row.status, JobStatus::Complete, "the single processor slot must come back");
    assert!(!health.snapshot().failures.iter().any(|failure| failure.component == WorkerComponent::Finalize));
}

/// serde quotes a value that does not fit the job's type, and more people can often read logs than payloads.
#[sqlx::test(migrations = "./migrations")]
async fn test_a_payload_value_that_does_not_decode_is_stored_but_not_logged(pool: PgPool) {
    let db = TestDb::new(pool).await;
    let left_out = "the payload does not match the job's type; if the job is kept, its `error` says why";
    for (name, payload, stored, logged, attempts) in [
        (
            "decodes_payload",
            json!("alice@example.com"),
            "alice@example.com",
            format!("decode: payload decode: {left_out}"),
            1,
        ),
        (
            "decodes_payload",
            json!({"wrong": "alice@example.com"}),
            "missing field `tag`",
            "decode: payload decode: missing field `tag`".into(),
            1,
        ),
        (
            "waited_for_a_payload_error",
            json!(null),
            "alice@example.com",
            format!("failed: decode: payload decode: {left_out}"),
            2,
        ),
    ] {
        let (lines, _recording) = Lines::start();
        let job = new_job(name, |job| {
            job.payload = payload;
            job.config.max_attempts = 2;
        });
        let id = db.queue.enqueue_raw(job).await.unwrap().job_id();
        let worker = test_worker(db.queue.clone())
            .register_job(decodes_payload)
            .register_job(waited_for_a_payload_error)
            .burst(true)
            .dequeue_timeout(Duration::from_millis(50))
            .build()
            .unwrap();
        worker.run_until(CancellationToken::new()).await.unwrap();

        let error = db.queue.fetch_job(id).await.unwrap().unwrap().error.unwrap();
        assert!(error.contains(stored), "{error:?}");
        let failures = [
            lines.saying("job attempt failed; retrying"),
            lines.saying("job failed"),
        ]
        .concat();
        let errors = failures.iter().map(|line| &line.fields["error"]).collect::<Vec<_>>();
        assert_eq!(errors, vec![&json!(logged); attempts]);
        assert!(!lines.mention("alice@example.com"));
    }
}

/// A worker missing a job's handler bounces the row with a refund, delay, stored reason, and dispatch degradation; in a
/// mixed batch it completes handled jobs without letting unhandled ones block them.
#[sqlx::test(migrations = "./migrations")]
async fn test_unhandled_jobs_bounce_with_refund_and_do_not_block_handled_work(pool: PgPool) {
    let db = TestDb::new(pool.clone()).await;
    let bounced = db.queue.enqueue(counts::job(())).await.unwrap().unwrap();

    let worker = test_worker(db.queue.clone())
        .register_job(always_fails)
        .burst(true)
        .dequeue_timeout(Duration::from_millis(150))
        .build()
        .unwrap();
    let health = worker.health();
    let before = jiff::Timestamp::now();
    worker.run_until(CancellationToken::new()).await.unwrap();

    let row = bounced.fetch_job().await.unwrap();
    assert_eq!(row.status, JobStatus::Queued);
    assert_eq!(row.error.as_deref(), Some("no handler registered for job \"counts\""));
    assert_eq!((row.attempts, row.max_attempts), (1, 2), "the bounce must refund the attempt, not burn it");
    assert!(
        row.scheduled_at > before + jiff::SignedDuration::from_secs(5),
        "the bounce must delay the row so the same worker does not respin it: scheduled_at {}",
        row.scheduled_at
    );
    let failure = health
        .snapshot()
        .failures
        .into_iter()
        .find(|failure| failure.component == WorkerComponent::Dispatch)
        .expect("an unhandled job must degrade dispatch health");
    assert!(failure.message.contains("counts"), "{}", failure.message);

    // Collapse the bounce delay and mix two more handled jobs with an unhandled one in a single batch.
    sqlx::query("UPDATE pgqueue.jobs SET scheduled_at = now() WHERE id = $1")
        .bind(bounced.id())
        .execute(db.queue.pool())
        .await
        .unwrap();
    db.queue.enqueue_raw(JobRequest::new("unhandled", json!(null))).await.unwrap();
    let handles = vec![
        bounced,
        db.queue.enqueue(counts::job(())).await.unwrap().unwrap(),
        db.queue.enqueue(counts::job(())).await.unwrap().unwrap(),
    ];

    let counter = Arc::new(AtomicU32::new(0));
    test_worker(db.queue.clone())
        .register_job(counts)
        .state(counter.clone())
        .concurrency(3)
        .burst(true)
        .dequeue_timeout(Duration::from_millis(150))
        .build()
        .unwrap()
        .run_until(CancellationToken::new())
        .await
        .unwrap();

    assert_eq!(counter.load(Ordering::SeqCst), 3);
    for handle in handles {
        assert_eq!(handle.fetch_job().await.unwrap().status, JobStatus::Complete);
    }
    let (status, error) = sqlx::query_as::<_, (String, Option<String>)>(
        "SELECT status, error FROM pgqueue.jobs WHERE name = 'unhandled'",
    )
    .fetch_one(db.queue.pool())
    .await
    .unwrap();
    assert_eq!(status, "queued", "a bounced job waits for a worker that registers its handler");
    assert_eq!(error.as_deref(), Some("no handler registered for job \"unhandled\""));
}

/// Matched against `pg_stat_activity.query`, which PostgreSQL truncates at
/// `track_activity_query_size` — 1 KB by default. So the marker has to be at
/// the *start* of the claim rather than anywhere inside it: a marker past
/// 1 KB is invisible here, which reads exactly like a worker that never
/// paused. `claim_lock` opens the claim statement and appears in nothing
/// else.
const DEQUEUE_STATEMENT: &str = "%WITH claim_lock AS MATERIALIZED%";

const DEQUEUE_HANDOFF_GATE: i32 = 20_561;
const DEQUEUE_CONNECTION_GATE: i32 = 20_562;
const SHUTDOWN_REQUEUE_GATE: i32 = 20_563;

async fn install_dequeue_handoff_gate(pool: &PgPool) {
    install_statement_gate(
        pool,
        "wait_at_dequeue_handoff",
        DEQUEUE_HANDOFF_GATE,
        "UPDATE",
        "OLD.status = 'queued' AND NEW.status = 'running'",
    )
    .await;
}

async fn install_shutdown_requeue_gate(pool: &PgPool) {
    install_statement_gate(
        pool,
        "wait_at_shutdown_requeue",
        SHUTDOWN_REQUEUE_GATE,
        "UPDATE",
        "OLD.status = 'running' AND NEW.status = 'queued' AND NEW.error = 'cancelled'",
    )
    .await;
}

/// Cancelled dequeue, sweep, dashboard-read, and wait-registration operations over a silenced socket must end their
/// server lock waits and release their pool slots promptly.
#[sqlx::test(migrations = "./migrations")]
async fn test_cancelled_silent_queries_release_pool_slots_and_lock_waits(pool: PgPool) {
    let control = TestDb::new(pool_with_max(&pool, 1).await).await;
    // Long enough to see every operation wait at once on a loaded machine.
    let lock_timeout = Duration::from_secs(2);

    // Part 1: Dequeue, Sweep, and Dashboard reads share one ACCESS EXCLUSIVE table lock concurrently.
    let (relay_dequeue, q_dequeue) = relayed_queue(&pool, 1).await;
    let (relay_sweep, q_sweep) = relayed_queue(&pool, 1).await;
    let (relay_dash, q_dash) = relayed_queue(&pool, 1).await;
    for queue in [&q_dequeue, &q_sweep, &q_dash] {
        pgqueue::__test_support::set_lock_timeouts(queue, lock_timeout, lock_timeout);
    }
    q_dequeue.enqueue(counts::job(())).await.unwrap().unwrap();

    let mut holder = pool.begin().await.unwrap();
    sqlx::query("LOCK TABLE pgqueue.jobs IN ACCESS EXCLUSIVE MODE").execute(&mut *holder).await.unwrap();

    let w_dequeue = q_dequeue.clone();
    let op_dequeue = tokio::spawn(async move {
        w_dequeue.dequeue(1, Uuid::now_v7()).await.unwrap();
    });
    let w_sweep = q_sweep.clone();
    let op_sweep = tokio::spawn(async move {
        w_sweep.sweeper().sweep().await.unwrap();
    });
    let w_dash = q_dash.clone();
    let op_dash = tokio::spawn(async move {
        let router = pgqueue::Dashboard::new([w_dash]).allow_unauthenticated().router().unwrap();
        crate::dashboard_test::request(&router, "GET", "/api/queues/default/jobs", None).await;
    });

    tokio::join!(
        wait_for_lock_waiter(&control, DEQUEUE_STATEMENT, "dequeue never reached the table lock"),
        wait_for_lock_waiter(&control, "%AS swept,%", "sweep never reached the table lock"),
        wait_for_lock_waiter(&control, "%WITH keys AS (%", "dashboard read never reached the table lock"),
    );
    relay_dequeue.silence_open_connections();
    relay_sweep.silence_open_connections();
    relay_dash.silence_open_connections();
    op_dequeue.abort();
    op_sweep.abort();
    op_dash.abort();
    assert!(op_dequeue.await.unwrap_err().is_cancelled());
    assert!(op_sweep.await.unwrap_err().is_cancelled());
    assert!(op_dash.await.unwrap_err().is_cancelled());

    wait_until(Duration::from_secs(20), Duration::from_millis(20), "cancelled backends still waiting", || async {
        lock_waiters(control.queue.pool(), None).await == 0
    })
    .await;
    holder.rollback().await.unwrap();
    for queue in [&q_dequeue, &q_sweep, &q_dash] {
        tokio::time::timeout(Duration::from_secs(10), queue.counts())
            .await
            .expect("cancelled query pinned the pool")
            .unwrap();
        queue.pool().close().await;
    }

    // Part 2: Wait registration reads first, so a SHARE lock lets the read pass and blocks `UPDATE ... SET awaited`.
    let (relay_wait, q_wait) = relayed_queue(&pool, 1).await;
    pgqueue::__test_support::set_lock_timeouts(&q_wait, lock_timeout, lock_timeout);
    let handle = q_wait.enqueue(counts::job(())).await.unwrap().unwrap();
    let mut holder = pool.begin().await.unwrap();
    sqlx::query("LOCK TABLE pgqueue.jobs IN SHARE MODE").execute(&mut *holder).await.unwrap();
    let op_wait = tokio::spawn(async move {
        handle.wait(None).await.unwrap();
    });
    wait_for_lock_waiter(&control, "%UPDATE pgqueue.jobs SET awaited%", "wait never reached the table lock").await;
    relay_wait.silence_open_connections();
    op_wait.abort();
    assert!(op_wait.await.unwrap_err().is_cancelled());
    wait_until(Duration::from_secs(20), Duration::from_millis(20), "cancelled wait backend still waiting", || async {
        lock_waiters(control.queue.pool(), None).await == 0
    })
    .await;
    holder.rollback().await.unwrap();
    tokio::time::timeout(Duration::from_secs(10), q_wait.counts())
        .await
        .expect("cancelled wait pinned the pool")
        .unwrap();
    q_wait.pool().close().await;
}

#[sqlx::test(migrations = "./migrations")]
async fn test_cancelled_silent_probe_leaves_a_connection_for_claim_recovery(pool: PgPool) {
    let control = TestDb::new(pool_with_max(&pool, 1).await).await;
    let (relay, queue) = relayed_queue(&pool, 1).await;
    pgqueue::__test_support::set_lock_timeouts(&queue, Duration::from_millis(250), Duration::from_millis(250));
    let worker_id = Uuid::now_v7();
    control.queue.write_worker_info(worker_id, json!({}), None, Duration::from_secs(60)).await.unwrap();
    let handle = control.queue.enqueue(counts::job(())).await.unwrap().unwrap();
    install_dequeue_handoff_gate(&pool).await;
    let gate = hold_gate(&pool, DEQUEUE_HANDOFF_GATE, &control.database).await;
    let holder = pool.begin().await.unwrap();
    let worker = queue.clone();
    let dequeue = tokio::spawn(async move { pgqueue::__test_support::dequeue_worker(&worker, 2, worker_id).await });
    wait_for_lock_waiter(&control, DEQUEUE_STATEMENT, "worker did not pause on the claim").await;

    let holder = block_post_commit_probe(&control, gate, holder).await;
    relay.silence_open_connections();
    dequeue.abort();
    assert!(dequeue.await.unwrap_err().is_cancelled());
    holder.rollback().await.unwrap();

    let recovered = wait_status(&control.queue, handle.id(), JobStatus::Queued, 10).await;
    assert_eq!(recovered.refunds, 1);
    queue.pool().close().await;
}

async fn block_post_commit_probe(
    control: &TestDb,
    gate: sqlx::PgTransaction<'static>,
    mut holder: sqlx::PgTransaction<'static>,
) -> sqlx::PgTransaction<'static> {
    // Queue the table lock behind the claim, so the underfilled batch commits before the probe blocks.
    let lock = tokio::spawn(async move {
        sqlx::query("LOCK TABLE pgqueue.jobs IN ACCESS EXCLUSIVE MODE").execute(&mut *holder).await.unwrap();
        holder
    });
    wait_for_lock_waiter(control, "%LOCK TABLE pgqueue.jobs%", "table lock was not queued").await;
    gate.rollback().await.unwrap();
    let holder = lock.await.unwrap();
    wait_for_lock_waiter(control, DEQUEUE_PROBE, "worker did not reach the probe").await;
    holder
}

#[sqlx::test(migrations = "./migrations")]
async fn test_dequeue_worker_returns_committed_batch_when_post_commit_probe_fails(pool: PgPool) {
    let control = TestDb::new(pool_with_max(&pool, 1).await).await;
    let releases = Arc::new(AtomicU32::new(0));
    let counter = releases.clone();
    let worker_pool = sqlx::postgres::PgPoolOptions::new()
        .max_connections(1)
        .after_release(move |_, _| {
            counter.fetch_add(1, Ordering::SeqCst);
            Box::pin(async { Ok(true) })
        })
        .connect_with(pool.connect_options().as_ref().clone())
        .await
        .unwrap();
    let worker = TestDb::new(worker_pool).await.queue;
    pgqueue::__test_support::set_lock_timeouts(&worker, Duration::from_millis(250), Duration::from_millis(250));
    let worker_id = Uuid::now_v7();
    control.queue.write_worker_info(worker_id, json!({}), None, Duration::from_secs(60)).await.unwrap();
    let handle = control.queue.enqueue(counts::job(())).await.unwrap().unwrap();
    install_dequeue_handoff_gate(&pool).await;
    let gate = hold_gate(&pool, DEQUEUE_HANDOFF_GATE, &control.database).await;
    let holder = pool.begin().await.unwrap();
    let dequeue = tokio::spawn(async move { pgqueue::__test_support::dequeue_worker(&worker, 2, worker_id).await });
    wait_for_lock_waiter(&control, DEQUEUE_STATEMENT, "worker did not pause while claiming the job").await;
    let before = releases.load(Ordering::SeqCst);
    let holder = block_post_commit_probe(&control, gate, holder).await;
    assert_eq!(releases.load(Ordering::SeqCst), before, "a release ping could strand the unacknowledged claim");
    let jobs = tokio::time::timeout(Duration::from_secs(5), dequeue)
        .await
        .expect("worker dequeue did not return after its probe timed out")
        .unwrap()
        .expect("post-commit probe failure discarded the committed batch");
    holder.rollback().await.unwrap();
    assert_eq!(jobs.len(), 1);
    assert_eq!(jobs[0].id, handle.id());
    assert_eq!(jobs[0].status, JobStatus::Running);
    assert_eq!(jobs[0].worker_id, Some(worker_id));

    assert!(control.queue.finish(&jobs[0], JobStatus::Complete, Some(json!(null)), None).await.unwrap());
    assert_eq!(handle.fetch_job().await.unwrap().status, JobStatus::Complete);
}

/// The subject is the shutdown handoff, so the worker's own sweeper must not
/// race it. This test holds a row lock on `pgqueue.workers` to freeze the
/// worker's heartbeat, so its 75ms lease lapses on purpose — and under
/// `sweep_grace(MIN_SWEEP_GRACE)` a lapsed lease makes the buffered attempt recoverable
/// immediately, letting the sweep leader mark it `aborting` before the assertion
/// below reads it. The cushion is the same one `test_worker_times_out_slow_job`
/// needs, for the same reason.
#[sqlx::test(migrations = "./migrations")]
async fn test_graceful_shutdown_waits_for_buffered_job_requeue(pool: PgPool) {
    let control = TestDb::new(pool_with_max(&pool, 6).await).await;
    let db = TestDb::with(pool_with_max(&pool, 5).await, |builder| builder.sweep_grace(Duration::from_secs(60))).await;
    install_dequeue_handoff_gate(control.queue.pool()).await;
    install_shutdown_requeue_gate(control.queue.pool()).await;

    let dequeue_gate = hold_gate(control.queue.pool(), DEQUEUE_HANDOFF_GATE, &control.database).await;
    let requeue_gate = hold_gate(control.queue.pool(), SHUTDOWN_REQUEUE_GATE, &control.database).await;

    let counter = Arc::new(AtomicU32::new(0));
    let handle = control.queue.enqueue(counts::job(())).await.unwrap().unwrap();
    let worker = pgqueue::__test_support::worker_shutdown_timeouts(
        test_worker(db.queue.clone())
            .register_job(counts)
            .state(counter.clone())
            .concurrency(1)
            .timers(WorkerTimers {
                abort: Duration::from_secs(60),
                worker_info: Duration::from_millis(25),
                ..test_timers()
            })
            .shutdown_grace(Duration::from_secs(10)),
        // The dequeue held up below has to outlast the stop, for which a stop gives it as long as a write.
        WorkerShutdownTimeouts {
            shutdown_step: Duration::from_millis(250),
            retry_interval: Duration::from_millis(50),
            ..WorkerShutdownTimeouts::default()
        },
    )
    .build()
    .unwrap();
    let worker_id = worker.id();
    let token = CancellationToken::new();
    let mut run = tokio::spawn(worker.run_until(token.clone()));

    wait_for_lock_waiter(&control, DEQUEUE_STATEMENT, "worker did not pause while dequeuing").await;
    let mut worker_gate = control.queue.pool().begin().await.unwrap();
    sqlx::query("UPDATE pgqueue.workers SET expires_at = now() - interval '1 second' WHERE id = $1")
        .bind(worker_id)
        .execute(&mut *worker_gate)
        .await
        .unwrap();

    token.cancel();
    wait_for_lock_waiter(
        &control,
        "%UPDATE pgqueue.workers SET accepting = false%",
        "shutdown did not freeze worker intake",
    )
    .await;
    dequeue_gate.rollback().await.unwrap();
    wait_for_lock_waiter(&control, "%WITH requeued AS (%", "fetcher did not begin draining its buffered job").await;
    worker_gate.rollback().await.unwrap();
    assert_eq!(handle.fetch_job().await.unwrap().status, JobStatus::Running);

    wait_for_worker_intake_closed(&control, worker_id).await;
    assert!(
        tokio::time::timeout(Duration::from_millis(100), &mut run).await.is_err(),
        "worker returned before its buffered job was requeued"
    );

    requeue_gate.rollback().await.unwrap();
    tokio::time::timeout(Duration::from_secs(5), run)
        .await
        .expect("worker did not finish after its buffered job was requeued")
        .unwrap()
        .unwrap();

    let row = handle.fetch_job().await.unwrap();
    assert_eq!(counter.load(Ordering::SeqCst), 0);
    assert_eq!(row.status, JobStatus::Queued);
    assert_eq!(row.error.as_deref(), Some("cancelled"));
    assert_eq!(db.queue.stats().retried, 1);
}

#[sqlx::test(migrations = "./migrations")]
async fn test_graceful_shutdown_finalizes_abort_when_job_is_buffered(pool: PgPool) {
    let control = TestDb::new(pool_with_max(&pool, 5).await).await;
    let db = TestDb::new(pool_with_max(&pool, 2).await).await;
    let counter = Arc::new(AtomicU32::new(0));
    let probe = HandlerGate::default();
    let grace_job = control.queue.enqueue(quick_nap::job(())).await.unwrap().unwrap();

    let worker = test_worker(db.queue.clone())
        .register_job(counts)
        .register_job(quick_nap)
        .state(counter.clone())
        .state(probe.clone())
        .concurrency(3)
        .timers(WorkerTimers { abort: Duration::from_secs(60), worker_info: Duration::from_secs(60), ..test_timers() })
        .shutdown_grace(Duration::from_secs(10))
        .build()
        .unwrap();
    let worker_id = worker.id();
    let token = CancellationToken::new();
    let run = tokio::spawn(worker.run_until(token.clone()));

    probe.started().await;
    install_dequeue_handoff_gate(control.queue.pool()).await;
    let dequeue_gate = hold_gate(control.queue.pool(), DEQUEUE_HANDOFF_GATE, &control.database).await;
    let connection_gate = hold_gate(control.queue.pool(), DEQUEUE_CONNECTION_GATE, &control.database).await;
    let handle = control.queue.enqueue(counts::job(()).timeout(Duration::from_secs(60 * 60))).await.unwrap().unwrap();
    wait_for_lock_waiter(&control, DEQUEUE_STATEMENT, "worker did not pause while dequeuing").await;

    let mut worker_gate = control.queue.pool().begin().await.unwrap();
    sqlx::query("UPDATE pgqueue.workers SET expires_at = now() - interval '1 second' WHERE id = $1")
        .bind(worker_id)
        .execute(&mut *worker_gate)
        .await
        .unwrap();
    token.cancel();
    wait_for_lock_waiter(
        &control,
        "%UPDATE pgqueue.workers SET accepting = false%",
        "shutdown did not freeze worker intake",
    )
    .await;

    let worker_pool = db.queue.pool().clone();
    let database = db.database.clone();
    let mut connection_stealer = tokio::spawn(async move {
        sqlx::query("SELECT pg_advisory_xact_lock($1, hashtext($2))")
            .bind(DEQUEUE_CONNECTION_GATE)
            .bind(database)
            .execute(&worker_pool)
            .await
    });
    assert!(
        tokio::time::timeout(Duration::from_millis(100), &mut connection_stealer).await.is_err(),
        "worker pool connections were not occupied by dequeue and shutdown"
    );

    dequeue_gate.rollback().await.unwrap();
    wait_for_lock_waiter(
        &control,
        "%SELECT pg_advisory_xact_lock($1, hashtext($2))%",
        "worker connection was not held after committing its dequeue",
    )
    .await;
    assert_eq!(handle.fetch_job().await.unwrap().status, JobStatus::Running);

    assert!(handle.abort("buffered abort").await.unwrap());
    assert_eq!(handle.fetch_job().await.unwrap().status, JobStatus::Aborting);
    connection_gate.rollback().await.unwrap();
    connection_stealer.await.unwrap().unwrap();

    // The lease row stays locked meanwhile: giving a job back must not wait for it.
    let aborted = tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let row = handle.fetch_job().await.unwrap();
            if row.status == JobStatus::Aborted {
                return row;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await;
    worker_gate.rollback().await.unwrap();
    probe.release();
    let run_result =
        tokio::time::timeout(Duration::from_secs(5), run).await.expect("worker did not finish graceful shutdown");

    let row = aborted.expect("buffered abort was not finalized");
    run_result.unwrap().unwrap();
    assert_eq!(counter.load(Ordering::SeqCst), 0);
    assert_eq!(row.status, JobStatus::Aborted);
    assert_eq!(row.error.as_deref(), Some("buffered abort"));
    assert!(row.completed_at.is_some());
    assert_eq!(grace_job.fetch_job().await.unwrap().status, JobStatus::Complete);
}

#[sqlx::test(migrations = "./migrations")]
async fn test_run_until_requeues_inflight_jobs_when_aborted(pool: PgPool) {
    let db = TestDb::new(pool.clone()).await;
    let handle = db.queue.enqueue(slow_but_abortable::job(())).await.unwrap().unwrap();
    let worker = test_worker(db.queue.clone())
        .register_job(slow_but_abortable)
        .shutdown_grace(Duration::from_millis(100))
        .build()
        .unwrap();
    let worker_id = worker.id();
    let run = tokio::spawn(worker.run_until(CancellationToken::new()));

    wait_status(&db.queue, handle.id(), JobStatus::Running, 10).await;
    run.abort();
    assert!(run.await.unwrap_err().is_cancelled());

    let row = wait_status(&db.queue, handle.id(), JobStatus::Queued, 10).await;
    assert_eq!(row.error.as_deref(), Some("cancelled"));
    assert_eq!(row.attempts, 1, "execution history remains monotonic");
    assert_eq!(row.max_attempts, 2, "shutdown refunds the retry budget");
    wait_for_some(
        Duration::from_secs(5),
        Duration::from_millis(25),
        "aborted run_until left a live worker lease",
        || async { list_workers(&db.queue).await.iter().all(|worker| worker.id != worker_id).then_some(()) },
    )
    .await;
}

#[sqlx::test(migrations = "./migrations")]
async fn test_burst_mode_caps_and_drains_the_queue(pool: PgPool) {
    let db = TestDb::new(pool.clone()).await;
    let counter = Arc::new(AtomicU32::new(0));
    for _ in 0..10 {
        db.queue.enqueue(counts::job(())).await.unwrap().unwrap();
    }

    // Ten processors race a cap of 2: the budget must hold exactly.
    let capped = test_worker(db.queue.clone())
        .register_job(counts)
        .state(counter.clone())
        .burst(true)
        .dequeue_timeout(Duration::from_millis(100))
        .max_burst_jobs(2)
        .concurrency(10)
        .build()
        .unwrap();
    tokio::time::timeout(Duration::from_secs(15), capped.run_until(CancellationToken::new()))
        .await
        .expect("capped burst worker should exit")
        .unwrap();
    assert_eq!(counter.load(Ordering::SeqCst), 2, "cap must hold exactly");
    assert_eq!(db.queue.counts().await.unwrap().queued, 8, "remaining jobs left untouched");

    // Without a cap or external cancellation, burst mode drains the remaining 8 jobs and exits on its own.
    let draining = test_worker(db.queue.clone())
        .register_job(counts)
        .state(counter.clone())
        .burst(true)
        .dequeue_timeout(Duration::from_millis(100))
        .concurrency(2)
        .build()
        .unwrap();
    tokio::time::timeout(Duration::from_secs(15), draining.run_until(CancellationToken::new()))
        .await
        .expect("burst worker should exit on its own")
        .unwrap();
    assert_eq!(counter.load(Ordering::SeqCst), 10);
    assert_eq!(db.queue.counts().await.unwrap().queued, 0);
}

/// A row lock a burst worker keeps losing the race for is normally another claim in flight, gone again within a round
/// trip, so the fetcher spends `dequeue_timeout` waiting the row out rather than concluding a drain over it.
///
/// That wait shows only once the processor's own idle timeout has run out. A processor leaves when its timeout has
/// passed *and* the fetcher has concluded a drain, and both clocks start when it asks for work, so a lock released
/// inside the timeout hands its row over either way, and a test built on that passed with the wait removed. So the
/// clocks are separated here. The first claim meets the locked row, then closed intake holds the fetcher, which
/// restarts its wait without concluding anything, until the processor's timeout has passed. When intake reopens with
/// the row still locked, only the fetcher's wait keeps the run going. A worker that concluded a drain over the locked
/// row has let its one processor go by then, and the row stays queued.
//noinspection SqlNoDataSourceInspection
#[sqlx::test(migrations = "./migrations")]
async fn test_burst_waits_for_ready_job_when_row_is_locked(pool: PgPool) {
    // Closing intake below has to land inside the fetcher's first wait for the row, or the worker gives the row up
    // before the test has separated anything. The setup takes about 40 ms, but reading the server's statistics twice
    // took over three seconds on a busy machine.
    const DEQUEUE_TIMEOUT: Duration = Duration::from_secs(6);
    let control = TestDb::new(pool_with_max(&pool, 2).await).await.queue;
    let db = TestDb::new(pool_with_max(&pool, 1).await).await;
    let mut stats = Stats::new(&db.database).await;
    let handle = db.queue.enqueue(counts::job(())).await.unwrap().unwrap();
    let lock = hold_row_lock(control.pool(), handle.id()).await;

    let counter = Arc::new(AtomicU32::new(0));
    let worker = test_worker(db.queue.clone())
        .register_job(counts)
        .state(counter.clone())
        // A heartbeat inside the test would move the lease this test closes by hand.
        .timers(WorkerTimers { worker_info: Duration::from_secs(30), ..test_timers() })
        // One processor, so a drain concluded at the first claim covers every processor there is.
        .concurrency(1)
        .burst(true)
        .dequeue_timeout(DEQUEUE_TIMEOUT)
        // Ends the run with its one job instead of idling out another `dequeue_timeout`.
        .max_burst_jobs(1)
        .build()
        .unwrap();
    let worker_id = worker.id();
    let started = tokio::time::Instant::now();
    let run = tokio::spawn(worker.run_until(CancellationToken::new()));

    // Counted from a visible lease, so the claim waited for here met the locked row with intake open.
    wait_for_worker_lease(&control, worker_id).await;
    let claims = stats.since_now(DEQUEUE_CLAIM).await;
    stats.wait_for_calls(&claims, 1, "the worker never tried to claim the locked row").await;
    sqlx::query("UPDATE pgqueue.workers SET accepting = false, expires_at = now() - interval '1 second' WHERE id = $1")
        .bind(worker_id)
        .execute(control.pool())
        .await
        .unwrap();

    tokio::time::sleep_until(started + DEQUEUE_TIMEOUT + Duration::from_millis(300)).await;
    assert!(!run.is_finished(), "a locked ready row must not make a burst worker report a drain");

    control.write_worker_info(worker_id, json!({}), None, Duration::from_secs(30)).await.unwrap();
    let claims = stats.since_now(DEQUEUE_CLAIM).await;
    stats.wait_for_calls(&claims, 1, "the worker never claimed again once intake reopened").await;
    assert_eq!(handle.fetch_job().await.unwrap().status, JobStatus::Queued);

    lock.rollback().await.unwrap();
    tokio::time::timeout(Duration::from_secs(20), run)
        .await
        .expect("worker should process the row after its lock is released")
        .unwrap()
        .unwrap();
    assert_eq!(counter.load(Ordering::SeqCst), 1, "the worker left the locked row behind");
    assert_eq!(handle.fetch_job().await.unwrap().status, JobStatus::Complete);
}

//noinspection SqlNoDataSourceInspection
#[sqlx::test(migrations = "./migrations")]
async fn test_worker_skips_locked_ready_row_and_processes_next(pool: PgPool) {
    let control = TestDb::new(pool_with_max(&pool, 2).await).await.queue;
    let db = TestDb::new(pool_with_max(&pool, 1).await).await;
    let locked = db.queue.enqueue(counts::job(())).await.unwrap().unwrap();
    let next = db.queue.enqueue(counts::job(())).await.unwrap().unwrap();
    let lock = hold_row_lock(control.pool(), locked.id()).await;

    let counter = Arc::new(AtomicU32::new(0));
    let worker = test_worker(db.queue.clone())
        .register_job(counts)
        .state(counter.clone())
        .concurrency(1)
        .burst(true)
        // The timeout has to outlast the wait below: it is the budget the burst
        // spends on the locked row, and this test is about coming back for that
        // row once it is released, not about giving up on it.
        .dequeue_timeout(Duration::from_secs(3))
        .max_burst_jobs(2)
        .build()
        .unwrap();
    let run = tokio::spawn(worker.run_until(CancellationToken::new()));

    wait_for_some(Duration::from_secs(2), Duration::from_millis(10), "worker did not skip the locked row", || {
        let counter = counter.clone();
        let next = next.clone();
        async move {
            (counter.load(Ordering::SeqCst) == 1 && next.fetch_job().await.ok()?.status == JobStatus::Complete)
                .then_some(())
        }
    })
    .await;
    assert_eq!(locked.fetch_job().await.unwrap().status, JobStatus::Queued);
    assert_eq!(next.fetch_job().await.unwrap().status, JobStatus::Complete);

    lock.rollback().await.unwrap();
    tokio::time::timeout(Duration::from_secs(20), run)
        .await
        .expect("worker should process the locked row after release")
        .unwrap()
        .unwrap();
    assert_eq!(counter.load(Ordering::SeqCst), 2);
    assert_eq!(locked.fetch_job().await.unwrap().status, JobStatus::Complete);
}

/// A claim whose acknowledgement was lost leaves its jobs `running` under a worker that never got them, until its
/// recovery gives them back. A burst that found nothing else to do in the meantime reported a drained queue, and the
/// process that ended with it took the recovery along.
#[sqlx::test(migrations = "./migrations")]
async fn test_burst_waits_for_jobs_from_an_unacknowledged_claim(pool: PgPool) {
    let db = TestDb::with(pool.clone(), |builder| builder.sweep_grace(Duration::from_secs(60))).await;
    let counter = Arc::new(AtomicU32::new(0));
    let worker = test_worker(db.queue.clone())
        .register_job(counts)
        .state(counter.clone())
        .burst(true)
        .dequeue_timeout(Duration::from_millis(100))
        .build()
        .unwrap();
    let handle = db.queue.enqueue(counts::job(())).await.unwrap().unwrap();
    let claimed = pgqueue::__test_support::dequeue(&db.queue, 1, worker.id()).await.unwrap().remove(0);
    // Keeps the recovery from returning the job.
    let lock = hold_row_lock(&pool, handle.id()).await;
    pgqueue::__test_support::drop_armed_dequeue_claim_guard(
        &db.queue,
        worker.id(),
        &[(claimed.id, claimed.attempts, claimed.started_at)],
    );

    let run = tokio::spawn(worker.run_until(CancellationToken::new()));
    tokio::time::sleep(Duration::from_secs(1)).await;
    assert!(!run.is_finished(), "the burst reported a drain while its own claim was being recovered");
    lock.rollback().await.unwrap();
    tokio::time::timeout(Duration::from_secs(30), run).await.expect("the burst did not end").unwrap().unwrap();
    assert_eq!(handle.fetch_job().await.unwrap().status, JobStatus::Complete);
    assert_eq!(counter.load(Ordering::SeqCst), 1);
}

/// A claim cut off before its COMMIT keeps its jobs locked until the server ends it. The burst that made it read them
/// as locked by someone else, and after one `dequeue_timeout` reported a drained queue with every job still in it.
#[sqlx::test(migrations = "./migrations")]
async fn test_burst_waits_for_its_own_claim_cut_off_before_the_commit(pool: PgPool) {
    let db = TestDb::new(pool.clone()).await;
    let counter = Arc::new(AtomicU32::new(0));
    let worker = test_worker(db.queue.clone())
        .register_job(counts)
        .state(counter.clone())
        .burst(true)
        .dequeue_timeout(Duration::from_millis(100))
        .build()
        .unwrap();
    db.queue.consumer(worker.id()).heartbeat(json!({}), None, Duration::from_secs(30)).await.unwrap();
    let handle = db.queue.enqueue(counts::job(())).await.unwrap().unwrap();
    let mut claim = pool.begin().await.unwrap();
    assert_eq!(claim_in(&mut claim, &db, worker.id()).await.len(), 1);

    let run = tokio::spawn(worker.run_until(CancellationToken::new()));
    tokio::time::sleep(Duration::from_secs(1)).await;
    assert!(!run.is_finished(), "the burst gave up on a job its own claim holds locked");
    claim.rollback().await.unwrap();
    tokio::time::timeout(Duration::from_secs(30), run).await.expect("the burst did not end").unwrap().unwrap();
    assert_eq!(handle.fetch_job().await.unwrap().status, JobStatus::Complete);
    assert_eq!(counter.load(Ordering::SeqCst), 1);
}

/// Whoever locks a job has a whole `dequeue_timeout` to let go of it from when the burst no longer waits for a claim of
/// its own. The time spent on that used to count too, and the burst then gave the job up at once.
#[sqlx::test(migrations = "./migrations")]
async fn test_burst_gives_others_their_time_after_its_own_claim_ended(pool: PgPool) {
    const DEQUEUE_TIMEOUT: Duration = Duration::from_secs(2);
    let db = TestDb::new(pool.clone()).await;
    let mut stats = Stats::new(&db.database).await;
    let worker = test_worker(db.queue.clone())
        .register_job(counts)
        .state(Arc::new(AtomicU32::new(0)))
        .burst(true)
        .dequeue_timeout(DEQUEUE_TIMEOUT)
        .build()
        .unwrap();
    db.queue.consumer(worker.id()).heartbeat(json!({}), None, Duration::from_secs(30)).await.unwrap();
    db.queue.enqueue(counts::job(())).await.unwrap().unwrap();
    let mut claim = pool.begin().await.unwrap();
    assert_eq!(claim_in(&mut claim, &db, worker.id()).await.len(), 1);
    let locked = db.queue.enqueue(counts::job(())).await.unwrap().unwrap();
    let operator = hold_row_lock(&pool, locked.id()).await;

    let asked = stats.since_now("%FROM pg_locks%").await;
    let run = tokio::spawn(worker.run_until(CancellationToken::new()));
    stats.wait_for_calls(&asked, 2, "the burst did not wait for its own claim").await;
    // Takes its job along, so that only the operator's is left.
    sqlx::query("DELETE FROM pgqueue.jobs WHERE id <> $1").bind(locked.id()).execute(&mut *claim).await.unwrap();
    claim.commit().await.unwrap();
    tokio::time::sleep(DEQUEUE_TIMEOUT / 4).await;
    operator.rollback().await.unwrap();
    tokio::time::timeout(Duration::from_secs(30), run).await.expect("the burst did not end").unwrap().unwrap();
    assert_eq!(locked.fetch_job().await.unwrap().status, JobStatus::Complete);
}

/// A burst that learns nothing of whose claim holds a job, because the question lost its connection, asks again before
/// it gives the job up.
#[sqlx::test(migrations = "./migrations")]
async fn test_burst_keeps_a_locked_job_while_its_question_goes_unanswered(pool: PgPool) {
    const DEQUEUE_TIMEOUT: Duration = Duration::from_secs(4);
    let (relay, queue) = stalled_queue(&pool, |relay| relay.stall_statement("FROM pg_locks")).await;
    let locked = queue.enqueue(counts::job(())).await.unwrap().unwrap();
    let operator = hold_row_lock(&pool, locked.id()).await;
    let worker = test_worker(queue)
        .register_job(counts)
        .state(Arc::new(AtomicU32::new(0)))
        .burst(true)
        .dequeue_timeout(DEQUEUE_TIMEOUT)
        .build()
        .unwrap();
    let run = tokio::spawn(worker.run_until(CancellationToken::new()));
    wait_until(Duration::from_secs(10), Duration::from_millis(5), "the burst did not ask", || async {
        relay.has_stalled_the_statement()
    })
    .await;
    relay.cut_open_connections();
    // Long enough to reconnect and give the job up if it would, while leaving headroom before the renewed budget ends.
    tokio::time::sleep(DEQUEUE_TIMEOUT / 2).await;
    operator.rollback().await.unwrap();
    tokio::time::timeout(Duration::from_secs(30), run).await.expect("the burst did not end").unwrap().unwrap();
    let status = sqlx::query_scalar::<_, String>("SELECT status FROM pgqueue.jobs").fetch_one(&pool).await.unwrap();
    assert_eq!(status, "complete");
}

/// The same when the `dequeue_timeout` runs out in the middle of a fetch, which set out before there was a reason to
/// ask whose claim holds the jobs.
#[sqlx::test(migrations = "./migrations")]
async fn test_burst_waits_for_its_own_claim_when_its_budget_ends_during_a_fetch(pool: PgPool) {
    const DEQUEUE_TIMEOUT: Duration = Duration::from_secs(1);
    let db = TestDb::new(pool_with_max(&pool, 2).await).await;
    let worker = test_worker(db.queue.clone())
        .register_job(counts)
        .state(Arc::new(AtomicU32::new(0)))
        .burst(true)
        .dequeue_timeout(DEQUEUE_TIMEOUT)
        .build()
        .unwrap();
    db.queue.consumer(worker.id()).heartbeat(json!({}), None, Duration::from_secs(30)).await.unwrap();
    let handle = db.queue.enqueue(counts::job(())).await.unwrap().unwrap();
    let mut claim = pool.begin().await.unwrap();
    assert_eq!(claim_in(&mut claim, &db, worker.id()).await.len(), 1);

    let run = tokio::spawn(worker.run_until(CancellationToken::new()));
    tokio::time::sleep(DEQUEUE_TIMEOUT / 2).await;
    // Without a connection, the fetch under way lasts until these are returned.
    let connections = [
        db.pool.acquire().await.unwrap(),
        db.pool.acquire().await.unwrap(),
    ];
    tokio::time::sleep(DEQUEUE_TIMEOUT).await;
    drop(connections);
    tokio::time::sleep(DEQUEUE_TIMEOUT / 2).await;
    assert!(!run.is_finished(), "the burst gave up on a job its own claim holds locked");
    claim.rollback().await.unwrap();
    tokio::time::timeout(Duration::from_secs(30), run).await.expect("the burst did not end").unwrap().unwrap();
    assert_eq!(handle.fetch_job().await.unwrap().status, JobStatus::Complete);
}

/// A `dequeue_timeout` that runs out in the middle of a fetch leaves it to the next fetch to give the locked job up.
/// That one follows at once, and not at the next poll.
#[sqlx::test(migrations = "./migrations")]
async fn test_burst_gives_up_a_locked_job_at_once_when_its_budget_ends_during_a_fetch(pool: PgPool) {
    const DEQUEUE_TIMEOUT: Duration = Duration::from_secs(5);
    let db = TestDb::new(pool.clone()).await;
    pgqueue::__test_support::set_lock_timeouts(&db.queue, Duration::from_secs(60), Duration::from_secs(60));
    let mut stats = Stats::new(&db.database).await;
    let probes = stats.since_now(DEQUEUE_PROBE).await;
    let asked = stats.since_now("%FROM pg_locks%").await;
    let worker = test_worker(db.queue.clone())
        .register_job(counts)
        .state(Arc::new(AtomicU32::new(0)))
        .poll_interval(Duration::from_secs(60))
        .burst(true)
        .dequeue_timeout(DEQUEUE_TIMEOUT)
        .build()
        .unwrap();
    let handle = db.queue.enqueue(counts::job(())).await.unwrap().unwrap();
    let mut lock = hold_row_lock(&pool, handle.id()).await;
    let run = tokio::spawn(worker.run_until(CancellationToken::new()));
    // After so many fetches, the next one waits for a notification or the end of the budget.
    stats.wait_for_calls(&probes, 7, "the burst did not look for the locked job again").await;
    crate::wait_for_done_listener(&db).await;
    let mut table = sqlx::Acquire::begin(&mut *lock).await.unwrap();
    sqlx::query("LOCK TABLE pgqueue.jobs IN ACCESS EXCLUSIVE MODE").execute(&mut *table).await.unwrap();
    sqlx::query("SELECT pg_notify($1, 'enqueue')")
        .bind(pgqueue::__test_support::notify_channel(db.queue.name()))
        .execute(&pool)
        .await
        .unwrap();
    wait_for_lock_waiter(&db, DEQUEUE_STATEMENT, "no fetch began").await;
    assert_eq!(stats.delta(&asked).await, 0, "the blocked fetch started after the budget had already expired");
    tokio::time::sleep(DEQUEUE_TIMEOUT).await;
    table.rollback().await.unwrap();
    let run = tokio::time::timeout(Duration::from_secs(30), run).await.expect("the burst waited for its next poll");
    run.unwrap().unwrap();
    assert_eq!(handle.fetch_job().await.unwrap().status, JobStatus::Queued);
    lock.rollback().await.unwrap();
}

/// Asking whose claim holds a job is for a fetch about to give that job up. A burst that has given one up, with its
/// other processor still busy, wants no job and asks the database nothing, however often it wakes.
#[sqlx::test(migrations = "./migrations")]
async fn test_burst_without_demand_does_not_ask_who_holds_a_locked_job(pool: PgPool) {
    let db = TestDb::with(pool.clone(), |builder| builder.sweep_grace(Duration::from_secs(60))).await;
    let mut stats = Stats::new(&db.database).await;
    let hold = HandlerGate::default();
    let worker = test_worker(db.queue.clone())
        .register_job(holds_a_burst_slot)
        .state(hold.clone())
        .concurrency(2)
        .burst(true)
        .dequeue_timeout(Duration::from_millis(100))
        .build()
        .unwrap();
    let locked = db.queue.enqueue(holds_a_burst_slot::job(())).await.unwrap().unwrap();
    let lock = hold_row_lock(&pool, locked.id()).await;
    db.queue.enqueue(holds_a_burst_slot::job(())).await.unwrap().unwrap();
    let asked = stats.since_now("%FROM pg_locks%").await;
    let run = tokio::spawn(worker.run_until(CancellationToken::new()));
    hold.started().await;
    stats.wait_for_calls(&asked, 1, "the burst gave up the locked job without asking whose it is").await;
    loop {
        let claims = stats.since_now(DEQUEUE_CLAIM).await;
        tokio::time::sleep(Duration::from_millis(300)).await;
        if stats.delta(&claims).await == 0 {
            break;
        }
    }

    let asked = stats.since_now("%FROM pg_locks%").await;
    // Ten times the poll interval.
    tokio::time::sleep(Duration::from_millis(500)).await;
    assert_eq!(stats.delta(&asked).await, 0);
    lock.rollback().await.unwrap();
    hold.release();
    hold.release();
    tokio::time::timeout(Duration::from_secs(30), run).await.expect("the burst did not end").unwrap().unwrap();
}

/// A burst that spent its `max_burst_jobs` leaves the other jobs queued. One of its own claims still being recovered is
/// `running` instead, and the process that ends with the burst would cost it an attempt that never ran.
#[sqlx::test(migrations = "./migrations")]
async fn test_a_capped_burst_waits_for_its_claims_to_return_to_the_queue(pool: PgPool) {
    let db = TestDb::with(pool.clone(), |builder| builder.sweep_grace(Duration::from_secs(60))).await;
    let worker = test_worker(db.queue.clone())
        .register_job(counts)
        .state(Arc::new(AtomicU32::new(0)))
        .burst(true)
        .dequeue_timeout(Duration::from_millis(100))
        .max_burst_jobs(1);
    // Any worker that stops waits for its claims, but this one only for a second.
    let timeouts =
        WorkerShutdownTimeouts { hard_shutdown: Duration::from_secs(1), ..WorkerShutdownTimeouts::default() };
    let worker = pgqueue::__test_support::worker_shutdown_timeouts(worker, timeouts).build().unwrap();
    let lost = db.queue.enqueue(counts::job(())).await.unwrap().unwrap();
    let claimed = pgqueue::__test_support::dequeue(&db.queue, 1, worker.id()).await.unwrap().remove(0);
    let lock = hold_row_lock(&pool, lost.id()).await;
    pgqueue::__test_support::drop_armed_dequeue_claim_guard(
        &db.queue,
        worker.id(),
        &[(claimed.id, claimed.attempts, claimed.started_at)],
    );
    let other = db.queue.enqueue(counts::job(())).await.unwrap().unwrap();

    let run = tokio::spawn(worker.run_until(CancellationToken::new()));
    wait_status(&db.queue, other.id(), JobStatus::Complete, 30).await;
    tokio::time::sleep(Duration::from_secs(2)).await;
    assert!(!run.is_finished(), "the burst ended while its own claim was being recovered");
    lock.rollback().await.unwrap();
    tokio::time::timeout(Duration::from_secs(30), run).await.expect("the burst did not end").unwrap().unwrap();
    assert_eq!(lost.fetch_job().await.unwrap().status, JobStatus::Queued);
}

/// The process often ends with a worker that is stopped, and then so did the recovery of a claim that had lost its
/// connection. The jobs were left `running` without ever having started, and the sweeper aborted them.
#[sqlx::test(migrations = "./migrations")]
async fn test_a_stopping_worker_waits_for_its_claims_to_return_to_the_queue(pool: PgPool) {
    let db = TestDb::new(pool.clone()).await;
    let build = |queue: Queue, hard_shutdown: Duration| {
        let worker =
            test_worker(queue).register_job(counts).state(Arc::new(AtomicU32::new(0))).shutdown_grace(Duration::ZERO);
        let timeouts = WorkerShutdownTimeouts { hard_shutdown, ..WorkerShutdownTimeouts::default() };
        pgqueue::__test_support::worker_shutdown_timeouts(worker, timeouts).build().unwrap()
    };
    // Whether the recovery, held up by a lock on the job's row, gets through before the worker gives up on it.
    for recovers in [true, false] {
        let worker = build(db.queue.clone(), Duration::from_secs(if recovers { 10 } else { 1 }));
        let lost = db.queue.enqueue(counts::job(())).await.unwrap().unwrap();
        let claimed = pgqueue::__test_support::dequeue(&db.queue, 1, worker.id()).await.unwrap().remove(0);
        let lock = hold_row_lock(&pool, lost.id()).await;
        pgqueue::__test_support::drop_armed_dequeue_claim_guard(
            &db.queue,
            worker.id(),
            &[(claimed.id, claimed.attempts, claimed.started_at)],
        );
        let health = worker.health();
        let token = CancellationToken::new();
        let run = tokio::spawn(worker.run_until(token.clone()));
        wait_until(Duration::from_secs(10), Duration::from_millis(10), "the worker did not start", || async {
            health.snapshot().status == WorkerHealthStatus::Ready
        })
        .await;
        token.cancel();
        tokio::time::sleep(Duration::from_millis(500)).await;
        assert!(!run.is_finished(), "the worker stopped while its own claim was being recovered");
        if recovers {
            lock.rollback().await.unwrap();
            tokio::time::timeout(Duration::from_secs(30), run).await.expect("no end").unwrap().unwrap();
            let job = lost.fetch_job().await.unwrap();
            assert_eq!((job.status, job.refunds), (JobStatus::Queued, 1));
            assert!(lost.abort("done with it").await.unwrap());
        } else {
            let ended = tokio::time::timeout(Duration::from_secs(30), run).await.expect("no end").unwrap();
            let error = ended.expect_err("its claim is still not back in the queue");
            assert!(error.to_string().contains("lost connection"), "{error}");
            lock.rollback().await.unwrap();
            wait_status(&db.queue, lost.id(), JobStatus::Queued, 30).await;
            assert!(lost.abort("done with it").await.unwrap());
        }
    }
}

/// A claim that is still waiting for its reply when a worker is stopped is given up on, by the fetcher or by the
/// shutdown, and its job goes back to the queue too. Where several threads run the worker, it could look for lost
/// claims before its fetcher was gone, and find none.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_a_claim_cut_off_by_a_shutdown_returns_to_the_queue() {
    const GATE: i32 = 929;
    const WORKERS: usize = 8;
    let url = crate::fresh_database("cut_off_claims").await;
    let (_, database) = url.rsplit_once('/').unwrap();
    let pool = PgPool::connect(&url).await.unwrap();
    Queue::builder("postgres://unused").pool(pool.clone()).connect().await.unwrap();
    // Every claim waits at the gate to commit.
    sqlx::raw_sql(sqlx::AssertSqlSafe(format!(
        "CREATE FUNCTION wait_to_commit() RETURNS trigger LANGUAGE plpgsql AS $$
         BEGIN PERFORM pg_advisory_xact_lock({GATE}, hashtext(current_database())); RETURN NULL; END $$;
         CREATE CONSTRAINT TRIGGER wait_to_commit AFTER UPDATE ON pgqueue.jobs DEFERRABLE INITIALLY DEFERRED
         FOR EACH ROW WHEN (NEW.status = 'running') EXECUTE FUNCTION wait_to_commit()"
    )))
    .execute(&pool)
    .await
    .unwrap();
    let gate = hold_gate(&pool, GATE, database).await;

    let mut relays = Vec::new();
    let mut runs = tokio::task::JoinSet::new();
    let token = CancellationToken::new();
    for index in 0..WORKERS {
        let (relay, queue) = relayed_queue_named(&pool, 2, &format!("cut-off-{index}")).await;
        // Or the first claims give up on the gate before a busy machine has the last one there.
        pgqueue::__test_support::set_lock_timeouts(&queue, Duration::from_secs(60), Duration::from_secs(60));
        queue.enqueue(counts::job(())).await.unwrap().unwrap();
        let worker =
            test_worker(queue).register_job(counts).state(Arc::new(AtomicU32::new(0))).shutdown_grace(Duration::ZERO);
        let timeouts = WorkerShutdownTimeouts {
            hard_shutdown: Duration::from_secs(4),
            // Every other fetcher gives up first.
            shutdown_write: Duration::from_secs(if index % 2 == 0 { 1 } else { 10 }),
            ..WorkerShutdownTimeouts::default()
        };
        let worker = pgqueue::__test_support::worker_shutdown_timeouts(worker, timeouts).build().unwrap();
        runs.spawn(worker.run_until(token.clone()));
        relays.push(relay);
    }
    wait_until(Duration::from_secs(10), Duration::from_millis(10), "not every worker claimed its job", || async {
        lock_waiters(&pool, None).await == WORKERS as i64
    })
    .await;
    for relay in &relays {
        relay.silence_open_connections();
    }
    token.cancel();
    gate.rollback().await.unwrap();
    let mut cut_off = 0;
    while let Some(ended) = tokio::time::timeout(Duration::from_secs(30), runs.join_next()).await.expect("no end") {
        if let Err(error) = ended.unwrap() {
            assert!(error.to_string().contains("fetcher shutdown timed out"), "{error}");
            cut_off += 1;
        }
    }
    assert_eq!(cut_off, WORKERS / 2, "fetchers that were still waiting for a reply");
    let returned =
        sqlx::query_scalar::<_, i64>("SELECT count(*) FROM pgqueue.jobs WHERE status = 'queued' AND refunds = 1");
    assert_eq!(returned.fetch_one(&pool).await.unwrap(), WORKERS as i64);
}

/// A burst gives up on its lost claims only once it has nothing else to do: ended while a job still runs, it would have
/// cut that job short for the sake of another. And the claims of other workers on the same [`Queue`] are not its own.
#[sqlx::test(migrations = "./migrations")]
async fn test_burst_gives_up_on_its_lost_claims_only_when_idle(pool: PgPool) {
    const TIMEOUT: Duration = Duration::from_millis(300);
    let db = TestDb::with(pool.clone(), |builder| builder.sweep_grace(Duration::from_secs(60))).await;
    let hold = HandlerGate::default();
    let [owner, bystander] = [(); 2].map(|()| {
        let worker = test_worker(db.queue.clone())
            .register_job(holds_a_burst_slot)
            .state(hold.clone())
            .concurrency(2)
            // It looks for its lost claims far more often than that.
            .poll_interval(Duration::from_secs(60))
            .burst(true)
            .dequeue_timeout(Duration::from_millis(100));
        pgqueue::__test_support::worker_lost_claims_timeout(worker, TIMEOUT).build().unwrap()
    });
    let lost = db.queue.enqueue(holds_a_burst_slot::job(())).await.unwrap().unwrap();
    let claimed = pgqueue::__test_support::dequeue(&db.queue, 1, owner.id()).await.unwrap().remove(0);
    let lock = hold_row_lock(&pool, lost.id()).await;
    pgqueue::__test_support::drop_armed_dequeue_claim_guard(
        &db.queue,
        owner.id(),
        &[(claimed.id, claimed.attempts, claimed.started_at)],
    );

    let run = tokio::time::timeout(Duration::from_secs(30), bystander.run_until(CancellationToken::new())).await;
    run.expect("the other worker's burst did not end").expect("a burst must not wait for another worker's claims");

    let held = db.queue.enqueue(holds_a_burst_slot::job(())).await.unwrap().unwrap();
    let run = tokio::spawn(owner.run_until(CancellationToken::new()));
    hold.started().await;
    tokio::time::sleep(TIMEOUT * 4).await;
    // A burst that gave up would wait for the held job too, but start no other.
    let next = db.queue.enqueue(holds_a_burst_slot::job(())).await.unwrap().unwrap();
    hold.started().await;
    hold.release();
    hold.release();
    let run = tokio::time::timeout(Duration::from_secs(30), run).await.expect("the burst did not give up").unwrap();
    let error = run.expect_err("its claim is still not back in the queue");
    assert!(error.to_string().contains("lost connection"), "{error}");
    for job in [held, next] {
        assert_eq!(job.fetch_job().await.unwrap().status, JobStatus::Complete);
    }
    lock.rollback().await.unwrap();
}

/// Every job a burst claims while it waits for its lost claims is something else to do, and starts the wait over.
#[sqlx::test(migrations = "./migrations")]
async fn test_burst_waits_on_for_its_lost_claims_while_other_jobs_keep_coming(pool: PgPool) {
    const TIMEOUT: Duration = Duration::from_secs(3);
    let db = TestDb::with(pool.clone(), |builder| builder.sweep_grace(Duration::from_secs(60))).await;
    let worker = test_worker(db.queue.clone())
        .register_job(counts)
        .state(Arc::new(AtomicU32::new(0)))
        .concurrency(1)
        .burst(true)
        .dequeue_timeout(Duration::from_millis(100));
    let worker = pgqueue::__test_support::worker_lost_claims_timeout(worker, TIMEOUT).build().unwrap();
    let lost = db.queue.enqueue(counts::job(())).await.unwrap().unwrap();
    let claimed = pgqueue::__test_support::dequeue(&db.queue, 1, worker.id()).await.unwrap().remove(0);
    let lock = hold_row_lock(&pool, lost.id()).await;
    pgqueue::__test_support::drop_armed_dequeue_claim_guard(
        &db.queue,
        worker.id(),
        &[(claimed.id, claimed.attempts, claimed.started_at)],
    );
    let run = tokio::spawn(worker.run_until(CancellationToken::new()));
    // Twice as long as an idle burst waits. With its one slot busy the worker does not fetch, so no fetch finds one of
    // these jobs still running.
    for _ in 0..12 {
        db.queue.enqueue(counts::job(())).await.unwrap();
        tokio::time::sleep(TIMEOUT / 6).await;
    }
    lock.rollback().await.unwrap();
    // The recovery's next try can be five seconds away by now.
    wait_until(Duration::from_secs(30), TIMEOUT / 6, "the lost claim was never recovered", || async {
        if lost.fetch_job().await.unwrap().status != JobStatus::Running {
            return true;
        }
        db.queue.enqueue(counts::job(())).await.unwrap();
        false
    })
    .await;
    // One that gave up waits for its claims too before it ends, and then says so.
    tokio::time::timeout(Duration::from_secs(30), run).await.expect("the burst did not end").unwrap().unwrap();
    assert_eq!(lost.fetch_job().await.unwrap().status, JobStatus::Complete);
}

//noinspection SqlNoDataSourceInspection
#[sqlx::test(migrations = "./migrations")]
async fn test_burst_does_not_drain_when_worker_intake_is_closed(pool: PgPool) {
    const DEQUEUE_TIMEOUT: Duration = Duration::from_secs(1);
    let control = TestDb::new(pool_with_max(&pool, 2).await).await.queue;
    let db = TestDb::new(pool_with_max(&pool, 1).await).await;
    let handle = db.queue.enqueue(counts::job(())).await.unwrap().unwrap();
    // Holding the only ready row keeps the worker's first fetch empty until the test has closed its intake lease.
    let lock = hold_row_lock(control.pool(), handle.id()).await;
    let counter = Arc::new(AtomicU32::new(0));
    let worker = test_worker(db.queue.clone())
        .register_job(counts)
        .state(counter.clone())
        .timers(WorkerTimers { worker_info: Duration::from_secs(10), ..test_timers() })
        .burst(true)
        .dequeue_timeout(DEQUEUE_TIMEOUT)
        // Ends the run with its one job instead of idling out another `dequeue_timeout`.
        .max_burst_jobs(1)
        .build()
        .unwrap();
    let worker_id = worker.id();
    let started = tokio::time::Instant::now();
    let run = tokio::spawn(worker.run_until(CancellationToken::new()));

    wait_for_worker_lease(&control, worker_id).await;
    // Keep the closed lease live: an expired one can be deleted by the startup
    // sweep, after which a heartbeat creates an accepting replacement.
    sqlx::query(
        "UPDATE pgqueue.workers
         SET accepting = false, expires_at = clock_timestamp() + interval '30 seconds'
         WHERE id = $1",
    )
    .bind(worker_id)
    .execute(control.pool())
    .await
    .unwrap();
    lock.rollback().await.unwrap();

    tokio::time::sleep_until(started + DEQUEUE_TIMEOUT + Duration::from_millis(300)).await;
    assert!(!run.is_finished(), "an intake-gated empty result must not satisfy burst drain");
    assert_eq!(handle.fetch_job().await.unwrap().status, JobStatus::Queued);

    control.write_worker_info(worker_id, json!({}), None, Duration::from_secs(30)).await.unwrap();
    tokio::time::timeout(Duration::from_secs(10), run)
        .await
        .expect("worker should continue after its intake lease is restored")
        .unwrap()
        .unwrap();
    assert_eq!(counter.load(Ordering::SeqCst), 1);
    assert_eq!(handle.fetch_job().await.unwrap().status, JobStatus::Complete);
}

/// Statement-level, so it fires even though the claim's `UPDATE` matches no row: a dequeue that never reaches an
/// answer, exactly as one against a database that has gone away does not.
async fn fail_every_dequeue(queue: &Queue) {
    sqlx::raw_sql(
        "CREATE FUNCTION pgqueue.repro_fail_dequeue() RETURNS trigger
         LANGUAGE plpgsql AS $$ BEGIN RAISE EXCEPTION 'dequeue is unavailable'; END $$;
         CREATE TRIGGER repro_fail_dequeue
         BEFORE UPDATE ON pgqueue.jobs
         FOR EACH STATEMENT EXECUTE FUNCTION pgqueue.repro_fail_dequeue();",
    )
    .execute(queue.pool())
    .await
    .unwrap();
}

/// The claim that fails, or finds the lease closed, may have spent the only notification its jobs will ever send. The
/// fetch loop then went back to waiting for the next one, so an idle worker left due jobs alone for a whole
/// `poll_interval` after the database or its lease had recovered.
#[sqlx::test(migrations = "./migrations")]
async fn test_idle_worker_recovers_from_a_missed_claim_without_waiting_out_its_poll_interval(pool: PgPool) {
    let db = TestDb::new(pool.clone()).await;
    let mut stats = Stats::new(&db.database).await;
    let nap = HandlerGate::default();
    let counter = Arc::new(AtomicU32::new(0));
    let worker = test_worker(db.queue.clone())
        .register_job(quick_nap)
        .register_job(counts)
        .state(nap.clone())
        .state(counter.clone())
        .concurrency(1)
        .poll_interval(Duration::from_secs(600))
        .build()
        .unwrap();
    let worker_id = worker.id();
    let health = worker.health();
    let token = CancellationToken::new();
    let run = tokio::spawn(worker.run_until(token.clone()));

    // Listening and idle past the post-job fetch, so the jobs below are announced to an idle worker.
    let first = db.queue.enqueue(quick_nap::job(())).await.unwrap().unwrap();
    nap.started().await;
    let probes = stats.since_now(DEQUEUE_PROBE).await;
    nap.release();
    wait_terminal(&db.queue, first.id(), 10).await;
    stats.wait_for_calls(&probes, 1, "the post-job idle probe never ran").await;

    fail_every_dequeue(&db.queue).await;
    let after_failure = db.queue.enqueue(counts::job(())).await.unwrap().unwrap();
    wait_until(Duration::from_secs(5), Duration::from_millis(5), "the claim never failed", || async {
        health.snapshot().failures.iter().any(|failure| failure.component == WorkerComponent::Dequeue)
    })
    .await;
    let probes = stats.since_now(DEQUEUE_PROBE).await;
    sqlx::raw_sql("DROP TRIGGER repro_fail_dequeue ON pgqueue.jobs").execute(&pool).await.unwrap();
    wait_terminal(&db.queue, after_failure.id(), 10).await;
    stats.wait_for_calls(&probes, 1, "the post-recovery idle probe never ran").await;

    let set_accepting = async |accepting: bool| {
        sqlx::query("UPDATE pgqueue.workers SET accepting = $2 WHERE id = $1")
            .bind(worker_id)
            .bind(accepting)
            .execute(&pool)
            .await
            .unwrap();
    };
    set_accepting(false).await;
    let claims = stats.since_now(DEQUEUE_CLAIM).await;
    let after_close = db.queue.enqueue(counts::job(())).await.unwrap().unwrap();
    // Wait for the notification to be spent on a claim the closed lease refuses.
    stats.wait_for_calls(&claims, 1, "the closed-lease claim never ran").await;
    assert_eq!(after_close.fetch_job().await.unwrap().status, JobStatus::Queued);
    set_accepting(true).await;
    wait_terminal(&db.queue, after_close.id(), 10).await;

    assert_eq!(counter.load(Ordering::SeqCst), 2);
    stop_run(&token, run).await;
}

/// A burst's budgets are checked after a dequeue, and between dequeues the fetch loop waits out its `poll_interval`.
/// With an interval longer than the budget, a burst whose dequeues kept failing returned a whole interval late — about
/// 30s here — so the wait is cut short where a running budget expires. So is the second's pause after each failure: a
/// budget that ran out inside it was otherwise past by the time the wait was capped, and waited the interval anyway.
#[sqlx::test(migrations = "./migrations")]
async fn test_burst_fails_on_its_dequeue_timeout_whatever_its_poll_interval(pool: PgPool) {
    let db = TestDb::new(pool_with_max(&pool, 4).await).await;
    fail_every_dequeue(&db.queue).await;

    // Inside the pause after a failure, and past it, run concurrently against the same failing trigger.
    let check = |budget: Duration| {
        let queue = db.queue.clone();
        async move {
            let started = std::time::Instant::now();
            let error = tokio::time::timeout(
                Duration::from_secs(15),
                test_worker(queue)
                    .register_job(counts)
                    .state(Arc::new(AtomicU32::new(0)))
                    .poll_interval(Duration::from_secs(30))
                    .concurrency(1)
                    .burst(true)
                    .dequeue_timeout(budget)
                    .max_burst_jobs(1)
                    .build()
                    .unwrap()
                    .run_until(CancellationToken::new()),
            )
            .await
            .unwrap_or_else(|_| {
                panic!("{budget:?}: a burst must fail on its dequeue timeout, not a poll interval later")
            })
            .expect_err("a burst that never reached the database must not report a drain");
            assert!(error.to_string().contains("dequeue is unavailable"), "{budget:?}: {error}");
            assert!(
                started.elapsed() >= budget,
                "{budget:?}: the burst failed before its budget: {:?}",
                started.elapsed()
            );
        }
    };
    tokio::join!(check(Duration::from_millis(300)), check(Duration::from_millis(1200)));
}

/// The unclaimable half: a due row held under a lock is given up once the budget runs out, not a poll interval later.
/// The claim skips locked rows while the availability probe beside it does not, so one row under a lock held by an
/// unrelated open transaction, such as a session left idle in one, reports work that no claim can take. The burst never
/// drained and `run_until` hung for as long as the lock was held; `max_burst_jobs`, spent only by a job that runs, did
/// not bound it.
//noinspection SqlNoDataSourceInspection
#[sqlx::test(migrations = "./migrations")]
async fn test_burst_gives_up_a_locked_row_on_its_dequeue_timeout_whatever_its_poll_interval(pool: PgPool) {
    let control = TestDb::new(pool_with_max(&pool, 2).await).await.queue;
    let db = TestDb::new(pool_with_max(&pool, 1).await).await;
    let handle = db.queue.enqueue(counts::job(())).await.unwrap().unwrap();
    let lock = hold_row_lock(control.pool(), handle.id()).await;

    let counter = Arc::new(AtomicU32::new(0));
    let worker = test_worker(db.queue.clone())
        .register_job(counts)
        .state(counter.clone())
        .poll_interval(Duration::from_secs(30))
        .burst(true)
        .dequeue_timeout(Duration::from_millis(500))
        .build()
        .unwrap();
    tokio::time::timeout(Duration::from_secs(15), worker.run_until(CancellationToken::new()))
        .await
        .expect("a burst must give up a locked row on its dequeue timeout, not a poll interval later")
        .unwrap();
    // Untouched and still due, so the next run, burst or not, has it.
    assert_eq!(counter.load(Ordering::SeqCst), 0);
    let row = handle.fetch_job().await.unwrap();
    assert_eq!((row.status, row.attempts), (JobStatus::Queued, 0));
    lock.rollback().await.unwrap();
}

/// Burst mode must fail within `dequeue_timeout` (never hang or falsely report a drain) when finalization, cron
/// reconciliation, or worker lease writes keep failing.
//noinspection SqlNoDataSourceInspection
#[sqlx::test(migrations = "./migrations")]
async fn test_burst_fails_when_finalization_cron_or_lease_writes_fail(pool: PgPool) {
    let db = TestDb::new(pool_with_max(&pool, 4).await).await;

    // 1. Persistent finalization failure ends the burst on its `dequeue_timeout`, not a retry interval later.
    let handle = db.queue.enqueue(repro_noop::job(())).await.unwrap().unwrap();
    fail_every_finalization(&db.queue).await;
    let worker = pgqueue::__test_support::worker_shutdown_timeouts(
        test_worker(db.queue.clone())
            .register_job(repro_noop)
            .concurrency(1)
            .burst(true)
            .dequeue_timeout(Duration::from_millis(150))
            .shutdown_grace(Duration::from_millis(200)),
        WorkerShutdownTimeouts {
            shutdown_write: Duration::from_millis(150),
            force_finalize: Duration::from_millis(300),
            hard_shutdown: Duration::from_millis(600),
            shutdown_step: Duration::from_millis(200),
            // Far above the time bound below, which verifies that a burst caps it.
            retry_interval: Duration::from_secs(30),
        },
    )
    .build()
    .unwrap();
    let mut health = worker.health();
    let run = tokio::spawn(worker.run_until(CancellationToken::new()));
    let first_failure = tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let snapshot = health.changed().await;
            if !snapshot.failures.is_empty() || snapshot.status == WorkerHealthStatus::Stopped {
                return std::time::Instant::now();
            }
        }
    })
    .await
    .expect("finalization never reported its persistent failure");
    let error = tokio::time::timeout(Duration::from_secs(30), run)
        .await
        .expect("a burst whose finalizations all fail must still return")
        .unwrap()
        .expect_err("a burst that could not record its outcomes must not report a drain");
    assert!(
        error.to_string().contains("injected persistent finalization failure"),
        "the burst must report the failure that ended it: {error}"
    );
    assert!(
        first_failure.elapsed() < Duration::from_secs(15),
        "burst finalization retry pause overshot dequeue_timeout by a full retry interval: {:?}",
        first_failure.elapsed()
    );
    assert_eq!(handle.fetch_job().await.unwrap().status, JobStatus::Running);
    sqlx::raw_sql("DROP TRIGGER repro_always_fail_finalization ON pgqueue.jobs")
        .execute(db.queue.pool())
        .await
        .unwrap();

    // 2. Persistent cron schedule failure fails the burst instead of reporting a drain.
    sqlx::raw_sql(
        "CREATE FUNCTION pgqueue.repro_fail_cron_schedules() RETURNS trigger
         LANGUAGE plpgsql AS $$ BEGIN RAISE EXCEPTION 'cron schedules are unavailable'; END $$;
         CREATE TRIGGER repro_fail_cron_schedules
         BEFORE INSERT OR UPDATE ON pgqueue.cron_schedules
         FOR EACH STATEMENT EXECUTE FUNCTION pgqueue.repro_fail_cron_schedules();",
    )
    .execute(db.queue.pool())
    .await
    .unwrap();
    let error = tokio::time::timeout(
        Duration::from_secs(20),
        test_worker(db.queue.clone())
            .register_job(counts)
            .state(Arc::new(AtomicU32::new(0)))
            .schedule_cron("* * * * *", counts::job(()))
            .burst(true)
            .dequeue_timeout(Duration::from_millis(150))
            .build()
            .unwrap()
            .run_until(CancellationToken::new()),
    )
    .await
    .expect("a burst whose cron scheduling keeps failing must still return")
    .expect_err("a burst that could not settle its crons must not report a drain");
    assert!(matches!(error, Error::WorkerTask(_)), "{error}");
    sqlx::raw_sql("DROP TRIGGER repro_fail_cron_schedules ON pgqueue.cron_schedules")
        .execute(db.queue.pool())
        .await
        .unwrap();

    // 3. Persistent worker lease write failure fails the burst instead of hanging or reporting a drain.
    sqlx::raw_sql(
        "CREATE FUNCTION pgqueue.repro_fail_workers() RETURNS trigger
         LANGUAGE plpgsql AS $$ BEGIN RAISE EXCEPTION 'worker leases are unavailable'; END $$;
         CREATE TRIGGER repro_fail_workers
         BEFORE INSERT OR UPDATE ON pgqueue.workers
         FOR EACH STATEMENT EXECUTE FUNCTION pgqueue.repro_fail_workers();",
    )
    .execute(db.queue.pool())
    .await
    .unwrap();
    let error = tokio::time::timeout(
        Duration::from_secs(20),
        test_worker(db.queue.clone())
            .register_job(counts)
            .state(Arc::new(AtomicU32::new(0)))
            .burst(true)
            .dequeue_timeout(Duration::from_millis(150))
            .build()
            .unwrap()
            .run_until(CancellationToken::new()),
    )
    .await
    .expect("a burst whose lease cannot be written must still return")
    .expect_err("a leaseless burst must not report a drain");
    assert!(matches!(&error, Error::WorkerTask(message) if message.contains("lease")), "{error}");
}

/// The claim uses `FOR UPDATE SKIP LOCKED` and the availability probe does not,
/// so a `queued`, due, name-matching row held under a row lock by an unrelated
/// open transaction reports work that no claim can ever take. The fill loop's
/// "empty batch but work is available" arm only backed off, capped at
/// `DEQUEUE_RETRY_MAX_MS` (100 ms), and never broke out — so every idle worker in
/// the fleet was pinned there issuing a claim *and* a probe roughly every 50 ms,
/// ignoring `poll_interval` entirely, for as long as the lock was held.
//noinspection SqlNoDataSourceInspection
#[sqlx::test(migrations = "./migrations")]
async fn test_idle_worker_polls_at_its_poll_interval_while_a_ready_row_is_locked(pool: PgPool) {
    const POLL_INTERVAL: Duration = Duration::from_millis(400);
    let control = TestDb::new(pool_with_max(&pool, 2).await).await.queue;
    let db = TestDb::new(pool_with_max(&pool, 2).await).await;
    let mut stats = Stats::new(&db.database).await;
    let handle = db.queue.enqueue(counts::job(())).await.unwrap().unwrap();
    let lock = hold_row_lock(control.pool(), handle.id()).await;

    let counter = Arc::new(AtomicU32::new(0));
    let worker = test_worker(db.queue.clone())
        .register_job(counts)
        .state(counter.clone())
        .timers(WorkerTimers {
            worker_info: Duration::from_secs(10),
            schedule: Duration::from_secs(10),
            ..test_timers()
        })
        .poll_interval(POLL_INTERVAL)
        .build()
        .unwrap();
    let ramp = stats.since_now(DEQUEUE_CLAIM).await;
    let shutdown = CancellationToken::new();
    let run = tokio::spawn(worker.run_until(shutdown.clone()));

    // The worker claims seven times in quick succession, twice as far apart each time, before it settles down. A slot
    // that goes idle and the listener's subscription can each have it claim once more right after that.
    stats.wait_for_calls(&ramp, 9, "the worker never tried for the locked row").await;
    // On a busy machine, the worker goes on for seconds while a count is taken. So the time runs from before the first
    // count until after the last, and the claims are counted around the probes.
    let opened = tokio::time::Instant::now();
    let claims = stats.since_now(DEQUEUE_CLAIM).await;
    let probes = stats.since_now(DEQUEUE_PROBE).await;
    stats.wait_for_calls(&claims, 4, "an idle worker stopped claiming altogether").await;
    let probes = stats.delta(&probes).await;
    let claims = stats.delta(&claims).await;
    let window = opened.elapsed();

    // There is one interval fewer than claims, and the subscription may only come now.
    assert!(
        window >= POLL_INTERVAL * u32::try_from(claims - 2).unwrap(),
        "an idle worker made {claims} claims in {window:?} at a poll interval of {POLL_INTERVAL:?}"
    );
    assert!(probes <= claims + 1, "an idle worker issued {probes} availability probes against {claims} claims");
    assert_eq!(handle.fetch_job().await.unwrap().status, JobStatus::Queued);

    // Backing off must not mean giving up: the row is still claimed promptly once its lock is released.
    lock.rollback().await.unwrap();
    wait_terminal(&db.queue, handle.id(), 10).await;
    assert_eq!(counter.load(Ordering::SeqCst), 1);
    stop_run(&shutdown, run).await;
}

#[sqlx::test(migrations = "./migrations")]
async fn test_capped_burst_rechecks_an_immediate_retry_without_a_listener(pool: PgPool) {
    let (relay, queue) = relayed_queue(&pool, 4).await;
    let database: String = sqlx::query_scalar("SELECT current_database()::text").fetch_one(&pool).await.unwrap();
    let mut stats = Stats::new(&database).await;
    let probes = stats.since_now(DEQUEUE_PROBE).await;
    relay.refuse_new_connections();
    let state = HandlerGate::default();
    let handle = queue.enqueue(fails_as_sweeper_marks::job(()).retry_delay(Duration::ZERO)).await.unwrap().unwrap();
    let worker = test_worker(queue.clone())
        .register_job(fails_as_sweeper_marks)
        .state(state.clone())
        .burst(true)
        .max_burst_jobs(2)
        .concurrency(2)
        .poll_interval(Duration::from_secs(30))
        .dequeue_timeout(Duration::from_millis(250))
        .build()
        .unwrap();
    let run = tokio::spawn(worker.run_until(CancellationToken::new()));
    state.started().await;
    stats.wait_for_calls(&probes, 1, "the idle processor never checked for more jobs").await;
    state.release();
    tokio::time::timeout(Duration::from_secs(10), run).await.unwrap().unwrap().unwrap();
    let row = handle.fetch_job().await.unwrap();
    assert_eq!((row.status, row.attempts), (JobStatus::Complete, 2));
}

#[pgqueue::job]
async fn enqueues_child(_: (), ctx: JobContext, release: JobState<Arc<tokio::sync::Notify>>) -> anyhow::Result<()> {
    release.0.notified().await;
    ctx.queue().enqueue(counts::job(())).await?;
    Ok(())
}

#[sqlx::test(migrations = "./migrations")]
async fn test_capped_burst_processes_a_child_when_notifications_are_throttled(pool: PgPool) {
    let db = TestDb::with(pool, |builder| builder.notify_throttle(Duration::from_secs(30))).await;
    let mut stats = Stats::new(&db.database).await;
    let probes = stats.since_now(DEQUEUE_PROBE).await;
    let release = Arc::new(tokio::sync::Notify::new());
    let counter = Arc::new(AtomicU32::new(0));
    db.queue.enqueue(enqueues_child::job(())).await.unwrap().unwrap();
    let worker = test_worker(db.queue.clone())
        .register_job(enqueues_child)
        .register_job(counts)
        .state(release.clone())
        .state(counter.clone())
        .burst(true)
        .max_burst_jobs(2)
        .concurrency(2)
        .poll_interval(Duration::from_secs(30))
        .dequeue_timeout(Duration::from_millis(250))
        .build()
        .unwrap();
    let run = tokio::spawn(worker.run_until(CancellationToken::new()));
    stats.wait_for_calls(&probes, 1, "the idle processor never checked for more jobs").await;
    release.notify_one();
    tokio::time::timeout(Duration::from_secs(10), run).await.unwrap().unwrap().unwrap();
    assert_eq!(counter.load(Ordering::SeqCst), 1);
}

/// One sweep tick drains far more than four full batches. The production loop
/// also has a one-second wall-clock budget, which can expire after a single
/// pass when the test runner is starved by another test's compilation. This
/// test gives the same loop a test-owned time budget so the pass limit is the
/// only subject. The tick interval is a minute, so nothing below can be
/// finished by a second tick.
#[sqlx::test(migrations = "./migrations")]
async fn test_sweep_loop_drains_more_than_four_full_batches_per_tick(pool: PgPool) {
    let db = TestDb::with(pool.clone(), |builder| builder.sweep_batch_size(1)).await;
    sqlx::query(
        r#"
        INSERT INTO pgqueue.jobs (
            queue, name, payload, status, completed_at, expires_at
        )
        SELECT $1, 'expired-worker-batch', 'null'::jsonb, 'complete', now(),
               now() - interval '1 second'
        FROM generate_series(1, 5)
        "#,
    )
    .bind(db.queue.name())
    .execute(db.queue.pool())
    .await
    .unwrap();

    let quiet = Duration::from_secs(60);
    let worker = test_worker(db.queue.clone())
        .register_job(always_fails)
        .timers(WorkerTimers { sweep: quiet, abort: quiet, schedule: quiet, worker_info: quiet })
        .build()
        .unwrap();
    let shutdown = CancellationToken::new();
    let run =
        tokio::spawn(pgqueue::__test_support::run_worker_sweeper(worker, shutdown.clone(), Duration::from_secs(60)));

    wait_until(
        Duration::from_secs(20),
        Duration::from_millis(20),
        "worker did not drain all expired sweep batches on its first tick",
        || async {
            sqlx::query_scalar::<_, i64>(
                "SELECT count(*) FROM pgqueue.jobs WHERE queue = $1 AND name = 'expired-worker-batch'",
            )
            .bind(db.queue.name())
            .fetch_one(db.queue.pool())
            .await
            .unwrap()
                == 0
        },
    )
    .await;

    shutdown.cancel();
    tokio::time::timeout(Duration::from_secs(30), run).await.expect("the sweeper did not stop").unwrap();
}

/// An application's foreign key to `pgqueue.jobs` refuses the purge of a job it references on every pass. The tick
/// reports that, and still recovers every stuck job rather than one batch of them. As above, no second tick can help.
#[sqlx::test(migrations = "./migrations")]
async fn test_a_refused_purge_does_not_end_the_sweep_drain(pool: PgPool) {
    let db = TestDb::with(pool.clone(), |builder| builder.sweep_batch_size(1)).await;
    let referenced = db.queue.enqueue(counts::job(())).await.unwrap().unwrap().id();
    let attempt = db.queue.dequeue(1, Uuid::now_v7()).await.unwrap().remove(0);
    assert!(db.queue.finish(&attempt, JobStatus::Complete, None, None).await.unwrap());
    sqlx::raw_sql("CREATE TABLE orders (job_id uuid REFERENCES pgqueue.jobs (id))").execute(&pool).await.unwrap();
    sqlx::query("INSERT INTO orders VALUES ($1)").bind(referenced).execute(&pool).await.unwrap();
    sqlx::query("UPDATE pgqueue.jobs SET expires_at = now() - interval '1 second' WHERE id = $1")
        .bind(referenced)
        .execute(&pool)
        .await
        .unwrap();
    for _ in 0..5 {
        let stuck = db.queue.enqueue(swept_once::job(())).await.unwrap().unwrap().id();
        db.queue.dequeue(1, Uuid::now_v7()).await.unwrap();
        backdate_job_liveness(&db, stuck).await;
    }

    let quiet = Duration::from_secs(60);
    let worker = test_worker(db.queue.clone())
        .register_job(always_fails)
        .timers(WorkerTimers { sweep: quiet, abort: quiet, schedule: quiet, worker_info: quiet })
        .build()
        .unwrap();
    let health = worker.health();
    let shutdown = CancellationToken::new();
    let run =
        tokio::spawn(pgqueue::__test_support::run_worker_sweeper(worker, shutdown.clone(), Duration::from_secs(60)));

    wait_until(
        Duration::from_secs(20),
        Duration::from_millis(20),
        "the refused purge ended the drain before every stuck job was recovered",
        || async { db.queue.counts().await.unwrap().queued == 5 },
    )
    .await;
    wait_until(
        Duration::from_secs(20),
        Duration::from_millis(20),
        "the refused purge was not reported once the drain ended",
        || async {
            health.snapshot().failures.iter().any(|failure| {
                failure.component == WorkerComponent::Sweeper
                    && failure.message.contains("violates foreign key constraint")
            })
        },
    )
    .await;

    shutdown.cancel();
    tokio::time::timeout(Duration::from_secs(30), run).await.expect("the sweeper did not stop").unwrap();
}

#[sqlx::test(migrations = "./migrations")]
async fn test_live_worker_retries_a_sweeper_cancelled_attempt(pool: PgPool) {
    let db = TestDb::new(pool.clone()).await;
    let attempts = Arc::new(AtomicU32::new(0));
    let handle = db.queue.enqueue(swept_once::job(())).await.unwrap().unwrap();
    // Hold sweep leadership outside the worker so phase 2 cannot race the live
    // worker's abort poll and hide a terminal-abort regression.
    let mut sweeper = db.queue.sweeper();
    assert!(sweeper.sweep().await.unwrap().leader);
    let worker = test_worker(db.queue.clone())
        .register_job(swept_once)
        .state(attempts.clone())
        .timers(WorkerTimers { abort: Duration::from_millis(20), sweep: Duration::from_secs(60), ..test_timers() })
        .concurrency(1)
        .build()
        .unwrap();
    let token = CancellationToken::new();
    let run = tokio::spawn(worker.run_until(token.clone()));

    wait_status(&db.queue, handle.id(), JobStatus::Running, 5).await;
    backdate_job_liveness(&db, handle.id()).await;
    let report = sweeper.sweep().await.unwrap();
    assert_eq!(report.cancelling, vec![handle.id()]);
    let row = wait_terminal(&db.queue, handle.id(), 10).await;
    assert_eq!(row.status, JobStatus::Complete);
    assert_eq!(row.attempts, 2, "the swept first attempt must be retried");
    assert_eq!(attempts.load(Ordering::SeqCst), 2);

    stop_run(&token, run).await;
    sweeper.release().await;
}

#[sqlx::test(migrations = "./migrations")]
async fn test_abort_loop_cancels_handler_when_swept_row_is_deleted_before_observation(pool: PgPool) {
    let db = TestDb::with(pool.clone(), |builder| builder.sweep_batch_size(1)).await;
    let (started_tx, mut started_rx) = tokio::sync::mpsc::unbounded_channel();
    let (dropped_tx, mut dropped_rx) = tokio::sync::mpsc::unbounded_channel();
    let completed = Arc::new(AtomicU32::new(0));
    let worker = test_worker(db.queue.clone())
        .register_job(waits_after_row_deletion)
        .register_job(counts)
        .state(MissingRowProbe { started: started_tx, dropped: dropped_tx })
        .state(completed.clone())
        .timers(WorkerTimers { abort: Duration::from_millis(500), sweep: Duration::from_millis(25), ..test_timers() })
        .concurrency(1)
        .build()
        .unwrap();
    let shutdown = CancellationToken::new();
    let run = tokio::spawn(worker.run_until(shutdown.clone()));

    // The sweeper finishes the row `aborted`, so the failure retention is the one that deletes it. Backdating the
    // attempt past its timeout is what makes the sweeper take it: the handler's own deadline is a minute away, so no
    // finish of the worker's can be what deletes the row. The sweeper marks the attempt in one pass and aborts it in
    // the next, 25ms later, so the abort poll — every 500ms — almost always first sees the row gone; seeing it marked
    // or finished stops the handler just as immediately.
    for (tag, retention) in [
        (1, JobRetention::DeleteImmediately),
        (2, JobRetention::For(Duration::from_millis(1))),
    ] {
        let handle =
            db.queue.enqueue(waits_after_row_deletion::job(tag).failed_retention(retention)).await.unwrap().unwrap();
        assert_eq!(tokio::time::timeout(Duration::from_secs(3), started_rx.recv()).await.unwrap(), Some(tag));
        backdate_job_liveness(&db, handle.id()).await;
        wait_until(
            Duration::from_secs(3),
            Duration::from_millis(10),
            "sweeper did not delete the stuck job row",
            || async { db.queue.fetch_job(handle.id()).await.unwrap().is_none() },
        )
        .await;
        assert_eq!(
            tokio::time::timeout(Duration::from_secs(2), dropped_rx.recv()).await.unwrap(),
            Some(tag),
            "the abort poll did not cancel the handler of a row the sweeper deleted"
        );
    }

    let follow_up = db.queue.enqueue(counts::job(())).await.unwrap().unwrap();
    assert_eq!(
        wait_terminal(&db.queue, follow_up.id(), 3).await.status,
        JobStatus::Complete,
        "deleted attempts kept the worker's only processor slot"
    );
    assert_eq!(completed.load(Ordering::SeqCst), 1);

    stop_run(&shutdown, run).await;
}

/// Per-worker heartbeats both isolate stats across separate queues and partition completions within a shared queue
/// instead of republishing queue-wide totals.
#[sqlx::test(migrations = "./migrations")]
async fn test_worker_heartbeats_isolate_and_partition_job_statistics(pool: PgPool) {
    let db = TestDb::new(pool_with_max(&pool, 10).await).await;
    let other = db.another_queue(|builder| builder.name("other")).await;

    let partition = async {
        let counter = Arc::new(AtomicU32::new(0));
        let first = test_worker(db.queue.clone()).register_job(counts).state(counter.clone()).build().unwrap();
        let second = test_worker(db.queue.clone()).register_job(counts).state(counter.clone()).build().unwrap();
        let worker_ids = [first.id(), second.id()];

        let jobs: i64 = 6;
        let mut handles = Vec::new();
        for _ in 0..jobs {
            handles.push(db.queue.enqueue(counts::job(())).await.unwrap().unwrap());
        }

        let token = CancellationToken::new();
        let first_run = tokio::spawn(first.run_until(token.clone()));
        let second_run = tokio::spawn(second.run_until(token.clone()));
        for handle in &handles {
            wait_terminal(&db.queue, handle.id(), 10).await;
        }

        let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
        loop {
            let workers = list_workers(&db.queue).await;
            let per_worker: Vec<i64> = worker_ids
                .iter()
                .map(|id| {
                    workers
                        .iter()
                        .find(|worker| worker.id == *id)
                        .and_then(|worker| worker.stats["complete"].as_i64())
                        .unwrap_or(0)
                })
                .collect();
            let clean = worker_ids.iter().all(|id| {
                workers
                    .iter()
                    .find(|worker| worker.id == *id)
                    .is_some_and(|w| w.stats["failed"] == 0 && w.stats["retried"] == 0 && w.stats["aborted"] == 0)
            });
            if per_worker.iter().sum::<i64>() == jobs && clean {
                break;
            }
            assert!(
                tokio::time::Instant::now() < deadline,
                "per-worker completions must sum to the queue's total, not republish it: {per_worker:?}",
            );
            tokio::time::sleep(Duration::from_millis(25)).await;
        }

        let aggregate = db.queue.stats();
        assert_eq!((aggregate.complete, aggregate.failed, aggregate.retried), (jobs as u64, 0, 0));
        stop_run(&token, first_run).await;
        stop_run(&token, second_run).await;
    };

    let isolated_failures = async {
        let failed_worker = test_worker(other.clone()).register_job(always_fails).build().unwrap();
        let failed_worker_id = failed_worker.id();
        let failed_job = other.enqueue(always_fails::job(())).await.unwrap().unwrap();
        let failed_token = CancellationToken::new();
        let failed_run = tokio::spawn(failed_worker.run_until(failed_token.clone()));

        wait_terminal(&other, failed_job.id(), 5).await;
        let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
        loop {
            let failed_workers = list_workers(&other).await;
            let failed_stats =
                failed_workers.iter().find(|worker| worker.id == failed_worker_id).map(|worker| &worker.stats);
            if failed_stats.is_some_and(|stats| {
                stats["complete"] == 0 && stats["failed"] == 1 && stats["retried"] == 1 && stats["aborted"] == 0
            }) {
                break;
            }
            assert!(
                tokio::time::Instant::now() < deadline,
                "worker heartbeat did not report isolated failure counters: {failed_workers:?}"
            );
            tokio::time::sleep(Duration::from_millis(25)).await;
        }

        let aggregate = other.stats();
        assert_eq!((aggregate.complete, aggregate.failed, aggregate.retried), (0, 1, 1));
        stop_run(&failed_token, failed_run).await;
    };

    tokio::join!(partition, isolated_failures);
}

#[sqlx::test(migrations = "./migrations")]
async fn test_worker_lease_stays_live_during_processor_shutdown_grace(pool: PgPool) {
    let db = TestDb::with(pool.clone(), |builder| builder.sweep_grace(Duration::from_secs(60))).await;
    let gate = HandlerGate::default();
    db.queue.enqueue(repro_drain::job(())).await.unwrap().unwrap();
    let worker = test_worker(db.queue.clone())
        .register_job(repro_drain)
        .state(gate.clone())
        .shutdown_grace(Duration::from_secs(5))
        .build()
        .unwrap();
    let worker_id = worker.id();
    let token = CancellationToken::new();
    let run = tokio::spawn(worker.run_until(token.clone()));
    gate.started().await;

    token.cancel();
    wait_for_worker_intake_closed(&db, worker_id).await;
    // Wait past the initial 300ms lease TTL (3 * 100ms worker_info) to prove the lease keeps renewing during grace.
    tokio::time::sleep(Duration::from_millis(400)).await;
    assert!(
        list_workers(&db.queue).await.iter().any(|worker| worker.id == worker_id),
        "the lease expired while a processor still owned work"
    );
    gate.release();
    stop_run(&token, run).await;
    assert!(!list_workers(&db.queue).await.iter().any(|worker| worker.id == worker_id));
}

#[sqlx::test(migrations = "./migrations")]
async fn test_worker_builder_rejects_invalid_configuration(pool: PgPool) {
    let db = TestDb::new(pool.clone()).await;

    let err = Worker::builder(db.queue.clone()).build().unwrap_err();
    assert!(err.to_string().contains("no jobs registered"), "{err}");

    let err = Worker::builder(db.queue.clone()).run_until(CancellationToken::new()).await.unwrap_err();
    assert!(err.to_string().contains("no jobs registered"), "{err}");

    let err = Worker::builder(db.queue.clone()).register_job(always_fails).burst(true).build().unwrap_err();
    assert!(err.to_string().contains("dequeue_timeout"), "{err}");

    let err = Worker::builder(db.queue.clone()).register_job(always_fails).max_burst_jobs(5).build().unwrap_err();
    assert!(err.to_string().contains("max_burst_jobs requires"), "{err}");

    let err = Worker::builder(db.queue.clone())
        .register_job(always_fails)
        .burst(true)
        .dequeue_timeout(Duration::from_secs(1))
        .max_burst_jobs(0)
        .build()
        .unwrap_err();
    assert!(err.to_string().contains("max_burst_jobs must be greater than zero"), "{err}");

    Worker::builder(db.queue.clone()).register_job(always_fails).register_job(always_fails).build().unwrap();

    let err = Worker::builder(db.queue.clone())
        .register_job(registration_collision_a)
        .register_job(registration_collision_b)
        .build()
        .unwrap_err();
    assert!(err.to_string().contains("multiple job types"), "{err}");

    Worker::builder(db.queue.clone()).schedule_cron("0 * * * *", counts::job(())).build().unwrap();

    let err = Worker::builder(db.queue.clone()).schedule_cron("not a cron", counts::job(())).build().unwrap_err();
    assert!(err.to_string().contains("invalid cron expression"), "{err}");

    let err = Worker::builder(db.queue.clone())
        .schedule_cron("0 * * * *", counts::job(()))
        .schedule_cron("30 * * * *", counts::job(()))
        .build()
        .unwrap_err();
    assert!(err.to_string().contains("cron dedupe key"), "{err}");

    let err = Worker::builder(db.queue.clone())
        .schedule_cron("* * * * *", bad_payload::job([((1u32, 2u32), 3u32)].into_iter().collect()))
        .build()
        .unwrap_err();
    assert!(matches!(err, Error::Serde(_)), "{err}");

    let err = Worker::builder(db.queue.clone())
        .register_job(always_fails)
        .timers(WorkerTimers { abort: Duration::ZERO, ..WorkerTimers::default() })
        .build()
        .unwrap_err();
    assert!(err.to_string().contains("abort timer"), "{err}");

    let err =
        Worker::builder(db.queue.clone()).register_job(always_fails).poll_interval(Duration::ZERO).build().unwrap_err();
    assert!(err.to_string().contains("poll interval"), "{err}");

    let err =
        Worker::builder(db.queue.clone()).register_job(always_fails).abort_grace(Duration::MAX).build().unwrap_err();
    assert!(err.to_string().contains("abort grace"), "{err}");

    let err = Worker::builder(db.queue.clone())
        .register_job(always_fails)
        .burst(true)
        .dequeue_timeout(Duration::ZERO)
        .build()
        .unwrap_err();
    assert!(err.to_string().contains("dequeue timeout"), "{err}");

    let err = Worker::builder(db.queue.clone()).register_job(always_fails).concurrency(0).build().unwrap_err();
    assert!(err.to_string().contains("concurrency"), "{err}");

    if usize::BITS > i64::BITS {
        let err =
            Worker::builder(db.queue.clone()).register_job(always_fails).concurrency(usize::MAX).build().unwrap_err();
        assert!(err.to_string().contains("concurrency"), "{err}");
    }

    let err = Worker::builder(db.queue.clone()).register_job(always_fails).concurrency(65_537).build().unwrap_err();
    assert!(err.to_string().contains("concurrency"), "{err}");
    let err = Worker::builder(db.queue.clone())
        .register_job(always_fails)
        .concurrency(i64::MAX as usize)
        .build()
        .unwrap_err();
    assert!(err.to_string().contains("concurrency"), "{err}");
    Worker::builder(db.queue.clone()).register_job(always_fails).concurrency(65_536).build().expect("the cap builds");

    // Metadata with NUL or excessive JSON nesting is rejected at build time while valid boundaries pass.
    match Worker::builder(db.queue.clone()).register_job(repro_noop).metadata(json!({ "host": "web-01\u{0}" })).build()
    {
        Err(Error::Config(message)) => assert!(message.contains("must not contain NUL"), "{message}"),
        Err(other) => panic!("unstorable metadata must be a config error: {other}"),
        Ok(_) => panic!("metadata PostgreSQL cannot store must be refused"),
    }
    Worker::builder(db.queue.clone())
        .register_job(repro_noop)
        .metadata(json!({ "host": "web-01" }))
        .build()
        .expect("valid metadata must still build");

    match Worker::builder(db.queue.clone()).register_job(repro_noop).metadata(crate::nested_json(128)).build() {
        Err(Error::Config(message)) => assert_eq!(message, "worker metadata must not nest deeper than 127 levels"),
        Err(other) => panic!("undecodable metadata must be a config error: {other}"),
        Ok(_) => panic!("metadata this crate can never read back must be refused"),
    }
    Worker::builder(db.queue.clone())
        .register_job(repro_noop)
        .metadata(crate::nested_json(127))
        .build()
        .expect("the deepest readable metadata must still build");
}

#[pgqueue::job]
async fn quick_nap(_: (), state: JobState<HandlerGate>) -> anyhow::Result<()> {
    state.0.park().await;
    Ok(())
}

#[sqlx::test(migrations = "./migrations")]
async fn test_abort_health_recovers_when_no_attempts_remain(pool: PgPool) {
    let control = TestDb::new(pool.clone()).await;
    let worker_pool = sqlx::postgres::PgPoolOptions::new()
        .max_connections(5)
        .connect_with(pool.connect_options().as_ref().clone().options([("lock_timeout", "50ms")]))
        .await
        .unwrap();
    let worker_db = TestDb::new(worker_pool).await;
    let probe = HandlerGate::default();
    control.queue.enqueue(quick_nap::job(())).await.unwrap().unwrap();
    let worker = test_worker(worker_db.queue.clone())
        .register_job(quick_nap)
        .state(probe.clone())
        .timers(WorkerTimers { abort: Duration::from_millis(150), ..test_timers() })
        .concurrency(1)
        .build()
        .unwrap();
    let health = worker.health();
    let shutdown = CancellationToken::new();
    let run = tokio::spawn(worker.run_until(shutdown.clone()));
    probe.started().await;

    let mut lock = control.queue.pool().begin().await.unwrap();
    sqlx::query("LOCK TABLE pgqueue.jobs IN ACCESS EXCLUSIVE MODE").execute(&mut *lock).await.unwrap();
    wait_until(Duration::from_secs(5), Duration::from_millis(10), "abort poll failure was not reported", || async {
        health.snapshot().failures.iter().any(|failure| failure.component == WorkerComponent::Abort)
    })
    .await;

    lock.rollback().await.unwrap();
    probe.release();
    wait_until(
        Duration::from_secs(5),
        Duration::from_millis(10),
        "abort health did not recover after the attempt finished",
        || async { !health.snapshot().failures.iter().any(|failure| failure.component == WorkerComponent::Abort) },
    )
    .await;

    stop_run(&shutdown, run).await;
}

#[pgqueue::job(max_attempts = 2)]
async fn fails_after_release(_: (), state: JobState<HandlerGate>, ctx: JobContext) -> anyhow::Result<()> {
    if ctx.attempt() == 1 {
        state.0.park().await;
    }
    anyhow::bail!("attempt failed")
}

/// Transient database errors on finish, retry, and shutdown-drain finalization are all retried until they commit.
#[sqlx::test(migrations = "./migrations")]
async fn test_worker_retries_transient_finish_and_retry_failures_including_during_shutdown(pool: PgPool) {
    let db = TestDb::with(pool_with_max(&pool, 10).await, |builder| builder.sweep_grace(Duration::from_secs(60))).await;
    let fast_retry =
        WorkerShutdownTimeouts { retry_interval: Duration::from_millis(50), ..WorkerShutdownTimeouts::default() };
    fail_first_finalization(&pool).await;

    // 1. Transient finish failure and 2. transient retry failure on a live worker.
    let probe = HandlerGate::default();
    let worker = pgqueue::__test_support::worker_shutdown_timeouts(
        test_worker(db.queue.clone())
            .register_job(quick_nap)
            .register_job(fails_after_release)
            .state(probe.clone())
            .concurrency(1),
        fast_retry,
    )
    .build()
    .unwrap();
    let token = CancellationToken::new();
    let run = tokio::spawn(worker.run_until(token.clone()));

    let finish_handle = db.queue.enqueue(quick_nap::job(())).await.unwrap().unwrap();
    probe.started().await;
    probe.release();
    let finish_row = wait_terminal(&db.queue, finish_handle.id(), 10).await;
    assert_eq!((finish_row.status, finish_row.attempts), (JobStatus::Complete, 1));

    sqlx::raw_sql("ALTER SEQUENCE pgqueue.repro_finalization_failures RESTART WITH 1").execute(&pool).await.unwrap();
    let retry_handle = db.queue.enqueue(fails_after_release::job(())).await.unwrap().unwrap();
    probe.started().await;
    probe.release();
    let retry_row = wait_terminal(&db.queue, retry_handle.id(), 10).await;
    assert_eq!((retry_row.status, retry_row.attempts), (JobStatus::Failed, 2));
    assert_eq!(retry_row.error.as_deref(), Some("failed: attempt failed"));
    stop_run(&token, run).await;

    // 3. Transient finish failure after shutdown has already closed intake still retries within `shutdown_grace`.
    sqlx::raw_sql("ALTER SEQUENCE pgqueue.repro_finalization_failures RESTART WITH 1").execute(&pool).await.unwrap();
    let gate = HandlerGate::default();
    let drain_handle = db.queue.enqueue(repro_drain_result::job(())).await.unwrap();
    let shutdown = CancellationToken::new();
    let drain_worker = pgqueue::__test_support::worker_shutdown_timeouts(
        Worker::builder(db.queue.clone())
            .register_job(repro_drain_result)
            .state(gate.clone())
            .timers(test_timers())
            .poll_interval(Duration::from_millis(50))
            .shutdown_grace(Duration::from_secs(30)),
        fast_retry,
    )
    .build()
    .unwrap();
    let worker_id = drain_worker.id();
    let run = tokio::spawn(drain_worker.run_until(shutdown.clone()));

    gate.started().await;
    shutdown.cancel();
    wait_for_worker_intake_closed(&db, worker_id).await;
    gate.release();

    tokio::time::timeout(Duration::from_secs(30), run)
        .await
        .expect("worker did not finish its drain")
        .unwrap()
        .unwrap();
    let row = db
        .queue
        .fetch_job(drain_handle.job_id())
        .await
        .unwrap()
        .expect("the job row must survive its own successful attempt");
    assert_eq!(
        (row.status, row.attempts, row.result),
        (JobStatus::Complete, 1, Some(json!(42))),
        "a handler that succeeded during the drain must not lose its result to one transient finalize error"
    );
}

/// Drops the schema from a connection of its own, retrying while the worker
/// still holds the locks it needs.
///
/// Issuing it through the worker's pool made it compete with the very
/// statements it is trying to break — the drop needs `ACCESS EXCLUSIVE` on
/// tables a live worker is reading — and an unbounded wait for that lock is
/// what failed the test outright when it lost the race. A bounded wait that is
/// retried lets the worker's statements through in between, so the schema goes
/// once there is a gap, and any error other than that contention still fails
/// the test.
async fn drop_schema_outside_the_pool(db: &TestDb) {
    use sqlx::Connection;

    let mut conn =
        PgConnection::connect_with(db.pool.connect_options().as_ref()).await.expect("connect for schema drop");
    sqlx::query("SET lock_timeout = '500ms'").execute(&mut conn).await.expect("bound the drop's lock wait");
    let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
    loop {
        match sqlx::query("DROP SCHEMA pgqueue CASCADE").execute(&mut conn).await {
            Ok(_) => break,
            Err(error) => {
                let code = error.as_database_error().and_then(|error| error.code()).map(|code| code.to_string());
                // 55P03 lock_not_available, 40P01 deadlock_detected: both mean
                // the worker was mid-statement, which is exactly the state this
                // test creates on purpose.
                assert!(
                    matches!(code.as_deref(), Some("55P03" | "40P01")),
                    "dropping the schema failed for an unexpected reason: {error}"
                );
                assert!(
                    tokio::time::Instant::now() < deadline,
                    "the schema drop never won its lock against the worker"
                );
            }
        }
    }
    conn.close().await.expect("close schema drop connection");
}

#[sqlx::test(migrations = "./migrations")]
async fn test_worker_survives_the_database_disappearing(pool: PgPool) {
    let db = TestDb::new(pool.clone()).await;
    db.queue.enqueue(quick_nap::job(())).await.unwrap().unwrap();
    let probe = HandlerGate::default();

    let worker = pgqueue::__test_support::worker_shutdown_timeouts(
        test_worker(db.queue.clone())
            .register_job(quick_nap)
            .state(probe.clone())
            .timers(WorkerTimers {
                abort: Duration::from_millis(50),
                schedule: Duration::from_millis(100),
                sweep: Duration::from_millis(200),
                worker_info: Duration::from_millis(100),
            })
            .concurrency(2)
            .shutdown_grace(Duration::from_millis(100)),
        WorkerShutdownTimeouts {
            shutdown_write: Duration::from_millis(150),
            force_finalize: Duration::from_millis(300),
            hard_shutdown: Duration::from_millis(600),
            shutdown_step: Duration::from_millis(200),
            retry_interval: Duration::from_millis(50),
        },
    )
    .build()
    .unwrap();
    let token = CancellationToken::new();
    let mut run = tokio::spawn(worker.run_until(token.clone()));

    // Wait until the nap job is mid-flight, then nuke the schema: dequeues,
    // abort polls, sweeps, heartbeats, and the job finalization all start
    // failing. The worker must log and keep running, never crash.
    probe.started().await;
    drop_schema_outside_the_pool(&db).await;

    probe.release();
    assert!(
        tokio::time::timeout(Duration::from_millis(300), &mut run).await.is_err(),
        "worker must survive database loss"
    );

    stop_run(&token, run).await;
}

/// JSON object keys must be strings; a tuple-keyed map cannot serialize.
#[pgqueue::job]
async fn bad_payload(_args: std::collections::HashMap<(u32, u32), u32>) -> anyhow::Result<()> {
    Ok(())
}

#[sqlx::test(migrations = "./migrations")]
#[ignore = "stress test"]
async fn test_shutdown_abort_retry_and_sweep_interoperate_under_stress(pool: PgPool) {
    let db = TestDb::new(pool).await;
    for _ in 0..25 {
        let handle = db.queue.enqueue(counts::job(())).await.unwrap().unwrap();
        // Hold the only ready row so the worker starts, finds nothing
        // claimable, and shuts down with the job still queued.
        let lock = hold_row_lock(db.queue.pool(), handle.id()).await;

        let counter = Arc::new(AtomicU32::new(0));
        let worker = test_worker(db.queue.clone()).register_job(counts).state(counter.clone()).build().unwrap();
        let worker_id = worker.id();
        let token = CancellationToken::new();
        let run = tokio::spawn(worker.run_until(token.clone()));
        wait_for_worker_lease(&db.queue, worker_id).await;
        token.cancel();
        tokio::time::timeout(Duration::from_secs(5), run)
            .await
            .expect("contended worker shutdown timed out")
            .unwrap()
            .unwrap();
        lock.rollback().await.unwrap();

        assert!(handle.abort("stress abort").await.unwrap());
        assert!(db.queue.retry_job(handle.id(), "stress retry").await.unwrap());
        let mut sweeper = db.queue.sweeper();
        assert!(sweeper.sweep().await.unwrap().leader);
        sweeper.release().await;

        test_worker(db.queue.clone())
            .register_job(counts)
            .state(counter.clone())
            .burst(true)
            .dequeue_timeout(Duration::from_millis(400))
            .max_burst_jobs(1)
            .build()
            .unwrap()
            .run_until(CancellationToken::new())
            .await
            .unwrap();
        assert_eq!(counter.load(Ordering::SeqCst), 1);
    }
}

/// Blocks an OS runtime thread until released, simulating a synchronous HTTP client or CPU-bound loop inside a handler
/// without forcing Tokio runtime teardown to sleep for seconds after shutdown succeeds.
#[derive(Clone, Default)]
struct ThreadBlockGate(Arc<(Mutex<bool>, std::sync::Condvar)>);

impl ThreadBlockGate {
    fn wait(&self) {
        let (lock, condvar) = &*self.0;
        let mut released = lock.lock().unwrap_or_else(|e| e.into_inner());
        let deadline = std::time::Instant::now() + Duration::from_secs(10);
        while !*released {
            let Some(remaining) = deadline.checked_duration_since(std::time::Instant::now()) else {
                break;
            };
            let (guard, timeout) = condvar.wait_timeout(released, remaining).unwrap_or_else(|e| e.into_inner());
            released = guard;
            if timeout.timed_out() {
                break;
            }
        }
    }

    fn release(&self) {
        let (lock, condvar) = &*self.0;
        *lock.lock().unwrap_or_else(|e| e.into_inner()) = true;
        condvar.notify_all();
    }
}

struct ThreadBlockGuard(ThreadBlockGate);

impl Drop for ThreadBlockGuard {
    fn drop(&mut self) {
        self.0.release();
    }
}

#[pgqueue::job(name = "thread_blocking", timeout_ms = 200, max_attempts = 1)]
async fn thread_blocking(_: (), gate: JobState<ThreadBlockGate>) -> anyhow::Result<()> {
    gate.0.wait();
    Ok(())
}

/// `JoinHandle::abort` only lands at the next yield point, so an uncancellable
/// handler must not be able to hold the attempt — and its late `Ok` must not
/// overwrite the timeout that already fired.
///
/// Needs a multi-threaded runtime: on `#[sqlx::test]`'s current-thread one the
/// blocking handler would stall the test itself.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_worker_times_out_an_attempt_that_blocks_its_runtime_thread() {
    crate::init_tracing();
    let url = crate::fresh_database("blocking_timeout").await;
    let queue = Queue::connect(&url).await.unwrap();
    let id = queue.enqueue(thread_blocking::job(())).await.unwrap().job_id();

    let gate = ThreadBlockGate::default();
    let _guard = ThreadBlockGuard(gate.clone());
    let shutdown = CancellationToken::new();
    let worker = Worker::builder(queue.clone())
        .register_job(thread_blocking)
        .state(gate.clone())
        .concurrency(1)
        .timers(test_timers())
        .build()
        .unwrap();
    let run = tokio::spawn(worker.run_until(shutdown.clone()));

    wait_until(
        Duration::from_secs(30),
        Duration::from_millis(20),
        "the blocked attempt was never finalized",
        || async { queue.fetch_job(id).await.unwrap().is_some_and(|row| row.status.is_terminal()) },
    )
    .await;

    let row = queue.fetch_job(id).await.unwrap().unwrap();
    assert_eq!(row.status, JobStatus::Failed);
    assert!(
        row.error.unwrap_or_default().contains("attempt exceeded"),
        "the timeout must win; a late handler success must not overwrite it"
    );

    // Shutdown finishes while the handler's OS thread is still blocked; releasing the gate afterwards lets runtime
    // teardown exit immediately without waiting out a multi-second sleep.
    shutdown.cancel();
    tokio::time::timeout(Duration::from_secs(10), run)
        .await
        .expect("worker shutdown must not wait for the blocking handler")
        .unwrap()
        .unwrap();
    gate.release();
}

#[cfg(unix)]
const SIGNAL_GATE: i32 = 7_301;

/// Runs until the test releases [`SIGNAL_GATE`], from whichever process.
#[cfg(unix)]
#[pgqueue::job(max_attempts = 1)]
async fn waits_for_signal_gate(_: (), ctx: JobContext) -> anyhow::Result<()> {
    sqlx::query("SELECT pg_advisory_xact_lock($1, hashtext(current_database()))")
        .bind(SIGNAL_GATE)
        .execute(ctx.queue().pool())
        .await?;
    Ok(())
}

/// Every other test stops a worker through `run_until`. `run` is what a deployed process calls, and only the signal an
/// orchestrator sends it ends it. That signal reaches the whole process, so the test runs itself again as a child,
/// which serves a worker and a dashboard until the signal arrives.
#[cfg(unix)]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_a_termination_signal_lets_the_running_job_finish_and_ends_the_process() {
    const DATABASE: &str = "PGQUEUE_TEST_SIGNAL_DATABASE_URL";
    crate::init_tracing();
    if let Ok(url) = std::env::var(DATABASE) {
        let queue = Queue::connect(&url).await.unwrap();
        let server = pgqueue::Dashboard::new([queue.clone()]).basic_auth("admin", "s3cretpw").serve_on("127.0.0.1", 0);
        let worker = Worker::builder(queue).register_job(waits_for_signal_gate);
        tokio::try_join!(worker.run(), server.run()).unwrap();
        return;
    }

    /// Kills the child if the test fails before it exits.
    struct Child(std::process::Child);
    impl Drop for Child {
        fn drop(&mut self) {
            let _ = self.0.kill();
            let _ = self.0.wait();
        }
    }

    for signal in ["TERM", "INT"] {
        let database = format!("signal_{}", signal.to_lowercase());
        let url = crate::fresh_database(&database).await;
        let queue = Queue::connect(&url).await.unwrap();
        let gate = hold_gate(queue.pool(), SIGNAL_GATE, &format!("it_{database}")).await;
        let job = queue.enqueue(waits_for_signal_gate::job(())).await.unwrap().unwrap();

        let mut child = Child(
            std::process::Command::new(std::env::current_exe().unwrap())
                .args([
                    "worker_test::test_a_termination_signal_lets_the_running_job_finish_and_ends_the_process",
                    "--exact",
                    "--nocapture",
                ])
                .env(DATABASE, &url)
                .stdout(std::process::Stdio::null())
                .spawn()
                .unwrap(),
        );
        wait_until(Duration::from_secs(30), Duration::from_millis(20), "the child never started the job", || async {
            job.fetch_job().await.unwrap().status == JobStatus::Running
        })
        .await;

        let sent =
            std::process::Command::new("kill").args([format!("-{signal}"), child.0.id().to_string()]).status().unwrap();
        assert!(sent.success(), "SIG{signal} was not sent");
        wait_until(Duration::from_secs(10), Duration::from_millis(20), "the signal did not close intake", || async {
            sqlx::query_scalar::<_, bool>("SELECT EXISTS (SELECT 1 FROM pgqueue.workers WHERE NOT accepting)")
                .fetch_one(queue.pool())
                .await
                .unwrap()
        })
        .await;
        assert!(child.0.try_wait().unwrap().is_none(), "SIG{signal} ended the process under its running job");

        gate.rollback().await.unwrap();
        let status = wait_for_some(
            Duration::from_secs(10),
            Duration::from_millis(20),
            "the child did not exit after its job finished",
            || std::future::ready(child.0.try_wait().unwrap()),
        )
        .await;
        assert!(status.success(), "the child exited with {status} after SIG{signal}");
        let row = job.fetch_job().await.unwrap();
        assert_eq!((row.status, row.attempts), (JobStatus::Complete, 1), "after SIG{signal}");
    }
}

#[pgqueue::job(name = "listenerless", max_attempts = 1)]
async fn listenerless(_: ()) -> anyhow::Result<()> {
    Ok(())
}

/// The dedicated LISTEN connection lives outside the query pool, so it can be
/// refused while the pool is fine. Fetching already has a polling fallback, so
/// the worker must degrade instead of dying (which would be a crash loop).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_worker_processes_jobs_by_polling_when_the_listener_cannot_connect() {
    crate::init_tracing();
    let (url, _, queue) = queue_without_a_listener("listenerless").await;
    // The test observes the job as the database owner, who may still connect. The worker detaches one of the four
    // pooled connections to hold sweep leadership, and the role may not replace it, so a status read through the
    // worker's queue failed whenever the worker had the other three busy.
    let observer = Queue::connect(&url).await.unwrap();
    let id = queue.enqueue(listenerless::job(())).await.unwrap().job_id();

    let shutdown = CancellationToken::new();
    let worker = Worker::builder(queue.clone())
        .register_job(listenerless)
        .timers(test_timers())
        .poll_interval(Duration::from_millis(50))
        .build()
        .unwrap();
    let worker_id = worker.id();
    let health = worker.health();
    let run = tokio::spawn(worker.run_until(shutdown.clone()));

    wait_until(
        Duration::from_secs(60),
        Duration::from_millis(50),
        "job was never processed by the polling fallback",
        || async { observer.fetch_job(id).await.unwrap().is_some_and(|row| row.status == JobStatus::Complete) },
    )
    .await;
    // Losing notifications is a real degradation, so it is reported as one.
    // Nothing orders the listener's failed connect against the poll loop that
    // completes the job, so the failure can land after the job does.
    wait_until(
        Duration::from_secs(60),
        Duration::from_millis(50),
        "notification failure was never reported",
        || async {
            health.snapshot().failures.iter().any(|failure| failure.component == WorkerComponent::Notification)
        },
    )
    .await;

    shutdown.cancel();
    // Shutdown wants connections this role is deliberately not allowed, so its
    // `Err` is not what this test asserts — but a panicking loop or a worker that
    // never stopped at all still is, and both come back as `None`.
    assert!(crate::join_worker(run, Duration::from_secs(30)).await.is_some(), "the worker did not return a result");
    let live: bool = sqlx::query_scalar(
        "SELECT EXISTS (
             SELECT 1 FROM pgqueue.workers
             WHERE id = $1 AND accepting AND expires_at > now()
         )",
    )
    .bind(worker_id)
    .fetch_one(observer.pool())
    .await
    .unwrap();
    assert!(!live, "a worker that returned must not still advertise a live, accepting lease");
}

/// Burns CPU without reaching an `await`, so `JoinHandle::abort` cannot take
/// effect and the handler runs to completion after the deadline has fired.
fn spin_for(duration: Duration) {
    let deadline = std::time::Instant::now() + duration;
    while std::time::Instant::now() < deadline {
        std::hint::spin_loop();
    }
}

// ---------------------------------------------------------------------------
// The timeout arm must not invent an outcome the handler already produced
// ---------------------------------------------------------------------------

/// Counts handler bodies that ran all the way to their final statement.
#[derive(Clone, Default)]
struct SideEffects {
    errors: Arc<AtomicUsize>,
    successes: Arc<AtomicUsize>,
}

/// The last `await` resolves on the same instant as the attempt deadline, so the biased select can take the timeout arm
/// while this handler is already running on another worker thread. Past that point it has no yield point left, so
/// `abort()` cannot stop it, and it settles with a real error.
///
/// Keep the sleep equal to `timeout_ms`. Waking *earlier* does not exercise the race: while the handler holds a
/// runtime thread the select is never polled, so the task arm wins. Waking *later* means `abort()` lands at a yield
/// point and there is no outcome to keep. The counter is bumped immediately before returning, so it is exactly how many
/// attempts completed. Which of them win the race depends on machine load, but the asserted invariant does not.
#[pgqueue::job(name = "repro_late_error", max_attempts = 1, timeout_ms = 60)]
async fn repro_late_error(_: (), state: JobState<SideEffects>) -> anyhow::Result<()> {
    tokio::time::sleep(Duration::from_millis(60)).await;
    spin_for(Duration::from_millis(45));
    state.0.errors.fetch_add(1, Ordering::SeqCst);
    anyhow::bail!("payment gateway declined: card_expired")
}

/// Reaches the counter only by running to completion, so the count is proof the attempt genuinely succeeded rather than
/// timing out.
#[pgqueue::job(name = "repro_late_success", max_attempts = 2, timeout_ms = 60, retry_delay_ms = 0)]
async fn repro_late_success(_: (), state: JobState<SideEffects>) -> anyhow::Result<()> {
    tokio::time::sleep(Duration::from_millis(60)).await;
    spin_for(Duration::from_millis(80));
    state.0.successes.fetch_add(1, Ordering::SeqCst);
    Ok(())
}

/// A handler that settles with an error just past its attempt deadline keeps its own diagnosis rather than a synthetic
/// timeout, while a late success still counts as a timeout and respects `max_attempts`.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_attempts_settling_after_timeout_record_error_and_respect_max_attempts() {
    crate::init_tracing();
    let url = crate::fresh_database("late_timeout").await;
    let queue = Queue::connect(&url).await.unwrap();
    let mut error_ids = Vec::new();
    for _ in 0..5 {
        error_ids.push(queue.enqueue(repro_late_error::job(())).await.unwrap().job_id());
    }
    let success_id = queue.enqueue(repro_late_success::job(())).await.unwrap().job_id();

    let effects = SideEffects::default();
    let shutdown = CancellationToken::new();
    let worker = Worker::builder(queue.clone())
        .register_job(repro_late_error)
        .register_job(repro_late_success)
        .state(effects.clone())
        // One at a time: a spinning handler must not starve the worker's select on this runtime.
        .concurrency(1)
        .timers(test_timers())
        .poll_interval(Duration::from_millis(50))
        .build()
        .unwrap();
    let run = tokio::spawn(worker.run_until(shutdown.clone()));

    let mut errors = Vec::new();
    for id in error_ids {
        errors.push(wait_terminal(&queue, id, 30).await.error.unwrap_or_default());
    }
    let late_success = wait_terminal(&queue, success_id, 30).await;
    shutdown.cancel();
    assert!(
        matches!(crate::join_worker(run, Duration::from_secs(10)).await, Some(Ok(()))),
        "the worker did not shut down cleanly"
    );

    let completed = effects.errors.load(Ordering::SeqCst);
    let real = errors.iter().filter(|e| e.contains("card_expired")).count();
    assert_eq!(real, completed, "every completed attempt must record its own error; got {errors:?}");
    assert!(completed > 0, "no attempt settled after its deadline, so the race went untested");

    let error = late_success.error.unwrap_or_default();
    assert_eq!(late_success.status, JobStatus::Failed, "{error}");
    assert!(error.contains("attempt exceeded"), "{error:?}");
    assert_eq!(late_success.attempts, 2, "the attempt budget must still be honoured");
    assert!(
        effects.successes.load(Ordering::SeqCst) <= 2,
        "a late success must not run more attempts than the budget allows"
    );
}

// ---------------------------------------------------------------------------
// Recovering from connections the database refuses
// ---------------------------------------------------------------------------

/// Warms a full pool for a role, then withdraws its right to open *new*
/// connections. Established connections keep working, so the query pool stays
/// healthy while the listener — which needs its own connection outside the
/// pool — cannot start.
async fn queue_without_a_listener(tag: &str) -> (String, String, Queue) {
    let url = crate::fresh_database(tag).await;
    Queue::connect(&url).await.unwrap();
    let client_url = crate::limited_role_url(&url, -1).await;
    let pool =
        sqlx::postgres::PgPoolOptions::new().min_connections(4).max_connections(4).connect(&client_url).await.unwrap();
    crate::revoke_connect(&url, &client_url).await;
    let queue = Queue::builder(&client_url).pool(pool).connect().await.unwrap();
    (url, client_url, queue)
}

#[pgqueue::job(name = "repro_noop", max_attempts = 1)]
async fn repro_noop(_: ()) -> anyhow::Result<()> {
    Ok(())
}

/// The listener is refused at startup, so the worker falls back to polling and
/// reports the degradation. Once the database stops refusing connections it
/// must reconnect on its own: a one-second refusal that permanently downgraded
/// a worker to polling — and pinned it Degraded — would need an operator to
/// notice and restart it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_notification_listener_recovers_after_a_refused_start() {
    crate::init_tracing();
    let (url, client_url, queue) = queue_without_a_listener("listener_restart").await;
    assert!(pgqueue::__test_support::set_listener_reconnect_delays(
        &queue,
        Duration::from_millis(50),
        Duration::from_millis(200),
    ));

    let shutdown = CancellationToken::new();
    let worker = Worker::builder(queue.clone())
        .register_job(repro_noop)
        .timers(test_timers())
        .poll_interval(Duration::from_millis(50))
        .build()
        .unwrap();
    let health = worker.health();
    let run = tokio::spawn(worker.run_until(shutdown.clone()));

    wait_until(
        Duration::from_secs(60),
        Duration::from_millis(50),
        "notification listener never reported a failure",
        || async {
            health.snapshot().failures.iter().any(|failure| failure.component == WorkerComponent::Notification)
        },
    )
    .await;

    crate::grant_connect(&url, &client_url).await;

    let admin = PgPool::connect(&url).await.unwrap();
    wait_until(
        Duration::from_secs(30),
        Duration::from_millis(100),
        "the listener never reconnected after the database healed",
        || async {
            sqlx::query_scalar::<_, i64>(
                "SELECT count(*) FROM pg_stat_activity
                 WHERE datname = current_database() AND query LIKE 'LISTEN %'",
            )
            .fetch_one(&admin)
            .await
            .unwrap()
                > 0
        },
    )
    .await;
    wait_until(Duration::from_secs(30), Duration::from_millis(100), "notification health never recovered", || async {
        !health.snapshot().failures.iter().any(|failure| failure.component == WorkerComponent::Notification)
    })
    .await;

    shutdown.cancel();
    // Asserted, not discarded: a worker that ended in `Err` — a background loop
    // that panicked, a shutdown step that timed out — would otherwise pass this
    // test silently.
    assert!(
        matches!(crate::join_worker(run, Duration::from_secs(30)).await, Some(Ok(()))),
        "the worker did not shut down cleanly"
    );
}

/// The listener runs on the runtime of whoever needed it first, and a worker can be on another one that lives longer.
/// The listener ended with its runtime for good, and the worker went on polling and called itself healthy.
#[sqlx::test(migrations = "./migrations")]
async fn test_a_worker_restarts_a_listener_that_ended_with_its_runtime(pool: PgPool) {
    let db = TestDb::new(pool).await;
    let (subscribed, subscription) = tokio::sync::oneshot::channel();
    let (end, ended) = std::sync::mpsc::channel::<()>();
    let queue = db.queue.clone();
    let listening = std::thread::spawn(move || {
        let runtime = tokio::runtime::Builder::new_multi_thread().worker_threads(1).enable_all().build().unwrap();
        runtime.block_on(async { pgqueue::__test_support::listener_wakeups(&queue).recv().await }).unwrap();
        subscribed.send(()).unwrap();
        let _ = ended.recv();
    });
    tokio::time::timeout(Duration::from_secs(10), subscription).await.expect("the listener never subscribed").unwrap();
    let listener = pgqueue::__test_support::listener_health(&db.queue);

    // It polls once an hour, so only the listener can tell it of a job in time.
    let worker = test_worker(db.queue.clone())
        .register_job(repro_noop)
        .poll_interval(Duration::from_secs(3_600))
        .build()
        .unwrap();
    let health = worker.health();
    let token = CancellationToken::new();
    let run = tokio::spawn(worker.run_until(token.clone()));
    let first = db.queue.enqueue(repro_noop::job(())).await.unwrap().unwrap();
    assert_eq!(wait_terminal(&db.queue, first.id(), 10).await.status, JobStatus::Complete);

    drop(end);
    // Nothing else runs on this thread meanwhile, so the worker has yet to notice.
    listening.join().unwrap();
    assert!(listener.borrow().is_some(), "the listener ended without saying so");
    wait_until(Duration::from_secs(10), Duration::from_millis(10), "the listener was not started again", || async {
        listener.borrow().is_none()
    })
    .await;
    let second = db.queue.enqueue(repro_noop::job(())).await.unwrap().unwrap();
    assert_eq!(wait_terminal(&db.queue, second.id(), 10).await.status, JobStatus::Complete);
    wait_until(Duration::from_secs(10), Duration::from_millis(10), "the worker stayed degraded", || async {
        health.snapshot().failures.is_empty()
    })
    .await;
    stop_run(&token, run).await;
}

/// An application that rotates its credentials sets new options on the pool it gave the queue. The listener kept the
/// ones the pool started with, so once its session was lost it was refused for good.
#[sqlx::test(migrations = "./migrations")]
async fn test_the_listener_reconnects_with_the_options_its_pool_has_by_then(pool: PgPool) {
    let db = TestDb::new(pool.clone()).await;
    pgqueue::__test_support::set_listener_reconnect_delays(
        &db.queue,
        Duration::from_millis(50),
        Duration::from_millis(50),
    );
    let mut wakeups = pgqueue::__test_support::listener_wakeups(&db.queue);
    tokio::time::timeout(Duration::from_secs(10), wakeups.recv())
        .await
        .expect("the listener never subscribed")
        .unwrap();

    pool.set_connect_options(pool.connect_options().as_ref().clone().application_name("rotated"));
    sqlx::query(
        "SELECT pg_terminate_backend(pid) FROM pg_stat_activity
         WHERE datname = current_database() AND query LIKE 'LISTEN %'",
    )
    .execute(&pool)
    .await
    .unwrap();
    tokio::time::timeout(Duration::from_secs(10), wakeups.recv()).await.expect("the listener never came back").unwrap();
    let names = sqlx::query_scalar::<_, String>(
        "SELECT application_name FROM pg_stat_activity
         WHERE datname = current_database() AND query LIKE 'LISTEN %'",
    )
    .fetch_all(&pool)
    .await
    .unwrap();
    assert_eq!(names, ["rotated"]);
}

/// A sustained outage must not be retried at a fixed cadence: the reconnect
/// delay doubles per failed attempt, so a long outage costs one connection
/// attempt (and one warn) per capped interval — and the listener must still
/// reconnect on its own once the outage ends. Only the time between the first
/// and fourth failures the health watch reports is asserted, and only from
/// below: doubling spreads them further apart than a fixed cadence would, and
/// a loaded machine only widens the gaps.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_notification_listener_reconnect_backs_off_during_an_outage() {
    crate::init_tracing();
    let (url, client_url, queue) = queue_without_a_listener("listener_backoff").await;
    assert!(pgqueue::__test_support::set_listener_reconnect_delays(
        &queue,
        Duration::from_millis(50),
        Duration::from_millis(500),
    ));

    // Subscribing starts the listener, whose every failed attempt re-sends on the health watch.
    let mut health = pgqueue::__test_support::listener_health(&queue);
    let started = tokio::time::Instant::now();
    let mut failures = Vec::new();
    while failures.len() < 4 {
        tokio::time::timeout(Duration::from_secs(30), health.changed())
            .await
            .expect("listener health stalled during the outage")
            .expect("listener dropped its health channel");
        if health.borrow_and_update().is_some() {
            failures.push(started.elapsed());
        }
    }
    // Doubling from 50ms puts 50+100+200 = 350ms between failure 1 and failure 4 vs 150ms for a fixed cadence.
    let spread = failures[3] - failures[0];
    assert!(
        spread >= Duration::from_millis(300),
        "four reconnect failures within {spread:?} imply a fixed retry cadence"
    );

    // Ending the outage must heal the listener within one capped delay.
    crate::grant_connect(&url, &client_url).await;
    tokio::time::timeout(Duration::from_secs(15), async {
        while health.borrow_and_update().is_some() {
            health.changed().await.expect("listener dropped its health channel");
        }
    })
    .await
    .expect("the listener never reconnected after the outage ended");
}

/// A TCP relay to the test database whose open connections can all be silenced at once: from then on they pass no bytes
/// either way while both of their sockets stay open, which is how a connection a NAT or load balancer dropped for
/// idleness looks to each end. Connections opened after that are relayed normally — unless the relay has been told to
/// refuse them, closing each at its first message, or to stall them, holding each open without ever passing it on. The
/// open ones can also be cut instead, which closes both of their sockets.
pub(crate) struct SilenceableRelay {
    /// Pair of `(generation, ending)` so every ending mode travels atomically with the generation that triggered it.
    generation: tokio::sync::watch::Sender<(u64, u8)>,
    accepted: Arc<AtomicUsize>,
    /// Whether a new connection is relayed, refused, stalled immediately, or stalled when it sends some statement.
    accepting: Arc<std::sync::atomic::AtomicU8>,
    /// What [`STALL_STATEMENT`] stalls a connection for sending, until one has been.
    stalling: Arc<Mutex<Option<Stall>>>,
    has_stalled: Arc<std::sync::atomic::AtomicBool>,
    /// Whether the server has sent the `"refused"` from which on a [`SLOW_LINK`] is slow.
    slow_active: Arc<std::sync::atomic::AtomicBool>,
}

#[derive(Clone, Copy)]
struct Stall {
    statement: &'static str,
    /// Pass on `statement`, and stall at this one after it.
    then: Option<&'static str>,
}

const RELAY: u8 = 0;
const REFUSE: u8 = 1;
const STALL: u8 = 2;
const STALL_LISTEN: u8 = 3;
const STALL_EVERY_LISTEN: u8 = 4;
const STALL_STATEMENT: u8 = 5;
const SLOW_LINK: u8 = 6;

const SILENCE: u8 = 0;
const CLOSE: u8 = 1;
const LOSE_SERVER: u8 = 2;

impl SilenceableRelay {
    /// A relay to the server of `pool`, and the options that connect to the same database through it.
    pub(crate) async fn start(pool: &PgPool) -> (Self, sqlx::postgres::PgConnectOptions) {
        let options = pool.connect_options();
        let upstream = (options.get_host().to_string(), options.get_port());
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let (generation, silenced) = tokio::sync::watch::channel((0_u64, SILENCE));
        let accepting = Arc::new(std::sync::atomic::AtomicU8::new(RELAY));
        let accept = Arc::clone(&accepting);
        let accepted = Arc::new(AtomicUsize::new(0));
        let connections = Arc::clone(&accepted);
        let stalling = Arc::new(Mutex::new(None::<Stall>));
        let stall = Arc::clone(&stalling);
        let has_stalled = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let stalled = Arc::clone(&has_stalled);
        let slow_active = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let slow_flag = Arc::clone(&slow_active);
        tokio::spawn(async move {
            while let Ok((client, _)) = listener.accept().await {
                connections.fetch_add(1, Ordering::SeqCst);
                let mode = accept.load(Ordering::SeqCst);
                match mode {
                    REFUSE => {
                        // Closed before the client's first message is read, it would report one of several errors.
                        tokio::spawn(async move {
                            let mut client = client;
                            let _ = tokio::io::AsyncReadExt::read(&mut client, &mut [0; 1024]).await;
                        });
                        continue;
                    }
                    STALL => {
                        tokio::spawn(async move {
                            let _client = client;
                            std::future::pending::<()>().await;
                        });
                        continue;
                    }
                    // Only the next connection: the listener's replacement must be able to subscribe normally.
                    STALL_LISTEN => accept.store(RELAY, Ordering::SeqCst),
                    _ => {}
                }
                let mut silenced = silenced.clone();
                let opened_in = silenced.borrow_and_update().0;
                let upstream = upstream.clone();
                let stall = Arc::clone(&stall);
                let has_stalled = Arc::clone(&stalled);
                let slow_in = Arc::clone(&slow_flag);
                let slow_out = Arc::clone(&slow_flag);
                tokio::spawn(async move {
                    let Ok(server) = tokio::net::TcpStream::connect((upstream.0.as_str(), upstream.1)).await else {
                        return;
                    };
                    let (mut client_read, mut client_write) = client.into_split();
                    let (mut server_read, mut server_write) = server.into_split();
                    let relay = async {
                        tokio::join!(
                            async {
                                // A client that hangs up has to hang up on the server too. Left half open while it was
                                // logging in, a session outlived its test and held up dropping the database for the
                                // minute PostgreSQL gives a login.
                                use tokio::io::{AsyncReadExt, AsyncWriteExt};
                                let mut buffer = [0; 4096];
                                if mode == SLOW_LINK {
                                    loop {
                                        let read = client_read.read(&mut buffer).await?;
                                        if read == 0 {
                                            return server_write.shutdown().await;
                                        }
                                        if slow_in.load(Ordering::SeqCst) {
                                            tokio::time::sleep(Duration::from_micros(2 * read as u64)).await;
                                        }
                                        server_write.write_all(&buffer[..read]).await?;
                                    }
                                }
                                let stalled = *stall.lock().unwrap();
                                let (mut statement, mut then) = match (mode, stalled) {
                                    (STALL_LISTEN | STALL_EVERY_LISTEN, _) => ("LISTEN ", None),
                                    (STALL_STATEMENT, Some(stall)) => (stall.statement, stall.then),
                                    _ => {
                                        tokio::io::copy(&mut client_read, &mut server_write).await?;
                                        return server_write.shutdown().await;
                                    }
                                };
                                let is_stalled = || mode != STALL_STATEMENT || stall.lock().unwrap().take().is_some();
                                // Keep enough bytes across reads to recognize the
                                // statement, then leave both sockets open without forwarding it or answering it.
                                let mut tail = Vec::new();
                                let mut is_next = false;
                                loop {
                                    let read = client_read.read(&mut buffer).await?;
                                    if read == 0 {
                                        return server_write.shutdown().await;
                                    }
                                    tail.extend_from_slice(&buffer[..read]);
                                    if tail.windows(statement.len()).any(|bytes| bytes == statement.as_bytes())
                                        && (is_next || is_stalled())
                                    {
                                        let Some(next) = then.take() else {
                                            has_stalled.store(true, Ordering::SeqCst);
                                            std::future::pending().await
                                        };
                                        is_next = true;
                                        statement = next;
                                        tail.clear();
                                    }
                                    tail.drain(..tail.len().saturating_sub(statement.len() - 1));
                                    server_write.write_all(&buffer[..read]).await?;
                                }
                            },
                            async {
                                use tokio::io::{AsyncReadExt, AsyncWriteExt};
                                if mode != SLOW_LINK {
                                    tokio::io::copy(&mut server_read, &mut client_write).await?;
                                    return client_write.shutdown().await;
                                }
                                const TRIGGER: &[u8] = b"refused";
                                let mut buffer = [0; 4096];
                                let mut tail = Vec::new();
                                loop {
                                    let read = server_read.read(&mut buffer).await?;
                                    if read == 0 {
                                        return client_write.shutdown().await;
                                    }
                                    if slow_out.load(Ordering::SeqCst) {
                                        tokio::time::sleep(Duration::from_micros(2 * read as u64)).await;
                                    } else {
                                        tail.extend_from_slice(&buffer[..read]);
                                        if tail.windows(TRIGGER.len()).any(|bytes| bytes == TRIGGER) {
                                            slow_out.store(true, Ordering::SeqCst);
                                            tail.clear();
                                        } else {
                                            tail.drain(..tail.len().saturating_sub(TRIGGER.len() - 1));
                                        }
                                    }
                                    client_write.write_all(&buffer[..read]).await?;
                                }
                            },
                        )
                    };
                    tokio::select! {
                        // In this order, or an answer that is ready when the test silences the relay can still pass.
                        biased;
                        ended = async {
                            silenced.wait_for(|(current, _)| *current > opened_in).await.ok().map(|state| state.1)
                        } => {
                            if let Some(mode) = ended {
                                match mode {
                                    // Owned by this task, the four halves stay open — no FIN, no RST — while it lives:
                                    // until the test lets go of the relay or explicitly cuts/loses them.
                                    SILENCE => {
                                        let follow_up = async {
                                            loop {
                                                if silenced.changed().await.is_err() {
                                                    return None;
                                                }
                                                let next = silenced.borrow_and_update().1;
                                                if next != SILENCE {
                                                    return Some(next);
                                                }
                                            }
                                        };
                                        if follow_up.await == Some(LOSE_SERVER) {
                                            let fields = b"SFATAL\0C08P01\0Mserver conn crashed?\0\0";
                                            let length = (fields.len() as u32 + 4).to_be_bytes();
                                            let message = [&b"E"[..], &length, fields].concat();
                                            let _ =
                                                tokio::io::AsyncWriteExt::write_all(&mut client_write, &message).await;
                                        }
                                    }
                                    LOSE_SERVER => {
                                        let fields = b"SFATAL\0C08P01\0Mserver conn crashed?\0\0";
                                        let length = (fields.len() as u32 + 4).to_be_bytes();
                                        let message = [&b"E"[..], &length, fields].concat();
                                        let _ = tokio::io::AsyncWriteExt::write_all(&mut client_write, &message).await;
                                    }
                                    _ => {}
                                }
                            }
                        }
                        _ = relay => {}
                    }
                });
            }
        });
        // Unencrypted, or the relay could not tell one statement from another.
        let relayed_options = options
            .as_ref()
            .clone()
            .host("127.0.0.1")
            .port(address.port())
            .ssl_mode(sqlx::postgres::PgSslMode::Disable);
        (Self { generation, accepting, accepted, stalling, has_stalled, slow_active }, relayed_options)
    }

    fn end_open_connections(&self, ending: u8) {
        self.generation.send_modify(|(generation, mode)| {
            *generation += 1;
            *mode = ending;
        });
    }

    pub(crate) fn silence_open_connections(&self) {
        self.end_open_connections(SILENCE);
    }

    /// Closes the open connections, as a server that failed over does.
    pub(crate) fn cut_open_connections(&self) {
        self.end_open_connections(CLOSE);
    }

    /// Ends the open connections as PgBouncer does when it loses the server's: with an error of its own.
    pub(crate) fn lose_server(&self) {
        self.end_open_connections(LOSE_SERVER);
    }

    /// Closes every connection opened from now on at its first message, leaving the open ones relayed.
    pub(crate) fn refuse_new_connections(&self) {
        self.accepting.store(REFUSE, Ordering::SeqCst);
    }

    /// Relays every connection opened from now on again.
    pub(crate) fn relay_new_connections(&self) {
        self.accepting.store(RELAY, Ordering::SeqCst);
    }

    /// How many connections have been opened to the relay, whatever became of them.
    pub(crate) fn opened_connections(&self) -> usize {
        self.accepted.load(Ordering::SeqCst)
    }

    /// Accepts every connection opened from now on and never passes it on, leaving the open ones relayed.
    fn stall_new_connections(&self) {
        self.accepting.store(STALL, Ordering::SeqCst);
    }

    /// Passes on what either side sends at no more than half a megabyte a second once the server returns `"refused"`.
    fn slow_down_after_refusal(&self) {
        self.accepting.store(SLOW_LINK, Ordering::SeqCst);
    }

    fn has_slowed_down(&self) -> bool {
        self.slow_active.load(Ordering::SeqCst)
    }

    fn stall_next_subscription(&self) {
        self.accepting.store(STALL_LISTEN, Ordering::SeqCst);
    }

    /// Stalls whichever of the connections opened from now on sends `statement` first.
    pub(crate) fn stall_statement(&self, statement: &'static str) {
        self.stall(Stall { statement, then: None });
    }

    fn stall(&self, stall: Stall) {
        *self.stalling.lock().unwrap() = Some(stall);
        self.has_stalled.store(false, Ordering::SeqCst);
        self.accepting.store(STALL_STATEMENT, Ordering::SeqCst);
    }

    pub(crate) fn has_stalled_the_statement(&self) -> bool {
        self.has_stalled.load(Ordering::SeqCst)
    }
}

async fn assert_recovery_replaces_a_silent_connection(pool: &PgPool, refund: bool) {
    let (queue_name, app_name) =
        if refund { ("recovery_refund", "silent-recovery-refund") } else { ("recovery_drop", "silent-recovery-drop") };
    let control = TestDb::with(pool_with_max(pool, 1).await, |b| b.name(queue_name)).await;
    let (relay, options) = SilenceableRelay::start(pool).await;
    let options = options.application_name(app_name);
    let relayed = sqlx::postgres::PgPoolOptions::new().max_connections(1).connect_with(options).await.unwrap();
    let queue = Queue::builder("postgres://unused").name(queue_name).pool(relayed).connect().await.unwrap();
    pgqueue::__test_support::set_io_timeout(&queue, Duration::from_millis(300));
    let worker_id = Uuid::now_v7();
    let consumer = queue.consumer(worker_id);
    consumer.heartbeat(json!({}), None, Duration::from_secs(60)).await.unwrap();
    let id = queue
        .enqueue_raw(crate::with_config("silent-recovery", |config| config.max_attempts = 2))
        .await
        .unwrap()
        .job_id();
    let (claimed, attempt) = if refund {
        (queue.dequeue(1, worker_id).await.unwrap().remove(0), None)
    } else {
        let attempt = consumer.dequeue(1).await.unwrap().remove(0);
        (attempt.job().clone(), Some(attempt))
    };
    let holding = hold_row_lock(pool, id).await;
    if refund {
        pgqueue::__test_support::drop_armed_dequeue_claim_guard(
            &queue,
            worker_id,
            &[(claimed.id, claimed.attempts, claimed.started_at)],
        );
    } else {
        drop(attempt);
    }
    wait_until(Duration::from_secs(15), Duration::from_millis(10), "recovery never reached the held job", || async {
        sqlx::query_scalar::<_, i64>(
            "SELECT count(*) FROM pg_stat_activity
                 WHERE datname = current_database() AND application_name = $1
                   AND wait_event_type = 'Lock' AND query LIKE '%WITH requeued AS (%'",
        )
        .bind(app_name)
        .fetch_one(control.queue.pool())
        .await
        .unwrap()
            > 0
    })
    .await;
    // Stall after BEGIN has succeeded, so SQLx would ordinarily return the connection through its rollback/ping
    // cleanup. Kill the backend after silencing the relay: its locks disappear, but the client cannot hear its exit.
    relay.silence_open_connections();
    tokio::time::sleep(Duration::from_millis(50)).await;
    sqlx::query(
        "SELECT pg_terminate_backend(pid) FROM pg_stat_activity
         WHERE datname = current_database() AND application_name = $1",
    )
    .bind(app_name)
    .execute(pool)
    .await
    .unwrap();
    holding.rollback().await.unwrap();
    wait_until(Duration::from_secs(20), Duration::from_millis(20), "recovery stayed on the silent connection", || {
        let control = &control;
        async move { control.queue.fetch_job(id).await.unwrap().is_some_and(|row| row.status == JobStatus::Queued) }
    })
    .await;
    let recovered = control.queue.fetch_job(id).await.unwrap().unwrap();
    assert_eq!(recovered.attempts, 1);
    assert_eq!(recovered.max_attempts, if refund { 3 } else { 2 });
    assert_eq!(recovered.refunds, i32::from(refund));
    assert_eq!(recovered.worker_id, None);
    assert!(
        sqlx::query_scalar::<_, bool>("SELECT expires_at > clock_timestamp() FROM pgqueue.workers WHERE id = $1")
            .bind(worker_id)
            .fetch_one(pool)
            .await
            .unwrap(),
        "recovery must finish while the worker's lease is still live"
    );
    assert!(relay.accepted.load(Ordering::SeqCst) >= 2, "the one-slot pool must replace its silent connection");
    tokio::time::timeout(Duration::from_secs(2), queue.pool().close()).await.unwrap();
}

#[sqlx::test(migrations = "./migrations")]
async fn test_claim_and_attempt_recovery_replace_a_silent_connection(pool: PgPool) {
    tokio::join!(
        assert_recovery_replaces_a_silent_connection(&pool, false),
        assert_recovery_replaces_a_silent_connection(&pool, true),
    );
}

#[sqlx::test(migrations = "./migrations")]
async fn test_dropped_attempt_recovery_releases_the_pool_while_a_job_is_locked(pool: PgPool) {
    let control = TestDb::new(pool.clone()).await;
    let queue = TestDb::new(pool_with_max(&pool, 1).await).await.queue;
    queue.enqueue_raw(crate::with_config("locked-recovery", |config| config.max_attempts = 2)).await.unwrap();
    let consumer = leased_consumer(&queue, Uuid::now_v7()).await;
    let attempt = consumer.dequeue(1).await.unwrap().remove(0);
    let id = attempt.job().id;
    let holding = hold_row_lock(&pool, id).await;
    drop(attempt);
    wait_for_lock_waiter(&control, "%WITH requeued AS (%", "recovery never reached the held job").await;
    let acquired = tokio::time::timeout(Duration::from_secs(2), queue.pool().acquire()).await;
    holding.rollback().await.unwrap();
    let connection = acquired.expect("a recovery lock wait monopolized the shared pool").unwrap();
    drop(connection);
    wait_until(Duration::from_secs(10), Duration::from_millis(20), "recovery did not retry the released job", || {
        let control = &control;
        async move { control.queue.fetch_job(id).await.unwrap().is_some_and(|row| row.status == JobStatus::Queued) }
    })
    .await;
}

#[sqlx::test(migrations = "./migrations")]
async fn test_deferred_claim_recovery_does_not_wait_for_a_release_ping(pool: PgPool) {
    let control = TestDb::new(pool_with_max(&pool, 1).await).await;
    let (relay, options) = SilenceableRelay::start(&pool).await;
    let armed = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let release_armed = Arc::clone(&armed);
    let generation = relay.generation.clone();
    let relayed = sqlx::postgres::PgPoolOptions::new()
        .max_connections(1)
        .after_release(move |_, _| {
            let armed = Arc::clone(&release_armed);
            let generation = generation.clone();
            Box::pin(async move {
                if armed.swap(false, Ordering::SeqCst) {
                    generation.send_modify(|(value, mode)| {
                        *value += 1;
                        *mode = SILENCE;
                    });
                    tokio::time::sleep(Duration::from_millis(50)).await;
                }
                Ok(true)
            })
        })
        .connect_with(options)
        .await
        .unwrap();
    let queue = Queue::builder("postgres://unused").pool(relayed).connect().await.unwrap();
    let worker_id = Uuid::now_v7();
    let consumer = leased_consumer(&queue, worker_id).await;
    queue.enqueue_raw(crate::with_config("deferred-recovery", |config| config.max_attempts = 2)).await.unwrap();
    queue.enqueue_raw(crate::with_config("partial-recovery", |config| config.max_attempts = 2)).await.unwrap();
    let claims = queue.dequeue(2, worker_id).await.unwrap();
    let (claimed, sibling) = (&claims[0], &claims[1]);
    let row_holder = hold_row_lock(&pool, claimed.id).await;
    let key = pgqueue::__test_support::claim_resolution_lock_key(&control.database);
    let mut holding = pool.begin().await.unwrap();
    sqlx::query("SELECT pg_advisory_xact_lock_shared($1, hashtext($2))")
        .bind(key)
        .bind(worker_id.to_string())
        .execute(&mut *holding)
        .await
        .unwrap();
    pgqueue::__test_support::drop_armed_dequeue_claim_guard(
        &queue,
        worker_id,
        &[
            (claimed.id, claimed.attempts, claimed.started_at),
            (sibling.id, sibling.attempts, sibling.started_at),
        ],
    );
    wait_for_advisory_waiter(&control.pool, key, "recovery never waited on the in-flight claim").await;
    // If a deferred pass returns its connection, silence it in the release hook before SQLx's unbounded ping.
    // Closing the deferred connection skips that hook and opens a replacement on the next pass.
    let before_deferred = relay.accepted.load(Ordering::SeqCst);
    armed.store(true, Ordering::SeqCst);
    wait_until(
        Duration::from_secs(10),
        Duration::from_millis(10),
        "deferred pass did not open a replacement connection",
        || async { !armed.load(Ordering::SeqCst) || relay.accepted.load(Ordering::SeqCst) > before_deferred },
    )
    .await;
    assert!(armed.load(Ordering::SeqCst), "a deferred pass returned its connection for a ping");
    holding.rollback().await.unwrap();
    wait_until(Duration::from_secs(10), Duration::from_millis(20), "sibling did not recover", || {
        let control = &control;
        async move {
            control.queue.fetch_job(sibling.id).await.unwrap().is_some_and(|row| row.status == JobStatus::Queued)
        }
    })
    .await;
    // A partial commit still leaves the locked claim pending. Keep the release trap armed until
    // another pass starts, so even a late return of the partial pass's connection is detected.
    let accepted = relay.accepted.load(Ordering::SeqCst);
    wait_until(Duration::from_secs(10), Duration::from_millis(20), "partial recovery lost its pool slot", || async {
        !armed.load(Ordering::SeqCst) || relay.accepted.load(Ordering::SeqCst) > accepted
    })
    .await;
    assert!(armed.swap(false, Ordering::SeqCst), "a partial pass returned its connection for a ping");
    row_holder.rollback().await.unwrap();
    wait_until(Duration::from_secs(10), Duration::from_millis(20), "deferred recovery lost its pool slot", || {
        let control = &control;
        async move {
            control.queue.fetch_job(claimed.id).await.unwrap().is_some_and(|row| row.status == JobStatus::Queued)
        }
    })
    .await;
    assert!(relay.accepted.load(Ordering::SeqCst) > 1, "a deferred pass must retire its connection");
    drop(consumer);
    queue.pool().close().await;
}

#[sqlx::test(migrations = "./migrations")]
async fn test_repeated_listener_subscription_stalls_bound_open_connections(pool: PgPool) {
    let (relay, queue) = relayed_queue(&pool, 1).await;
    assert!(
        pgqueue::__test_support::set_listener_probe(&queue, Duration::from_millis(50), Duration::from_millis(150),)
    );
    assert!(pgqueue::__test_support::set_listener_reconnect_delays(
        &queue,
        Duration::from_millis(50),
        Duration::from_millis(150),
    ));
    let baseline = relay.accepted.load(Ordering::SeqCst);
    relay.accepting.store(STALL_EVERY_LISTEN, Ordering::SeqCst);
    let mut health = pgqueue::__test_support::listener_health(&queue);
    for _ in 0..2 {
        tokio::time::timeout(Duration::from_secs(10), health.changed()).await.unwrap().unwrap();
        assert!(health.borrow_and_update().is_some());
    }
    // Both cleanup operations are now stuck. Further retries must wait for capacity, rather than opening new pools.
    tokio::time::sleep(Duration::from_millis(600)).await;
    let opened = relay.accepted.load(Ordering::SeqCst) - baseline;
    queue.counts().await.unwrap();
    drop(queue);
    assert_eq!(opened, 2, "repeated subscription timeouts leaked additional listener connections");
}

/// The first subscription wakes fetchers that polled before it, and the listener replaces both a session stalled during
/// `LISTEN` and an established session that stopped answering.
#[sqlx::test(migrations = "./migrations")]
async fn test_notification_listener_wakes_and_replaces_stalled_or_silent_sessions(pool: PgPool) {
    let silent_case = async {
        let (relay, queue) = relayed_queue_named(&pool, 2, "silent_session").await;
        assert!(pgqueue::__test_support::set_listener_probe(
            &queue,
            Duration::from_millis(50),
            Duration::from_millis(150),
        ));
        assert!(pgqueue::__test_support::set_listener_reconnect_delays(
            &queue,
            Duration::from_millis(50),
            Duration::from_millis(200),
        ));
        let mut wakeups = pgqueue::__test_support::listener_wakeups(&queue);
        let mut health = pgqueue::__test_support::listener_health(&queue);
        // Receiving the initial wakeup proves both that the first subscription wakes idle fetchers and that this
        // listener is subscribed before the relay is silenced.
        tokio::time::timeout(Duration::from_secs(5), wakeups.recv())
            .await
            .expect("the first subscription woke nobody")
            .unwrap();

        relay.silence_open_connections();
        tokio::time::timeout(Duration::from_secs(10), async {
            while health.borrow_and_update().is_none() {
                health.changed().await.expect("listener dropped its health channel");
            }
        })
        .await
        .expect("a session that stopped answering was still reported as subscribed");

        tokio::time::timeout(Duration::from_secs(15), async {
            while health.borrow_and_update().is_some() {
                health.changed().await.expect("listener dropped its health channel");
            }
        })
        .await
        .expect("the listener never replaced the silent session");
        let mut wakeups = pgqueue::__test_support::listener_wakeups(&queue);
        sqlx::query("SELECT pg_notify($1, 'enqueue')")
            .bind(pgqueue::__test_support::notify_channel(queue.name()))
            .execute(&pool)
            .await
            .unwrap();
        tokio::time::timeout(Duration::from_secs(5), wakeups.recv())
            .await
            .expect("no wakeup reached the replacement session")
            .unwrap();
        drop(queue);
    };

    let stalled_case = async {
        let (relay, queue) = relayed_queue_named(&pool, 1, "stalled_sub").await;
        assert!(pgqueue::__test_support::set_listener_probe(
            &queue,
            Duration::from_millis(50),
            Duration::from_millis(150),
        ));
        assert!(pgqueue::__test_support::set_listener_reconnect_delays(
            &queue,
            Duration::from_millis(50),
            Duration::from_millis(200),
        ));
        relay.stall_next_subscription();
        let mut health = pgqueue::__test_support::listener_health(&queue);
        tokio::time::timeout(Duration::from_secs(5), async {
            while health.borrow_and_update().is_none() {
                health.changed().await.unwrap();
            }
        })
        .await
        .expect("a stalled LISTEN never reported a subscription failure");
        tokio::time::timeout(Duration::from_secs(5), async {
            while health.borrow_and_update().is_some() {
                health.changed().await.unwrap();
            }
        })
        .await
        .expect("the listener never replaced the stalled subscription");
        let mut wakeups = pgqueue::__test_support::listener_wakeups(&queue);
        sqlx::query("SELECT pg_notify($1, 'enqueue')")
            .bind(pgqueue::__test_support::notify_channel(queue.name()))
            .execute(&pool)
            .await
            .unwrap();
        tokio::time::timeout(Duration::from_secs(5), wakeups.recv()).await.unwrap().unwrap();
        drop(queue);
    };

    tokio::join!(silent_case, stalled_case);
}

/// The backend pid holding the single-key advisory lock `key` in the database
/// `pool` is connected to — the queue's current sweep leader, if any.
async fn sweep_leader_pid(pool: &PgPool, key: i64) -> Option<i32> {
    let class_id = i64::from((key as u64 >> 32) as u32);
    let object_id = i64::from(key as u64 as u32);
    sqlx::query_scalar::<_, i32>(
        "SELECT pid FROM pg_locks
         WHERE locktype = 'advisory' AND granted AND objsubid = 1
           AND classid::bigint = $1 AND objid::bigint = $2
           AND database = (SELECT oid FROM pg_database WHERE datname = current_database())",
    )
    .bind(class_id)
    .bind(object_id)
    .fetch_optional(pool)
    .await
    .expect("inspect sweep leadership lock")
}

/// Sweep leadership is revalidated by a liveness probe on the dedicated
/// leadership connection, not by sweep progress — and the two can diverge: a
/// firewall or NAT change that blocks new flows leaves established sessions
/// working, so the leader's *pooled* connections (which sweep passes run on)
/// die while the leadership connection answers every probe. Retaining the lock
/// then stops cluster-wide stuck-job recovery and expired-row purging silently,
/// because every peer's `pg_try_advisory_lock` reports the ordinary
/// `leader: false`. A leader whose passes keep failing must release the lock so
/// a healthy peer can take over.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_sweep_leadership_fails_over_when_the_leader_cannot_sweep() {
    crate::init_tracing();
    let url = crate::fresh_database("sweep_failover").await;
    Queue::connect(&url).await.unwrap();
    let admin = PgPool::connect(&url).await.unwrap();

    // Worker A runs as a dedicated role so its right to open *new* connections
    // can be withdrawn while everyone else's stays. A short acquire timeout
    // bounds how long each doomed pass waits on the refused pool.
    let client_url = crate::limited_role_url(&url, -1).await;
    let role = crate::role_of(&client_url);
    let pool_a = sqlx::postgres::PgPoolOptions::new()
        .min_connections(3)
        .max_connections(3)
        .acquire_timeout(Duration::from_secs(1))
        .connect(&client_url)
        .await
        .unwrap();
    let queue_a = Queue::builder(&client_url).pool(pool_a).sweep_grace(crate::MIN_SWEEP_GRACE).connect().await.unwrap();

    let shutdown_a = CancellationToken::new();
    let worker_a = Worker::builder(queue_a.clone())
        .register_job(repro_noop)
        .timers(WorkerTimers { sweep: Duration::from_millis(100), ..test_timers() })
        .build()
        .unwrap();
    let health_a = worker_a.health();
    let run_a = tokio::spawn(worker_a.run_until(shutdown_a.clone()));

    let (_, db_name) = url.rsplit_once('/').unwrap();
    let key = pgqueue::__test_support::sweep_lock_key(db_name, queue_a.name());
    let leader_pid = wait_for_some(
        Duration::from_secs(30),
        Duration::from_millis(20),
        "worker A never took sweep leadership",
        || async { sweep_leader_pid(&admin, key).await },
    )
    .await;

    // The outage: new flows are refused while established sessions survive.
    // Killing every backend of A's role *except* the leadership session leaves
    // exactly the claimed shape — the liveness probe keeps succeeding on the
    // leadership connection while every sweep pass fails, because the pool it
    // sweeps through can neither reuse its dead connections nor open new ones.
    crate::revoke_connect(&url, &client_url).await;
    wait_until(
        Duration::from_secs(10),
        Duration::from_millis(50),
        "worker A's pooled connections were never terminated",
        || async {
            sqlx::query(
                "SELECT pg_terminate_backend(pid) FROM pg_stat_activity
                 WHERE datname = current_database() AND usename = $1 AND pid <> $2",
            )
            .bind(role)
            .bind(leader_pid)
            .execute(&admin)
            .await
            .unwrap();
            sqlx::query_scalar::<_, i64>(
                "SELECT count(*) FROM pg_stat_activity
                 WHERE datname = current_database() AND usename = $1 AND pid <> $2",
            )
            .bind(role)
            .bind(leader_pid)
            .fetch_one(&admin)
            .await
            .unwrap()
                == 0
        },
    )
    .await;

    // Work only a sweep can recover: a running attempt whose worker vanished.
    let queue_b = Queue::builder(&url).sweep_grace(crate::MIN_SWEEP_GRACE).connect().await.unwrap();
    let id = queue_b.enqueue(repro_noop::job(()).max_attempts(1)).await.unwrap().job_id();
    let claimed = queue_b.dequeue(1, Uuid::now_v7()).await.unwrap();
    assert_eq!(claimed.len(), 1, "the stuck job was not claimed");
    sqlx::query(
        "UPDATE pgqueue.jobs
         SET started_at = now() - interval '1 hour', touched_at = now() - interval '1 hour'
         WHERE id = $1",
    )
    .bind(id)
    .execute(&admin)
    .await
    .unwrap();

    // A's passes are failing — and it still holds the lock, exactly the state
    // that used to persist for as long as the leadership connection lived.
    wait_until(
        Duration::from_secs(30),
        Duration::from_millis(50),
        "worker A's sweep passes never started failing",
        || async { health_a.snapshot().failures.iter().any(|failure| failure.component == WorkerComponent::Sweeper) },
    )
    .await;

    let shutdown_b = CancellationToken::new();
    let worker_b = Worker::builder(queue_b.clone())
        .register_job(repro_noop)
        .timers(WorkerTimers { sweep: Duration::from_millis(100), ..test_timers() })
        .build()
        .unwrap();
    let run_b = tokio::spawn(worker_b.run_until(shutdown_b.clone()));

    // The failing leader must surrender the lock, and the healthy worker must
    // pick it up: a new backend holds leadership and the stuck job is swept.
    wait_until(
        Duration::from_secs(60),
        Duration::from_millis(50),
        "sweep leadership never failed over to the healthy worker",
        || async { sweep_leader_pid(&admin, key).await.is_some_and(|pid| pid != leader_pid) },
    )
    .await;
    wait_until(
        Duration::from_secs(60),
        Duration::from_millis(50),
        "the new leader never recovered the stuck job",
        || async { queue_b.fetch_job(id).await.unwrap().is_some_and(|row| row.status.is_terminal()) },
    )
    .await;

    shutdown_b.cancel();
    shutdown_a.cancel();
    // Asserted, not discarded: a worker that ended in `Err` — a background loop
    // that panicked, a shutdown step that timed out — would otherwise pass this
    // test silently.
    assert!(
        matches!(crate::join_worker(run_b, Duration::from_secs(30)).await, Some(Ok(()))),
        "the worker did not shut down cleanly"
    );
    // Worker A's shutdown wants connections its role is deliberately refused, so
    // its `Err` is not what this test asserts — but a panic or a hang is.
    assert!(crate::join_worker(run_a, Duration::from_secs(30)).await.is_some(), "worker A did not return a result");
}

/// Zero `shutdown_grace` still closes an idle worker's intake durably, cancelling during the startup heartbeat retires
/// a lease that commits afterwards, and retirement stays bounded when the backend is wedged.
#[sqlx::test(migrations = "./migrations")]
async fn test_startup_lease_retirement_and_zero_shutdown_grace(pool: PgPool) {
    let db = TestDb::with(pool_with_max(&pool, 8).await, |builder| builder.sweep_grace(Duration::from_secs(60))).await;

    // 1. A zero shutdown grace must still durably close an idle worker's intake.
    let zero_worker = pgqueue::__test_support::worker_shutdown_timeouts(
        test_worker(db.queue.clone()).register_job(repro_noop).shutdown_grace(Duration::ZERO),
        WorkerShutdownTimeouts { shutdown_step: Duration::from_secs(10), ..WorkerShutdownTimeouts::default() },
    )
    .build()
    .unwrap();
    let zero_id = zero_worker.id();
    let token = CancellationToken::new();
    let run = tokio::spawn(zero_worker.run_until(token.clone()));
    wait_until(Duration::from_secs(30), Duration::from_millis(5), "worker never registered its lease", || async {
        sqlx::query_scalar::<_, bool>("SELECT accepting FROM pgqueue.workers WHERE id = $1")
            .bind(zero_id)
            .fetch_optional(db.queue.pool())
            .await
            .unwrap()
            == Some(true)
    })
    .await;
    token.cancel();
    tokio::time::timeout(Duration::from_secs(30), run).await.expect("worker run did not return").unwrap().unwrap();
    let accepting = sqlx::query_scalar::<_, bool>("SELECT accepting FROM pgqueue.workers WHERE id = $1")
        .bind(zero_id)
        .fetch_optional(db.queue.pool())
        .await
        .unwrap();
    assert_eq!(accepting, Some(false), "a zero shutdown grace must not skip the durable intake close");

    // 2. Cancelling while the startup heartbeat INSERT is executing retires the lease once it commits.
    let gate = park_worker_heartbeats(&db).await;
    let shutdown = CancellationToken::new();
    let worker = Worker::builder(db.queue.clone())
        .register_job(repro_noop)
        .timers(test_timers())
        .poll_interval(Duration::from_millis(50))
        .build()
        .unwrap();
    let worker_id = worker.id();
    let run = tokio::spawn(worker.run_until(shutdown.clone()));
    wait_for_lock_waiter(&db, "%INSERT INTO pgqueue.workers%", "the startup heartbeat never reached the gated INSERT")
        .await;
    shutdown.cancel();
    gate.rollback().await.unwrap();
    tokio::time::timeout(Duration::from_secs(30), run).await.expect("worker run did not return").unwrap().unwrap();
    let live: Option<bool> =
        sqlx::query_scalar("SELECT accepting AND expires_at > now() FROM pgqueue.workers WHERE id = $1")
            .bind(worker_id)
            .fetch_optional(&pool)
            .await
            .unwrap();
    assert_ne!(live, Some(true), "run_until returned Ok(()) while its committed lease stayed live and accepting");

    // 3. When the backend stays wedged, startup lease retirement returns within `shutdown_step`.
    let gate = hold_gate(db.queue.pool(), 919, &db.database).await;
    let shutdown = CancellationToken::new();
    let wedged_worker = pgqueue::__test_support::worker_shutdown_timeouts(
        Worker::builder(db.queue.clone())
            .register_job(repro_noop)
            .timers(test_timers())
            .poll_interval(Duration::from_millis(50)),
        WorkerShutdownTimeouts { shutdown_step: Duration::from_millis(200), ..WorkerShutdownTimeouts::default() },
    )
    .build()
    .unwrap();
    let run = tokio::spawn(wedged_worker.run_until(shutdown.clone()));
    wait_for_lock_waiter(&db, "%INSERT INTO pgqueue.workers%", "the startup heartbeat never reached the gated INSERT")
        .await;
    shutdown.cancel();
    tokio::time::timeout(Duration::from_secs(10), run)
        .await
        .expect("run_until never returned while its lease retirement was wedged")
        .unwrap()
        .unwrap();
    gate.rollback().await.unwrap();
}

// ---------------------------------------------------------------------------
// A heartbeat that recreates a purged lease must not reopen intake
// ---------------------------------------------------------------------------

#[pgqueue::job(name = "repro_drain", max_attempts = 1)]
async fn repro_drain(_: (), state: JobState<HandlerGate>) -> anyhow::Result<()> {
    state.0.park().await;
    Ok(())
}

/// A worker that stalls past its lease TTL has its row deleted by the sweep
/// leader's `purge_worker_leases`. Its next heartbeat therefore inserts rather
/// than updates — and `stop_worker_intake` left nothing behind for the insert
/// to inherit, so a lease created during the shutdown drain has to start
/// closed on its own.
///
/// Getting this wrong is not cosmetic. `accepting` is read by the two claim
/// paths — the dequeue statement and its underfilled-batch probe — so a worker
/// that republishes itself as accepting keeps claiming jobs it has already
/// promised to stop taking, and then has to abandon them at the end of its
/// drain. (Sweeper suppression comes from the lease being *live*, which this
/// heartbeat preserves by design: it is what protects the attempt still
/// draining.)
#[sqlx::test(migrations = "./migrations")]
async fn test_shutting_down_worker_recreates_a_purged_lease_closed(pool: PgPool) {
    // A liveness grace, unlike the suite's usual zero: deleting the lease below
    // is also what makes the attempt still draining look abandoned, and with no
    // grace this worker's own sweeper raced the heartbeat for it — when the
    // sweep won, the attempt was aborted, the drain ended, and the worker
    // stopped heartbeating the very lease under test.
    let db = TestDb::with(pool_with_max(&pool, 10).await, |builder| builder.sweep_grace(Duration::from_secs(30))).await;
    let gate = HandlerGate::default();
    db.queue.enqueue(repro_drain::job(())).await.unwrap();

    let shutdown = CancellationToken::new();
    let worker = Worker::builder(db.queue.clone())
        .register_job(repro_drain)
        .state(gate.clone())
        .timers(test_timers())
        .poll_interval(Duration::from_millis(50))
        .shutdown_grace(Duration::from_secs(20))
        .build()
        .unwrap();
    let worker_id = worker.id();
    let run = tokio::spawn(worker.run_until(shutdown.clone()));

    // An attempt is in flight, so the drain — and with it the heartbeat that
    // keeps the lease alive — has to stay open.
    gate.started().await;
    shutdown.cancel();
    wait_for_worker_intake_closed(&db, worker_id).await;

    // What the sweep leader does to a lease that outlived its TTL.
    sqlx::query("DELETE FROM pgqueue.workers WHERE id = $1").bind(worker_id).execute(&pool).await.unwrap();

    let accepting = wait_for_some(
        Duration::from_secs(10),
        Duration::from_millis(10),
        "the draining worker never recreated its purged lease",
        || async {
            sqlx::query("SELECT accepting FROM pgqueue.workers WHERE id = $1")
                .bind(worker_id)
                .fetch_optional(&pool)
                .await
                .unwrap()
                .map(|row| row.get::<bool, _>("accepting"))
        },
    )
    .await;
    // The invariant under test, asserted on the recreated row itself.
    assert!(!accepting, "a shutting-down worker must not recreate its lease as accepting");

    // Liveness is the other half — it is what keeps the sweeper off the attempt
    // still draining — but it is a property of the heartbeat, not of that one
    // read: the lease lives for three heartbeat intervals, so a single
    // observation can land in a window a stalled heartbeat has not refreshed
    // yet. Poll for it rather than requiring the read above to have caught it.
    wait_until(
        Duration::from_secs(10),
        Duration::from_millis(10),
        "the draining worker never kept its recreated lease live",
        || async {
            sqlx::query_scalar::<_, bool>("SELECT expires_at > now() FROM pgqueue.workers WHERE id = $1")
                .bind(worker_id)
                .fetch_optional(&pool)
                .await
                .unwrap()
                .unwrap_or(false)
        },
    )
    .await;

    gate.release();
    tokio::time::timeout(Duration::from_secs(30), run)
        .await
        .expect("worker did not finish its drain")
        .unwrap()
        .unwrap();

    let live: bool = sqlx::query_scalar(
        "SELECT EXISTS (
             SELECT 1 FROM pgqueue.workers
             WHERE id = $1 AND accepting AND expires_at > now()
         )",
    )
    .bind(worker_id)
    .fetch_one(&pool)
    .await
    .unwrap();
    assert!(!live, "the retired lease must not be live and accepting");
}

// ---------------------------------------------------------------------------
// Shutdown while a sweep is in flight
// ---------------------------------------------------------------------------

/// A sweep pass issues several statements against the shared pool and can
/// outlast the shutdown budget on a loaded database. Without a cancellation
/// point inside the pass, an ordinary graceful shutdown that lands mid-sweep
/// reports a timer-shutdown failure and the process exits non-zero.
#[sqlx::test(migrations = "./migrations")]
async fn test_shutdown_succeeds_when_a_sweep_is_in_flight(pool: PgPool) {
    let worker_pool = pool_with_max(&pool, 12).await;
    let db = TestDb::with(pool.clone(), |builder| builder.pool(worker_pool)).await;

    let owner = Uuid::now_v7();
    let handle = db.queue.enqueue_raw(new_job("stuck", |_| {})).await.unwrap();
    let claimed = db.queue.dequeue(1, owner).await.unwrap();
    assert_eq!(claimed.len(), 1);
    backdate_job_liveness(&db, handle.job_id()).await;

    install_statement_gate(
        &pool,
        "repro_sweep_gate",
        4242,
        "UPDATE",
        "NEW.status = 'aborting' AND OLD.status = 'running'",
    )
    .await;
    let gate = hold_gate(&pool, 4242, &db.database).await;

    let shutdown = CancellationToken::new();
    let worker = Worker::builder(db.queue.clone())
        .register_job(repro_noop)
        .timers(WorkerTimers { sweep: Duration::from_millis(100), ..test_timers() })
        .poll_interval(Duration::from_millis(50))
        .shutdown_grace(Duration::from_secs(2))
        .build()
        .unwrap();
    let run = tokio::spawn(worker.run_until(shutdown.clone()));

    // Phase one's mark, matched on the CTE that opens it: `pg_stat_activity.query` keeps only the first kilobyte, and
    // the statement's `SET` lies past it.
    wait_for_lock_waiter(&db, "%WITH markable AS (%", "the sweeper never reached the gated statement").await;

    shutdown.cancel();
    tokio::time::timeout(Duration::from_secs(20), run)
        .await
        .expect("shutdown never returned")
        .unwrap()
        .expect("a shutdown landing mid-sweep is still a clean shutdown");

    gate.rollback().await.unwrap();
}

// ---------------------------------------------------------------------------
// Raw protocol probes, statement counts (`pg_stat_statements`), and retry events
// ---------------------------------------------------------------------------

/// Verifies the worker availability probe count, locked-row probe reporting, single-statement finish of a swept
/// attempt, and `retry scheduled` reporting the spent attempt rather than raw claim count.
#[sqlx::test(migrations = "./migrations")]
async fn test_raw_protocol_statement_counts_probes_and_attempt_events(pool: PgPool) {
    let db = TestDb::new(pool.clone()).await;
    let mut stats = Stats::new(&db.database).await;

    // 1. Worker dequeue runs the availability probe once when underfilled.
    let worker_id = Uuid::now_v7();
    db.queue.write_worker_info(worker_id, json!({}), None, Duration::from_secs(30)).await.unwrap();
    let probes = stats.since_now(DEQUEUE_PROBE).await;
    pgqueue::__test_support::dequeue_worker(&db.queue, 4, worker_id).await.unwrap();
    assert_eq!(stats.delta(&probes).await, 1);

    // 2. The probe reports ready work held under a row lock, and reports false once claimed and drained.
    let probe_q = db.another_queue(|b| b.name("probe_locked")).await;
    probe_q.enqueue_raw(new_job("held", |_| {})).await.unwrap();
    let probe_worker = Uuid::now_v7();
    probe_q.write_worker_info(probe_worker, json!({}), None, Duration::from_secs(30)).await.unwrap();
    let mut holder = pool.begin().await.unwrap();
    sqlx::query("SELECT id FROM pgqueue.jobs WHERE queue = $1 FOR UPDATE")
        .bind(probe_q.name())
        .fetch_all(&mut *holder)
        .await
        .unwrap();
    assert!(
        pgqueue::__test_support::dequeue_worker_probe(&probe_q, 8, probe_worker).await.unwrap(),
        "a ready row held by another transaction is still work"
    );
    holder.rollback().await.unwrap();
    assert_eq!(pgqueue::__test_support::dequeue_worker(&probe_q, 8, probe_worker).await.unwrap().len(), 1);
    assert!(
        !pgqueue::__test_support::dequeue_worker_probe(&probe_q, 8, probe_worker).await.unwrap(),
        "a drained queue has no ready work behind an underfilled batch"
    );

    // 3. Finishing an attempt the sweeper marked `aborting` costs one round trip, a batch of its own.
    let swept_q = db.another_queue(|b| b.name("swept_finish")).await;
    let owner = Uuid::now_v7();
    swept_q.write_worker_info(owner, json!({}), None, Duration::from_secs(30)).await.unwrap();
    let handle = swept_q.enqueue_raw(new_job("swept", |_| {})).await.unwrap();
    let job = swept_q.dequeue(1, owner).await.unwrap().remove(0);
    backdate_job_liveness(&db, handle.job_id()).await;
    swept_q.sweeper().sweep().await.unwrap();
    let status: String = sqlx::query_scalar("SELECT status::text FROM pgqueue.jobs WHERE id = $1")
        .bind(handle.job_id())
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(status, "aborting", "the sweeper did not mark the attempt");
    let batches = stats.since_now("SELECT id, attempts, status FROM pgqueue.finish_batch(%").await;
    let finishes = stats.since_now(FINISH_STATEMENT).await;
    assert!(
        swept_q.finish(&job, JobStatus::Complete, Some(json!("ok")), None).await.unwrap(),
        "the owner must still be able to finish an attempt the sweeper marked"
    );
    assert_eq!((stats.delta(&batches).await, stats.delta(&finishes).await), (1, 0));

    // 4. `retry scheduled` reports the spent attempt (excluding shutdown refunds) alongside the claim number.
    let retry_q = db.another_queue(|b| b.name("retry_event")).await;
    retry_q
        .enqueue_raw(crate::with_config("refunded_then_failed", |config| config.max_attempts = 2))
        .await
        .unwrap()
        .unwrap();
    let claimed = retry_q.dequeue(1, Uuid::now_v7()).await.unwrap();
    assert!(retry_q.requeue_shutdown(&claimed[0], "cancelled").await.unwrap());
    let claimed = retry_q.dequeue(1, Uuid::now_v7()).await.unwrap();
    let job = &claimed[0];
    assert_eq!((job.attempts, job.refunds, job.max_attempts), (2, 1, 3), "one refunded claim, then the one that fails");
    let (recorded, guard) = RecordedAttempts::start();
    assert!(retry_q.retry(job, "boom").await.unwrap());
    drop(guard);
    assert_eq!(
        recorded.events("retry scheduled"),
        [(Some(1), Some(2))],
        "the event must name the attempt the backoff counted, and the claim it retried"
    );
}

// ---------------------------------------------------------------------------
// Stuck-job predicate inlining, lease liveness, grace, and recovery backoff
// ---------------------------------------------------------------------------

/// Verifies `pgqueue.job_is_stuck` plan inlining, dead-owner recovery for timed and untimed attempts, live-lease
/// protection, recently-lapsed-lease grace retention, and per-row retry delay preservation on swept requeue.
#[sqlx::test(migrations = "./migrations")]
async fn test_stuck_job_predicate_and_recovery_respect_lease_and_backoff(pool: PgPool) {
    let db = TestDb::new(pool.clone()).await;

    // 1. `job_is_stuck` must inline into the scan plan rather than staying an opaque per-row function call.
    let plan = sqlx::query_scalar::<_, String>(
        "EXPLAIN (COSTS OFF)
         SELECT j.id
         FROM pgqueue.jobs AS j
         LEFT JOIN pgqueue.workers AS lease
             ON lease.id = j.worker_id AND lease.queue = j.queue
         WHERE j.queue = $1
           AND j.status IN ('running', 'aborting')
           AND pgqueue.job_is_stuck(j, $2, lease.expires_at)",
    )
    .bind(db.queue.name())
    .bind(30_000_i64)
    .fetch_all(&pool)
    .await
    .unwrap()
    .join("\n");
    assert!(!plan.contains("job_is_stuck"), "the stuck predicate must inline into the scan: {plan}");
    assert!(
        plan.contains("timeout_ms") && plan.contains("expires_at"),
        "the inlined plan must carry both recovery triggers: {plan}"
    );

    // 2. A dead worker lease recovers both timed and untimed attempts without dropping dedupe keys.
    let dead_q = db.another_queue(|b| b.name("dead_owner")).await;
    for (name, timeout) in [
        ("timed", Some(Duration::from_secs(3600))),
        ("untimed", None),
    ] {
        dead_q
            .enqueue_raw(new_job(name, |job| {
                job.config.timeout = timeout;
                job.config.max_attempts = 2;
                job.dedupe_key = Some(name.to_string());
            }))
            .await
            .unwrap();
    }
    let owner = Uuid::now_v7();
    dead_q.write_worker_info(owner, json!({}), None, Duration::from_secs(30)).await.unwrap();
    assert_eq!(dead_q.dequeue(2, owner).await.unwrap().len(), 2);
    sqlx::query("DELETE FROM pgqueue.workers WHERE id = $1").bind(owner).execute(&pool).await.unwrap();

    let stuck: Vec<(String, bool)> = sqlx::query(
        "SELECT j.name, pgqueue.job_is_stuck(j, 0, lease.expires_at) AS stuck
         FROM pgqueue.jobs j
         LEFT JOIN pgqueue.workers lease
             ON lease.id = j.worker_id AND lease.queue = j.queue
         WHERE j.queue = $1 ORDER BY j.name",
    )
    .bind(dead_q.name())
    .fetch_all(&pool)
    .await
    .unwrap()
    .into_iter()
    .map(|row| (row.get("name"), row.get("stuck")))
    .collect();
    assert_eq!(
        stuck,
        vec![("timed".to_string(), true), ("untimed".to_string(), true)],
        "a provably dead owner must make an attempt recoverable with or without a timeout"
    );
    dead_q.sweeper().sweep().await.unwrap();
    let statuses: Vec<(String, String)> =
        sqlx::query("SELECT name, status::text AS status FROM pgqueue.jobs WHERE queue = $1 ORDER BY name")
            .bind(dead_q.name())
            .fetch_all(&pool)
            .await
            .unwrap()
            .into_iter()
            .map(|row| (row.get("name"), row.get("status")))
            .collect();
    assert_eq!(
        statuses,
        vec![
            ("timed".to_string(), "queued".to_string()),
            ("untimed".to_string(), "queued".to_string())
        ]
    );
    assert!(
        dead_q
            .enqueue_raw(new_job("timed", |job| job.dedupe_key = Some("timed".to_string())))
            .await
            .unwrap()
            .is_deduplicated(),
        "the recovered row is queued again, so it legitimately still dedupes"
    );

    // 3. A live worker lease protects an in-flight attempt past the liveness grace when its timeout has not elapsed.
    let live_q = db.another_queue(|b| b.name("live_owner")).await;
    let live_handle = live_q
        .enqueue_raw(new_job("live_owner", |job| job.config.timeout = Some(Duration::from_secs(86_400))))
        .await
        .unwrap();
    let live_owner = Uuid::now_v7();
    live_q.write_worker_info(live_owner, json!({}), None, Duration::from_secs(30)).await.unwrap();
    assert_eq!(live_q.dequeue(1, live_owner).await.unwrap().len(), 1);
    backdate_job_liveness(&db, live_handle.job_id()).await;
    let stuck: bool = sqlx::query_scalar(
        "SELECT pgqueue.job_is_stuck(j, 0, lease.expires_at)
         FROM pgqueue.jobs j
         LEFT JOIN pgqueue.workers lease
             ON lease.id = j.worker_id AND lease.queue = j.queue
         WHERE j.id = $1",
    )
    .bind(live_handle.job_id())
    .fetch_one(&pool)
    .await
    .unwrap();
    assert!(!stuck, "a live lease still protects an in-flight attempt from recovery");
    live_q.sweeper().sweep().await.unwrap();
    let status: String = sqlx::query_scalar("SELECT status::text FROM pgqueue.jobs WHERE id = $1")
        .bind(live_handle.job_id())
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(status, "running");

    // 4. Dead-owner grace runs from `expires_at`, and expired leases stay retained for that grace before purging.
    let grace_q = db.another_queue(|b| b.name("lapsed_grace").sweep_grace(Duration::from_secs(30))).await;
    let grace_handle = grace_q
        .enqueue_raw(new_job("stalled_heartbeat", |job| job.config.timeout = Some(Duration::from_secs(3600))))
        .await
        .unwrap();
    let stalled_owner = Uuid::now_v7();
    grace_q.write_worker_info(stalled_owner, json!({}), None, Duration::from_secs(30)).await.unwrap();
    assert_eq!(grace_q.dequeue(1, stalled_owner).await.unwrap().len(), 1);
    backdate_job_liveness(&db, grace_handle.job_id()).await;
    expire_worker(&db, stalled_owner).await;
    let is_stuck = |grace_ms: i64| {
        let pool = pool.clone();
        let id = grace_handle.job_id();
        async move {
            sqlx::query_scalar::<_, bool>(
                "SELECT pgqueue.job_is_stuck(j, $2, lease.expires_at)
                 FROM pgqueue.jobs j
                 LEFT JOIN pgqueue.workers lease
                     ON lease.id = j.worker_id AND lease.queue = j.queue
                 WHERE j.id = $1",
            )
            .bind(id)
            .bind(grace_ms)
            .fetch_one(&pool)
            .await
            .unwrap()
        }
    };
    let lease_exists = |owner: Uuid| {
        let pool = pool.clone();
        async move {
            sqlx::query_scalar::<_, bool>("SELECT EXISTS (SELECT 1 FROM pgqueue.workers WHERE id = $1)")
                .bind(owner)
                .fetch_one(&pool)
                .await
                .unwrap()
        }
    };
    assert!(!is_stuck(30_000).await, "a lease that lapsed a second ago still covers the attempt it leased");
    let mut sweeper = grace_q.sweeper();
    assert!(sweeper.sweep().await.unwrap().cancelling.is_empty());
    assert!(lease_exists(stalled_owner).await, "expired leases stay retained for the sweep grace");
    let status: String = sqlx::query_scalar("SELECT status::text FROM pgqueue.jobs WHERE id = $1")
        .bind(grace_handle.job_id())
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(status, "running");

    sqlx::query("UPDATE pgqueue.workers SET expires_at = now() - interval '1 minute' WHERE id = $1")
        .bind(stalled_owner)
        .execute(&pool)
        .await
        .unwrap();
    assert!(is_stuck(30_000).await);
    assert_eq!(sweeper.sweep().await.unwrap().cancelling, vec![grace_handle.job_id()]);
    assert!(!lease_exists(stalled_owner).await, "the lapsed lease is purged too");
    sweeper.release().await;

    // 5. A swept attempt is requeued behind its configured retry delay.
    let delay_q = db.another_queue(|b| b.name("delayed_sweep")).await;
    let delay_handle = delay_q
        .enqueue_raw(crate::with_config("delayed_sweep", |config| {
            config.max_attempts = 3;
            config.retry_delay = Duration::from_secs(600);
        }))
        .await
        .unwrap();
    let delay_owner = Uuid::now_v7();
    delay_q.write_worker_info(delay_owner, json!({}), None, Duration::from_secs(30)).await.unwrap();
    assert_eq!(delay_q.dequeue(1, delay_owner).await.unwrap().len(), 1);
    backdate_job_liveness(&db, delay_handle.job_id()).await;
    expire_worker(&db, delay_owner).await;
    let mut delay_sweeper = delay_q.sweeper();
    let report = delay_sweeper.sweep().await.unwrap();
    assert_eq!(report.cancelling, vec![delay_handle.job_id()]);
    assert_eq!(report.swept, vec![delay_handle.job_id()]);
    delay_sweeper.release().await;
    let row = delay_q.fetch_job(delay_handle.job_id()).await.unwrap().expect("the swept job row");
    assert_eq!(row.status, JobStatus::Queued);
    assert!(
        row.scheduled_at > jiff::Timestamp::now() + jiff::SignedDuration::from_secs(300),
        "a recovered attempt must wait out its retry delay: scheduled_at {}",
        row.scheduled_at
    );
}

// ---------------------------------------------------------------------------
// Transient finalization failure triggers and unstorable job handlers
// ---------------------------------------------------------------------------

#[pgqueue::job(name = "repro_drain_result", max_attempts = 1)]
async fn repro_drain_result(_: (), state: JobState<HandlerGate>) -> anyhow::Result<i64> {
    state.0.park().await;
    Ok(42)
}

/// Installs a `BEFORE UPDATE` trigger that fails the first two attempts to move a row out of `running` so both
/// `finish_batch` and the immediate single-row fallback fail, exercising `finalize`'s retry loop.
async fn fail_first_finalization(pool: &PgPool) {
    sqlx::raw_sql(
        r#"
        CREATE SEQUENCE pgqueue.repro_finalization_failures;
        CREATE FUNCTION pgqueue.repro_fail_first_finalization() RETURNS trigger
        LANGUAGE plpgsql AS $$
        BEGIN
            IF nextval('pgqueue.repro_finalization_failures') <= 2 THEN
                RAISE EXCEPTION 'injected transient finalization failure';
            END IF;
            RETURN NEW;
        END
        $$;
        CREATE TRIGGER repro_fail_first_finalization
        BEFORE UPDATE ON pgqueue.jobs
        FOR EACH ROW
        WHEN (OLD.status = 'running' AND NEW.status IS DISTINCT FROM OLD.status)
        EXECUTE FUNCTION pgqueue.repro_fail_first_finalization();
        "#,
    )
    .execute(pool)
    .await
    .expect("install transient finalization failure");
}

/// As [`fail_first_finalization`], but persistently: no attempt can record its outcome until the trigger
/// `repro_always_fail_finalization` is dropped.
async fn fail_every_finalization(queue: &Queue) {
    sqlx::raw_sql(
        r#"
        CREATE FUNCTION pgqueue.repro_always_fail_finalization() RETURNS trigger
        LANGUAGE plpgsql AS $$
        BEGIN
            RAISE EXCEPTION 'injected persistent finalization failure';
        END
        $$;
        CREATE TRIGGER repro_always_fail_finalization
        BEFORE UPDATE ON pgqueue.jobs
        FOR EACH ROW
        WHEN (OLD.status = 'running' AND NEW.status IS DISTINCT FROM OLD.status)
        EXECUTE FUNCTION pgqueue.repro_always_fail_finalization();
        "#,
    )
    .execute(queue.pool())
    .await
    .expect("install persistent finalization failure");
}

#[pgqueue::job(name = "repro_nul_result", max_attempts = 3, retry_delay_ms = 0)]
async fn repro_nul_result(_: ()) -> anyhow::Result<String> {
    Ok("bad\u{0}value".to_string())
}

#[pgqueue::job(name = "repro_nul_error", max_attempts = 1)]
async fn repro_nul_error(_: ()) -> anyhow::Result<()> {
    anyhow::bail!("bad\u{0}message")
}

#[pgqueue::job(max_attempts = 3, timeout_ms = 0)]
async fn arbitrary_number(number: String) -> anyhow::Result<Value> {
    Ok(serde_json::from_str(&number)?)
}

#[pgqueue::job(name = "repro_nul_job_error", max_attempts = 1)]
async fn repro_nul_job_error(_: ()) -> Result<(), JobError> {
    Err(JobError { kind: JobErrorKind::Failed, message: "bad\u{0}input".to_string() })
}

#[pgqueue::job(name = "repro_deep_result", max_attempts = 3, retry_delay_ms = 0)]
async fn repro_deep_result(_: ()) -> anyhow::Result<Value> {
    Ok(crate::nested_json(128))
}

// ---------------------------------------------------------------------------
// A cancelled sweep must not strand the sweep-leadership advisory lock
// ---------------------------------------------------------------------------

/// Sweep leadership is a *session*-scoped `pg_try_advisory_lock`, so the lock
/// outlives the statement that took it. Cancelling the acquisition between the
/// server granting the lock and the client storing the connection handed a
/// locked connection back to the pool: sqlx resets nothing on release, so the
/// lock sat on an idle pooled connection with nothing left holding a handle to
/// it — `release` and `Drop` both saw `None`. Sweeping then stopped **cluster
/// wide** and silently, because a refused sweeper reports the ordinary
/// `leader: false`. `sweep_loop` drops exactly this future on every worker
/// shutdown, and the first tick fires immediately at startup.
#[sqlx::test(migrations = "./migrations")]
async fn test_cancelled_sweep_acquisition_leaves_no_stranded_leadership_lock(pool: PgPool) {
    let db = TestDb::new(pool.clone()).await;
    let key = pgqueue::__test_support::sweep_lock_key(&db.database, db.queue.name());
    // Its own pool: another worker process in the cluster, which is what a
    // stranded lock locks out until sqlx reaps the connection holding it.
    let elsewhere = Queue::builder("postgres://unused").pool(pool_with_max(&pool, 2).await).connect().await.unwrap();

    for attempt in 1..=3 {
        let mut sweeper = db.queue.sweeper();
        {
            let mut sweep = Box::pin(sweeper.sweep());
            // One poll at a time, with the task's own waker, stopping the moment
            // the server reports the lock granted: the answer is then in flight
            // and the future has not seen it — the exact window a `select!` on a
            // cancellation token drops the future in.
            let mut granted = false;
            for _ in 0..200 {
                let progress =
                    std::future::poll_fn(|context| std::task::Poll::Ready(Future::poll(sweep.as_mut(), context))).await;
                assert!(
                    progress.is_pending(),
                    "attempt {attempt}: the sweep finished before its lock could be cancelled"
                );
                if sweep_leader_pid(&pool, key).await.is_some() {
                    granted = true;
                    break;
                }
            }
            assert!(granted, "attempt {attempt}: the sweep never took its leadership lock");
        }
        drop(sweeper);

        wait_until(
            Duration::from_secs(5),
            Duration::from_millis(20),
            &format!("attempt {attempt}: a cancelled acquisition stranded its advisory lock"),
            || async { sweep_leader_pid(&pool, key).await.is_none() },
        )
        .await;

        let mut replacement = elsewhere.sweeper();
        assert!(
            replacement.sweep().await.unwrap().leader,
            "attempt {attempt}: another process was refused leadership by a stranded lock"
        );
        replacement.release().await;
    }
}

// ---------------------------------------------------------------------------
// A superseded attempt must be cancelled and release its processor slot
// ---------------------------------------------------------------------------

/// Never reads its cancellation token and has no timeout, so nothing but the
/// abort loop can end it. Each tick stands in for an externally visible side
/// effect the attempt is no longer entitled to produce.
#[pgqueue::job(max_attempts = 3, timeout_ms = 0)]
async fn repro_superseded(_: (), probe: JobState<HandlerTickProbe>) -> anyhow::Result<()> {
    probe.0.started.notify_one();
    loop {
        tokio::time::sleep(Duration::from_millis(20)).await;
        probe.0.ticks.fetch_add(1, Ordering::SeqCst);
    }
}

/// Runs only once the superseded attempt has given its processor slot back.
#[pgqueue::job(max_attempts = 1)]
async fn repro_after_supersede(_: ()) -> anyhow::Result<()> {
    Ok(())
}

/// Recovery hands a stuck attempt to another worker by requeueing the row and
/// letting the next dequeue claim it with `attempts + 1` under a new owner. The
/// original handler keeps running: its row is neither `aborting` (the new
/// attempt is `running`) nor gone, so the abort poll used to have nothing to
/// match on, and the attempt held its processor slot for as long as it lived —
/// forever, with the timeout disabled.
#[sqlx::test(migrations = "./migrations")]
async fn test_superseded_attempt_is_cancelled_and_releases_its_processor_slot(pool: PgPool) {
    let db = TestDb::new(pool.clone()).await;
    let id = db.queue.enqueue(repro_superseded::job(())).await.unwrap().job_id();
    let probe = HandlerTickProbe::default();
    let worker = Worker::builder(db.queue.clone())
        .timers(test_timers())
        .poll_interval(Duration::from_millis(50))
        .concurrency(1)
        // Long enough that an attempt waiting out the cooperative grace would
        // still be ticking when this test's deadline passes: the row already
        // belongs to another attempt, so there is nothing left to clean up.
        .abort_grace(Duration::from_secs(60))
        .shutdown_grace(Duration::from_secs(5))
        .register_job(repro_superseded)
        .register_job(repro_after_supersede)
        .state(probe.clone())
        .build()
        .unwrap();
    let shutdown = CancellationToken::new();
    let run = tokio::spawn(worker.run_until(shutdown.clone()));
    tokio::time::timeout(Duration::from_secs(10), probe.started.notified()).await.expect("handler did not start");

    // The new owner is a live worker: without a lease of its own the sweeper
    // would treat the re-claimed row as abandoned, which is a different story.
    let thief = Uuid::now_v7();
    let _thief_lease = leased_consumer(&db.queue, thief).await;
    assert_eq!(
        sqlx::query(
            "UPDATE pgqueue.jobs
             SET attempts = attempts + 1, worker_id = $2,
                 started_at = now(), touched_at = now()
             WHERE id = $1 AND status = 'running'"
        )
        .bind(id)
        .bind(thief)
        .execute(db.queue.pool())
        .await
        .unwrap()
        .rows_affected(),
        1,
        "the row was not running when the re-claim was simulated"
    );

    wait_for_ticks_to_stop(
        || probe.ticks.load(Ordering::SeqCst),
        "the superseded handler kept running after its row was re-claimed",
    )
    .await;

    // The row is the new attempt's; a cancelled predecessor must not write it.
    let row = db.queue.fetch_job(id).await.unwrap().expect("job row");
    assert_eq!(row.status, JobStatus::Running);
    assert_eq!(row.attempts, 2);
    assert_eq!(row.worker_id, Some(thief));

    // The slot is the point: with one processor, nothing else runs until the
    // superseded attempt lets go of it.
    let next = db.queue.enqueue(repro_after_supersede::job(())).await.unwrap().job_id();
    wait_until(Duration::from_secs(10), Duration::from_millis(25), "the processor slot was never released", || async {
        db.queue.fetch_job(next).await.unwrap().is_some_and(|row| row.status == JobStatus::Complete)
    })
    .await;

    stop_run(&shutdown, run).await;
}

// ---------------------------------------------------------------------------
// The sweeper's own requeue must end the attempt it takes the row from
// ---------------------------------------------------------------------------

/// Tick counters per attempt number, so a job that is briefly in flight twice
/// at once can be asked *which* of its attempts is still producing side
/// effects. Indexed by attempt; `max_attempts` bounds the index.
#[derive(Clone)]
struct AttemptTicks(Arc<[AtomicUsize; 4]>);

impl AttemptTicks {
    fn new() -> Self {
        Self(Arc::new(std::array::from_fn(|_| AtomicUsize::new(0))))
    }

    fn count(&self, attempt: u32) -> usize {
        self.0[attempt as usize].load(Ordering::SeqCst)
    }

    /// Whether `attempt` produced a side effect during `window`.
    async fn advanced(&self, attempt: u32, window: Duration) -> bool {
        let before = self.count(attempt);
        tokio::time::sleep(window).await;
        self.count(attempt) > before
    }
}

/// Ticks under its own attempt number forever: no timeout and no cancellation
/// check, so nothing but the abort loop can end it, and each tick stands in for
/// an externally visible side effect that attempt is no longer entitled to
/// produce.
#[pgqueue::job(max_attempts = 3, timeout_ms = 0)]
async fn repro_sweep_requeued(_: (), ticks: JobState<AttemptTicks>, ctx: JobContext) -> anyhow::Result<()> {
    loop {
        ticks.0.0[ctx.attempt() as usize].fetch_add(1, Ordering::SeqCst);
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

/// Builds the worker both tests below drive by hand: it sweeps and heartbeats
/// only when they say so, and polls for aborts on a long enough interval that
/// the whole recovery lands between two polls.
fn requeue_worker(db: &TestDb, ticks: &AttemptTicks, concurrency: usize) -> Worker {
    Worker::builder(db.queue.clone())
        .timers(WorkerTimers {
            // Polls once at startup and then well after the ~10ms recovery below: a poll landing inside the `aborting`
            // window would cancel the attempt for a reason these tests are not about.
            abort: Duration::from_secs(3),
            // Recovery and the lease are driven by hand here.
            sweep: Duration::from_secs(3_600),
            worker_info: Duration::from_secs(3_600),
            ..test_timers()
        })
        .poll_interval(Duration::from_millis(50))
        .concurrency(concurrency)
        // Long enough that an attempt waiting out a cooperative grace would
        // still be ticking at the end of these tests: a row that is no longer
        // this attempt's leaves it nothing to clean up, so it gets none.
        .abort_grace(Duration::from_secs(60))
        .shutdown_grace(Duration::from_millis(50))
        .register_job(repro_sweep_requeued)
        .state(ticks.clone())
        .build()
        .unwrap()
}

/// Parks every lease write the worker makes until the returned transaction
/// ends, so a lease these tests expire stays expired for the sweep that has to
/// see it lapsed.
///
/// A heartbeat is an `INSERT ... ON CONFLICT`, and `BEFORE INSERT` fires before
/// the conflict is resolved, so a parked heartbeat holds no row lock: the
/// tests' own updates of that row run straight past it.
async fn park_worker_heartbeats(db: &TestDb) -> sqlx::Transaction<'static, sqlx::Postgres> {
    sqlx::raw_sql(
        "CREATE FUNCTION pgqueue.repro_park_heartbeat() RETURNS trigger
         LANGUAGE plpgsql AS $$
         BEGIN
             PERFORM pg_advisory_xact_lock(919, hashtext(current_database()));
             RETURN NEW;
         END $$;
         CREATE TRIGGER repro_park_heartbeat
         BEFORE INSERT ON pgqueue.workers
         FOR EACH ROW EXECUTE FUNCTION pgqueue.repro_park_heartbeat();",
    )
    .execute(db.queue.pool())
    .await
    .expect("install the heartbeat park");
    hold_gate(db.queue.pool(), 919, &db.database).await
}

/// Brings a stalled worker's lease back, as its next heartbeat does — an
/// upsert, not an update: the sweep that declared the owner gone is the one
/// that purged its row, so by the time this runs there is usually nothing left
/// to update.
async fn revive_worker_lease(db: &TestDb, worker_id: Uuid) {
    sqlx::query(
        "INSERT INTO pgqueue.workers (id, queue, expires_at, heartbeat_at, accepting)
         VALUES ($1, $2, now() + interval '1 hour', now(), true)
         ON CONFLICT (id) DO UPDATE
         SET expires_at = EXCLUDED.expires_at,
             heartbeat_at = EXCLUDED.heartbeat_at,
             accepting = EXCLUDED.accepting",
    )
    .bind(worker_id)
    .bind(db.queue.name())
    .execute(db.queue.pool())
    .await
    .expect("revive worker lease");
}

/// Runs the recovery both tests below share: the owner's lease lapses and its
/// attempt passes the grace, so one pass marks the row `aborting` and requeues
/// it — all while the handler is still running.
async fn sweep_away_the_attempt(db: &TestDb, sweeper: &mut Sweeper, id: Uuid, worker_id: Uuid) {
    // A full pass, lease purge included: an owner is past the cooperative abort
    // window only once its `pgqueue.workers` row is *gone*, and that purge is
    // what removes it (`Sweeper::recover_stuck_jobs`). The worker's returning
    // heartbeat is an upsert and recreates what the purge took, which is why
    // `revive_worker_lease` is one too.
    expire_worker(db, worker_id).await;
    backdate_job_liveness(db, id).await;
    let report = sweeper.sweep().await.unwrap();
    assert_eq!(report.cancelling, vec![id], "phase one did not mark the abandoned attempt");
    assert_eq!(report.swept, vec![id], "phase two did not requeue the abandoned attempt");
}

/// Recovery's second phase requeues an abandoned attempt, and it used to leave
/// `worker_id` — like `attempts`, which it deliberately keeps — exactly as the
/// still-live owner holds it. `aborting_of` then read that row back as "still
/// running as claimed" and signalled nothing, so a worker that was only
/// *presumed* dead (a stalled heartbeat, a pool stall, a GC pause) kept running
/// the handler, kept producing side effects it was no longer entitled to, and
/// kept its processor slot — forever, with the timeout disabled.
///
/// The queued row is all the worker has to notice here: nothing has re-claimed
/// it, and with one processor nothing can until this attempt lets go.
#[sqlx::test(migrations = "./migrations")]
async fn test_sweep_requeued_attempt_is_cancelled_before_anything_reclaims_the_row(pool: PgPool) {
    let db = TestDb::new(pool.clone()).await;
    // Leadership is taken here and held for the whole test, so the worker's own
    // sweep loop cannot slip a pass between this test's two.
    let mut sweeper = db.queue.sweeper();
    assert!(sweeper.sweep().await.unwrap().leader);

    let ticks = AttemptTicks::new();
    let id = db.queue.enqueue(repro_sweep_requeued::job(())).await.unwrap().job_id();
    let worker = requeue_worker(&db, &ticks, 1);
    let worker_id = worker.id();
    let shutdown = CancellationToken::new();
    let run = tokio::spawn(worker.run_until(shutdown.clone()));
    wait_until(Duration::from_secs(10), Duration::from_millis(10), "the first attempt never started", || async {
        ticks.count(1) > 0
    })
    .await;

    let gate = park_worker_heartbeats(&db).await;
    sweep_away_the_attempt(&db, &mut sweeper, id, worker_id).await;
    let row = db.queue.fetch_job(id).await.unwrap().expect("job row");
    assert_eq!(row.status, JobStatus::Queued);
    assert_eq!(row.attempts, 1, "recovery leaves the attempt counter alone");
    assert_eq!(row.worker_id, None, "a requeued row must not still advertise the owner it was taken from");

    // The heartbeat comes back, so the worker may take work again — it just has
    // no processor free to take any with.
    gate.rollback().await.unwrap();
    revive_worker_lease(&db, worker_id).await;
    wait_for_ticks_to_stop(|| ticks.count(1), "the attempt recovery took the row from kept running").await;
    // The slot is the point: with one processor, the requeued row cannot be
    // worked at all until the displaced attempt lets go of it.
    wait_until(Duration::from_secs(30), Duration::from_millis(25), "the processor slot was never released", || async {
        ticks.count(2) > 0
    })
    .await;

    stop_run(&shutdown, run).await;
}

/// Clearing the owner is only half of it: the same worker can re-claim the very
/// row recovery took from it, as the next attempt. While in-flight attempts
/// were keyed by job id alone, that newcomer overwrote its predecessor's entry
/// and the displaced attempt was never asked about again — so it kept running,
/// two handlers deep on one job.
#[sqlx::test(migrations = "./migrations")]
async fn test_sweep_requeued_attempt_is_cancelled_when_its_own_worker_reclaims_the_row(pool: PgPool) {
    let db = TestDb::new(pool.clone()).await;
    let mut sweeper = db.queue.sweeper();
    assert!(sweeper.sweep().await.unwrap().leader);

    let ticks = AttemptTicks::new();
    let id = db.queue.enqueue(repro_sweep_requeued::job(())).await.unwrap().job_id();
    // Two processors, so the replacement attempt can start while the displaced
    // one is still holding a slot.
    let worker = requeue_worker(&db, &ticks, 2);
    let worker_id = worker.id();
    let shutdown = CancellationToken::new();
    let run = tokio::spawn(worker.run_until(shutdown.clone()));
    wait_until(Duration::from_secs(10), Duration::from_millis(10), "the first attempt never started", || async {
        ticks.count(1) > 0
    })
    .await;

    let gate = park_worker_heartbeats(&db).await;
    sweep_away_the_attempt(&db, &mut sweeper, id, worker_id).await;
    assert!(
        ticks.advanced(1, Duration::from_millis(60)).await,
        "the displaced attempt ended before its worker could re-claim the row, so \
         this run never reached the case the test is here for"
    );

    // The stalled worker's heartbeat comes back and it takes the same row as
    // attempt 2: two live attempts of one job on one worker.
    gate.rollback().await.unwrap();
    revive_worker_lease(&db, worker_id).await;
    wait_until(
        Duration::from_secs(10),
        Duration::from_millis(10),
        "the worker never re-claimed the requeued row",
        || async { ticks.count(2) > 0 },
    )
    .await;

    wait_for_ticks_to_stop(|| ticks.count(1), "the attempt recovery took the row from kept running").await;
    assert!(
        ticks.advanced(2, Duration::from_millis(100)).await,
        "the attempt that owns the row must not be cancelled with its predecessor"
    );

    // The row is attempt 2's, and its cancelled predecessor wrote nothing.
    let row = db.queue.fetch_job(id).await.unwrap().expect("job row");
    assert_eq!(row.status, JobStatus::Running);
    assert_eq!(row.attempts, 2);
    assert_eq!(row.worker_id, Some(worker_id));

    stop_run(&shutdown, run).await;
}

// ---------------------------------------------------------------------------
// Hand-written rows, and the fetch loop's own backoffs
// ---------------------------------------------------------------------------

/// `backoff` is a tagged `jsonb` this crate only ever writes from
/// `JobRetryBackoff`, but a row written by hand — or by a newer build during a
/// mixed-version rollout — can carry a tag this build has never heard of. A
/// strict decoder would fail the batch inside the claiming transaction, roll
/// the claim back, and fail identically when the next dequeue re-selected the
/// same row: one unreadable value blocking every job queued behind it, claim
/// after claim, until repaired by hand. The lenient decode claims the batch
/// and runs the poison row with the flat retry delay instead.
#[sqlx::test(migrations = "./migrations")]
async fn test_dequeue_claims_a_batch_carrying_an_unreadable_backoff(pool: PgPool) {
    let db = TestDb::new(pool.clone()).await;
    let mut healthy = Vec::new();
    for index in 0..4 {
        healthy.push(db.queue.enqueue_raw(new_job(&format!("healthy-{index}"), |_| {})).await.unwrap().job_id());
    }
    let poison = db.queue.enqueue_raw(new_job("poison", |_| {})).await.unwrap().job_id();

    // A row that predates the column's CHECK is exactly what the decoder has to
    // survive; dropping it here is what puts one on disk.
    sqlx::query("ALTER TABLE pgqueue.jobs DROP CONSTRAINT IF EXISTS jobs_backoff_check").execute(&pool).await.unwrap();
    sqlx::query(r#"UPDATE pgqueue.jobs SET backoff = '{"type":"linear"}' WHERE id = $1"#)
        .bind(poison)
        .execute(&pool)
        .await
        .unwrap();

    let consumer = leased_consumer(&db.queue, Uuid::now_v7()).await;
    let batch = consumer.dequeue(10).await.expect("one unreadable strategy must not fail the batch it rode in on");
    assert_eq!(batch.len(), 5, "every row the statement claimed must reach the caller");
    let claimed = batch
        .iter()
        .map(pgqueue::Attempt::job)
        .find(|row| row.id == poison)
        .expect("the poison row is claimed like any other");
    assert_eq!(
        claimed.backoff,
        pgqueue::JobRetryBackoff::None,
        "an unreadable strategy falls back to the flat retry delay"
    );

    // And the listing the operator would reach for to find the bad row keeps
    // working for the whole queue instead of failing outright.
    let page = db
        .queue
        .jobs_page(pgqueue::JobFilter::default())
        .await
        .expect("the listing must survive one unreadable strategy");
    assert_eq!(page.len(), 5, "the listing must still page the queue");
}

#[pgqueue::job(name = "repro_zero_timeout", max_attempts = 1)]
async fn repro_zero_timeout(_: ()) -> anyhow::Result<()> {
    tokio::time::sleep(Duration::from_millis(50)).await;
    Ok(())
}

/// `#[pgqueue::job(timeout_ms = 0)]` means "no timeout" and `JobConfig` refuses
/// a zero `Duration`, so 0 in the column is a value only a hand-written row
/// carries — and it decoded as `Some(Duration::ZERO)`, cancelling every attempt
/// before the handler could run its first statement. That is the harmful
/// reading of the two, which is the one `JobRetention::from_result_ttl_ms`
/// deliberately avoids for its own column.
#[sqlx::test(migrations = "./migrations")]
async fn test_worker_runs_an_attempt_whose_stored_timeout_is_zero(pool: PgPool) {
    // A grace the attempt cannot outlive: `pgqueue.job_is_stuck` reads the same
    // zero as `started_at + grace < now()`, so the default zero grace would
    // sweep the attempt out from under the reading actually under test.
    let db = TestDb::with(pool.clone(), |builder| builder.sweep_grace(Duration::from_secs(300))).await;
    let id = db.queue.enqueue(repro_zero_timeout::job(())).await.unwrap().job_id();

    // A row that predates the column's CHECK, as above.
    sqlx::query("ALTER TABLE pgqueue.jobs DROP CONSTRAINT IF EXISTS jobs_timeout_ms_check")
        .execute(&pool)
        .await
        .unwrap();
    sqlx::query("UPDATE pgqueue.jobs SET timeout_ms = 0 WHERE id = $1").bind(id).execute(&pool).await.unwrap();

    Worker::builder(db.queue.clone())
        .register_job(repro_zero_timeout)
        .burst(true)
        .timers(test_timers())
        .dequeue_timeout(Duration::from_millis(50))
        .run()
        .await
        .unwrap();

    let row = db.queue.fetch_job(id).await.unwrap().unwrap();
    let error = row.error.clone().unwrap_or_default();
    assert_eq!(row.status, JobStatus::Complete, "a stored zero timeout must mean unlimited, not instant: {error}");
}

#[sqlx::test(migrations = "./migrations")]
async fn test_shutdown_interrupts_the_dequeue_error_backoff(pool: PgPool) {
    let db = TestDb::new(pool.clone()).await;
    let worker = pgqueue::__test_support::worker_shutdown_timeouts(
        test_worker(db.queue.clone()).register_job(counts).state(Arc::new(AtomicU32::new(0))),
        // Far longer than a shutdown waits for the fetcher, so that one which does not cut it short fails.
        WorkerShutdownTimeouts { retry_interval: Duration::from_secs(60), ..WorkerShutdownTimeouts::default() },
    )
    .build()
    .unwrap();
    let health = worker.health();
    let shutdown = CancellationToken::new();
    let run = tokio::spawn(worker.run_until(shutdown.clone()));
    wait_until(Duration::from_secs(3), Duration::from_millis(10), "worker did not report ready health", || async {
        health.snapshot().status == WorkerHealthStatus::Ready
    })
    .await;

    // Break dequeues (and only dequeues, among the shutdown-path statements):
    // the workers table stays intact so intake close and lease writes succeed.
    sqlx::query("ALTER TABLE pgqueue.jobs RENAME TO jobs_hidden").execute(&pool).await.unwrap();

    // The fetch loop reports the dequeue failure immediately before its error
    // sleep, so health flipping to a Dequeue failure means the sleep has just
    // started.
    wait_until(Duration::from_secs(3), Duration::from_millis(5), "worker never reported a dequeue failure", || async {
        health.snapshot().failures.iter().any(|failure| failure.component == WorkerComponent::Dequeue)
    })
    .await;

    // The fetcher is now at the start of its minute-long error backoff. An
    // uncancellable backoff outlasts the few seconds a shutdown gives the
    // fetcher, and the run ends in an error, which `stop_run` refuses; racing
    // it against `stop` ends it immediately.
    stop_run(&shutdown, run).await;
}

/// The worker-level half of the claim's liveness. A prefix of held rows longer
/// than the registry-filtered claim's unlocked window used to starve everything
/// behind it, and a *burst* worker turned that into a false success: it retried,
/// processed nothing, and returned as though the queue had drained, leaving
/// every row queued. This asserts the contract the fetch loop actually promises
/// — work it can see, it takes.
#[sqlx::test(migrations = "./migrations")]
async fn test_a_burst_worker_drains_behind_a_locked_prefix(pool: PgPool) {
    let control = TestDb::new(pool_with_max(&pool, 4).await).await;
    let db = TestDb::new(pool_with_max(&pool, 4).await).await;
    for _ in 0..40 {
        db.queue.enqueue(counts::job(())).await.unwrap().unwrap();
    }

    // Hold the first 33 rows in the claim order: one more than the window, so
    // only the fallback walk can reach past them.
    let mut lock = control.queue.pool().begin().await.unwrap();
    let held = sqlx::query_scalar::<_, Uuid>(
        "SELECT id FROM pgqueue.jobs
         WHERE queue = $1 AND status = 'queued'
         ORDER BY priority, scheduled_at, id LIMIT 33 FOR UPDATE",
    )
    .bind(db.queue.name())
    .fetch_all(&mut *lock)
    .await
    .unwrap();
    assert_eq!(held.len(), 33);

    let counter = Arc::new(AtomicU32::new(0));
    let worker = test_worker(db.queue.clone())
        .register_job(counts)
        .state(counter.clone())
        .concurrency(1)
        .burst(true)
        .dequeue_timeout(Duration::from_millis(300))
        .build()
        .unwrap();
    tokio::time::timeout(Duration::from_secs(30), worker.run_until(CancellationToken::new()))
        .await
        .expect("burst worker did not finish")
        .unwrap();

    // The seven rows nobody holds must have run, not been reported as drained.
    assert_eq!(counter.load(Ordering::SeqCst), 7, "the burst reported a drain it had not achieved");
    lock.rollback().await.unwrap();
}

/// A claim that takes only rows whose stored JSON cannot be read fails them in its transaction and returns nothing,
/// which the fetch loop read as lock contention: it backed off, and a burst concluded a drain with readable jobs still
/// queued behind the unreadable ones. Every such claim is progress, so the burst keeps fetching and runs them. Enough
/// rows that working through them on the contention backoff outlasts the burst's patience.
#[sqlx::test(migrations = "./migrations")]
async fn test_a_burst_worker_runs_the_jobs_queued_behind_unreadable_rows(pool: PgPool) {
    let db = TestDb::new(pool.clone()).await;
    let nested = format!("{}1{}", "[".repeat(200), "]".repeat(200));
    sqlx::query(
        "INSERT INTO pgqueue.jobs (queue, name, payload, priority)
         SELECT $1, 'counts', $2::jsonb, -1 FROM generate_series(1, 40)",
    )
    .bind(db.queue.name())
    .bind(&nested)
    .execute(&pool)
    .await
    .unwrap();
    for _ in 0..5 {
        db.queue.enqueue(counts::job(())).await.unwrap().unwrap();
    }

    let counter = Arc::new(AtomicU32::new(0));
    let worker = test_worker(db.queue.clone())
        .register_job(counts)
        .state(counter.clone())
        .concurrency(2)
        .burst(true)
        .dequeue_timeout(Duration::from_millis(400))
        .max_burst_jobs(5)
        .build()
        .unwrap();
    let worker_id = worker.id();
    tokio::time::timeout(Duration::from_secs(30), worker.run_until(CancellationToken::new()))
        .await
        .expect("burst worker did not finish")
        .unwrap();

    assert_eq!(counter.load(Ordering::SeqCst), 5, "the burst stopped short of the readable jobs");
    let failed = sqlx::query_scalar::<_, i64>(
        "SELECT count(*) FROM pgqueue.jobs WHERE queue = $1 AND status = 'failed' AND worker_id = $2",
    )
    .bind(db.queue.name())
    .bind(worker_id)
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(failed, 40);
    // Failed under this worker's id, so they count in its own stats too.
    let reported =
        sqlx::query_scalar::<_, Option<i64>>("SELECT (stats->>'failed')::bigint FROM pgqueue.workers WHERE id = $1")
            .bind(worker_id)
            .fetch_one(&pool)
            .await
            .unwrap();
    assert_eq!(reported, Some(40));
}

// ---------------------------------------------------------------------------
// A worker that cannot record outcomes must not report itself healthy
// ---------------------------------------------------------------------------

/// `finalize` retries a failed outcome write for as long as the attempt lives,
/// and that retry loop pins the processor slot running it. Once every slot is
/// pinned there no processor goes idle, so the fetch loop is never asked for
/// work and `WorkerComponent::Dequeue` — the component that would otherwise
/// report the outage — never issues a statement to fail.
///
/// So a worker with a healthy read path and a broken write path was stalled
/// outright, with claimable work sitting in the queue, while `Worker::health`
/// reported `Ready` and the dashboard's `/health` (a `SELECT`, which even a full
/// disk answers) agreed. That was reachable three ways in testing: a full
/// tablespace, an operator holding a row lock, and a full `NOTIFY` queue.
///
/// The failure has to *clear* too, or the first blip would strand a healthy
/// worker outside a load balancer for the rest of its run.
#[sqlx::test(migrations = "./migrations")]
async fn test_a_worker_that_cannot_finalize_reports_itself_degraded(pool: PgPool) {
    let db = TestDb::new(pool_with_max(&pool, 6).await).await;
    let handle = db.queue.enqueue(repro_noop::job(())).await.unwrap().unwrap();
    fail_every_finalization(&db.queue).await;

    let (events, _recording) = crate::RecordedEvents::start("message");
    let shutdown = CancellationToken::new();
    let worker = pgqueue::__test_support::worker_shutdown_timeouts(
        test_worker(db.queue.clone()).register_job(repro_noop).concurrency(1),
        WorkerShutdownTimeouts { retry_interval: Duration::from_millis(50), ..WorkerShutdownTimeouts::default() },
    )
    .build()
    .unwrap();
    let health = worker.health();
    let run = tokio::spawn(worker.run_until(shutdown.clone()));

    wait_until(
        Duration::from_secs(30),
        Duration::from_millis(25),
        "worker never reported the finalize failure",
        || {
            let health = health.clone();
            async move {
                let snapshot = health.snapshot();
                snapshot.status == WorkerHealthStatus::Degraded
                    && snapshot.failures.iter().any(|failure| failure.component == WorkerComponent::Finalize)
            }
        },
    )
    .await;

    // An attempt that fails more than once still counts as one, or its success would not clear the failure.
    wait_until(Duration::from_secs(30), Duration::from_millis(25), "the worker did not try again", || async {
        events.matching("failed to finalize job; retrying").len() >= 2
    })
    .await;
    sqlx::raw_sql("DROP TRIGGER repro_always_fail_finalization ON pgqueue.jobs")
        .execute(db.queue.pool())
        .await
        .expect("remove the finalization failure");

    wait_until(Duration::from_secs(30), Duration::from_millis(25), "worker health never cleared", || {
        let health = health.clone();
        async move { health.snapshot().status == WorkerHealthStatus::Ready }
    })
    .await;
    assert_eq!(wait_terminal(&db.queue, handle.id(), 30).await.status, JobStatus::Complete);

    stop_run(&shutdown, run).await;
}

#[pgqueue::job]
async fn finalizes_by_payload(_: String) {}

/// The same stall with other slots still working. `Finalize` recovered on any success, so it was last-writer-wins
/// across processors: one slot pinned retrying a write that cannot land was reported for the instant after each of its
/// retries, and cleared by every other slot's finish — a worker losing slots one at a time read `Ready` until the last.
#[sqlx::test(migrations = "./migrations")]
async fn test_a_stalled_finalization_stays_reported_while_other_slots_finish(pool: PgPool) {
    let db = TestDb::new(pool_with_max(&pool, 6).await).await;
    sqlx::raw_sql(
        r#"
        CREATE SEQUENCE pgqueue.recovering_finalizations;
        CREATE FUNCTION pgqueue.repro_fail_one_finalization() RETURNS trigger
        LANGUAGE plpgsql AS $$
        BEGIN
            IF OLD.payload = '"recovering"' AND nextval('pgqueue.recovering_finalizations') > 2 THEN
                RETURN NEW;
            END IF;
            RAISE EXCEPTION 'injected finalization failure for one job';
        END
        $$;
        CREATE TRIGGER repro_fail_one_finalization
        BEFORE UPDATE ON pgqueue.jobs
        FOR EACH ROW
        WHEN (OLD.status = 'running' AND NEW.status IS DISTINCT FROM OLD.status
            AND OLD.payload IN ('"stalled"', '"recovering"'))
        EXECUTE FUNCTION pgqueue.repro_fail_one_finalization();
        "#,
    )
    .execute(db.queue.pool())
    .await
    .expect("install one job's finalization failure");
    let stalled = db.queue.enqueue(finalizes_by_payload::job("stalled".into())).await.unwrap().unwrap();

    let shutdown = CancellationToken::new();
    let worker = pgqueue::__test_support::worker_shutdown_timeouts(
        test_worker(db.queue.clone()).register_job(finalizes_by_payload).concurrency(2),
        WorkerShutdownTimeouts { retry_interval: Duration::from_millis(50), ..WorkerShutdownTimeouts::default() },
    )
    .build()
    .unwrap();
    let health = worker.health();
    let run = tokio::spawn(worker.run_until(shutdown.clone()));
    let finalize_failing = |health: &pgqueue::WorkerHealth| {
        health.snapshot().failures.iter().any(|f| f.component == WorkerComponent::Finalize)
    };
    wait_until(
        Duration::from_secs(30),
        Duration::from_millis(25),
        "the stalled finalization was never reported",
        || {
            let reported = finalize_failing(&health);
            async move { reported }
        },
    )
    .await;

    // The second one's first try, a batch and then its own statement, fails as well, so that slot reports a failure of
    // its own and takes it back.
    for payload in ["healthy", "recovering", "healthy again"] {
        let other = db.queue.enqueue(finalizes_by_payload::job(payload.into())).await.unwrap().unwrap();
        assert_eq!(wait_terminal(&db.queue, other.id(), 30).await.status, JobStatus::Complete);
        // Its slot is free again only once it has reported how its write went.
        let after = db.queue.enqueue(finalizes_by_payload::job("after".into())).await.unwrap().unwrap();
        wait_terminal(&db.queue, after.id(), 30).await;
        assert!(
            finalize_failing(&health),
            "{payload}: another slot's finish cleared the stalled slot's failure: {:?}",
            health.snapshot()
        );
    }

    sqlx::raw_sql("DROP TRIGGER repro_fail_one_finalization ON pgqueue.jobs")
        .execute(db.queue.pool())
        .await
        .expect("remove the finalization failure");
    wait_until(Duration::from_secs(30), Duration::from_millis(25), "worker health never cleared", || {
        let ready = health.snapshot().status == WorkerHealthStatus::Ready;
        async move { ready }
    })
    .await;
    assert_eq!(wait_terminal(&db.queue, stalled.id(), 30).await.status, JobStatus::Complete);

    stop_run(&shutdown, run).await;
}

// ---------------------------------------------------------------------------
// The worker lease, and writes retried behind a lock
// ---------------------------------------------------------------------------

/// Neither `retry` nor `retry_swept` ever writes `aborted`, so one that is refused and finds the row finished `aborted`
/// under its own attempt has found somebody else's transition: the sweeper's, which counted the abort on its own
/// handle. It was counted again on this worker's heartbeat, so the per-worker statistics the dashboard shows claimed an
/// abort the worker never made, where the same refusal finding the row requeued is `RetriedElsewhere` and uncounted.
#[sqlx::test(migrations = "./migrations")]
async fn test_a_sweeper_abort_a_refused_retry_finds_is_not_counted_on_the_worker(pool: PgPool) {
    let db = TestDb::new(pool.clone()).await;
    // Leadership is held here, so the worker's own sweep loop cannot settle the attempt first.
    let mut sweeper = db.queue.sweeper();
    assert!(sweeper.sweep().await.unwrap().leader);

    let handle = db.queue.enqueue(fails_as_sweeper_marks::job(())).await.unwrap().unwrap();
    let state = HandlerGate::default();
    let worker = test_worker(db.queue.clone())
        .register_job(fails_as_sweeper_marks)
        .register_job(counts)
        .state(state.clone())
        .state(Arc::new(AtomicU32::new(0)))
        // One slot, so the follow-up below runs only once the swept attempt's `process`, counters included, is done.
        .concurrency(1)
        // Rare enough that the abort poll does not see the operator's abort before recovery settles it.
        .timers(WorkerTimers { abort: Duration::from_secs(3_600), ..test_timers() })
        .build()
        .unwrap();
    let worker_id = worker.id();
    let token = CancellationToken::new();
    let run = tokio::spawn(worker.run_until(token.clone()));

    state.started().await;
    wait_for_worker_lease(&db.queue, worker_id).await;
    // An operator abort recovery finishes before the worker sees it: the attempt is past its timeout, and without a
    // dedupe key a live lease does not keep the sweeper off it.
    assert!(db.queue.abort_job(handle.id(), "operator said stop").await.unwrap());
    backdate_job_liveness(&db, handle.id()).await;
    assert_eq!(sweeper.sweep().await.unwrap().swept, vec![handle.id()]);
    let row = handle.fetch_job().await.unwrap();
    assert_eq!((row.status, row.attempts), (JobStatus::Aborted, 1));
    assert_eq!(row.error.as_deref(), Some("operator said stop"));

    // The handler now fails retryably, and its refused retry finds the row the sweeper finished.
    state.release();
    let follow_up = db.queue.enqueue(counts::job(())).await.unwrap().unwrap();
    assert_eq!(wait_terminal(&db.queue, follow_up.id(), 10).await.status, JobStatus::Complete);

    let stats = wait_for_some(
        Duration::from_secs(5),
        Duration::from_millis(25),
        "the worker never heartbeated its completion",
        || async {
            list_workers(&db.queue)
                .await
                .into_iter()
                .find(|worker| worker.id == worker_id)
                .map(|worker| worker.stats)
                .filter(|stats| stats["complete"] == 1)
        },
    )
    .await;
    assert_eq!(stats["aborted"], 0, "the sweeper's abort was counted on the worker that found it: {stats}");
    assert_eq!(stats["retried"], 0, "{stats}");
    assert_eq!(db.queue.stats().aborted, 1, "the sweeper counts the abort it made, once");

    stop_run(&token, run).await;
    sweeper.release().await;
}

/// A SQL writer can lower `max_attempts` while the attempt runs, and the retry its failure asks for is then refused on
/// a row that is still this worker's own. That was read as "requeued elsewhere": the handler's error was dropped and
/// the row stayed `running`, dedupe key and all, for as long as the worker lived.
#[sqlx::test(migrations = "./migrations")]
async fn test_a_retry_refused_by_a_lowered_max_attempts_fails_the_job(pool: PgPool) {
    let db = TestDb::new(pool.clone()).await;
    let handle = db.queue.enqueue(fails_as_sweeper_marks::job(())).await.unwrap().unwrap();
    let state = HandlerGate::default();
    let worker =
        test_worker(db.queue.clone()).register_job(fails_as_sweeper_marks).state(state.clone()).build().unwrap();
    let token = CancellationToken::new();
    let run = tokio::spawn(worker.run_until(token.clone()));

    state.started().await;
    sqlx::query("UPDATE pgqueue.jobs SET max_attempts = attempts WHERE id = $1")
        .bind(handle.id())
        .execute(&pool)
        .await
        .unwrap();
    state.release();

    let row = wait_terminal(&db.queue, handle.id(), 10).await;
    assert_eq!((row.status, row.attempts), (JobStatus::Failed, 1));
    let error = row.error.unwrap();
    assert!(error.contains("handler failed as sweep abort landed"), "the handler's error was lost: {error}");
    assert_eq!(db.queue.stats().failed, 1);
    stop_run(&token, run).await;
}

/// An operator can abort that job while its failure is being recorded, which refuses the failure as well. The worker
/// took that for a row that had moved on, and left it `aborting`, dedupe key and all, for as long as it lived.
#[sqlx::test(migrations = "./migrations")]
async fn test_an_abort_that_beats_the_failure_of_a_refused_retry_ends_the_job(pool: PgPool) {
    const GATE: i32 = 47_131;
    let db = TestDb::new(pool.clone()).await;
    // Holds `finish_batch` on its `deleted` CTE before `candidate` (`FOR UPDATE`) locks the row, so `abort_job` below
    // lands immediately instead of waiting on `finish_batch`'s row lock.
    let gate = format!(
        "CREATE FUNCTION hold_failure() RETURNS trigger LANGUAGE plpgsql AS $$
         BEGIN PERFORM pg_advisory_xact_lock({GATE}, hashtext(current_database())); RETURN NULL; END $$;
         CREATE TRIGGER hold_failure BEFORE DELETE ON pgqueue.jobs FOR EACH STATEMENT
         WHEN (current_query() LIKE '%pgqueue.finish_batch(%') EXECUTE FUNCTION hold_failure()"
    );
    sqlx::raw_sql(sqlx::AssertSqlSafe(gate)).execute(&pool).await.unwrap();
    let gate = hold_gate(&pool, GATE, &db.database).await;
    let id = db.queue.enqueue(fails_as_sweeper_marks::job(())).await.unwrap().unwrap().id();
    let state = HandlerGate::default();
    let worker =
        test_worker(db.queue.clone()).register_job(fails_as_sweeper_marks).state(state.clone()).build().unwrap();
    let token = CancellationToken::new();
    let run = tokio::spawn(worker.run_until(token.clone()));

    state.started().await;
    sqlx::query("UPDATE pgqueue.jobs SET max_attempts = attempts WHERE id = $1").bind(id).execute(&pool).await.unwrap();
    state.release();
    wait_for_advisory_waiter(&pool, GATE, "the failure was never recorded").await;
    assert!(db.queue.abort_job(id, "operator said stop").await.unwrap());
    gate.rollback().await.unwrap();

    let row = wait_terminal(&db.queue, id, 10).await;
    assert_eq!((row.status, row.error.as_deref()), (JobStatus::Aborted, Some("operator said stop")));
    stop_run(&token, run).await;
}

/// Keeps its processor busy until released. No timeout, so only the test ends it.
#[pgqueue::job(max_attempts = 1, timeout_ms = 0)]
async fn holds_a_burst_slot(_: (), hold: JobState<HandlerGate>) -> anyhow::Result<()> {
    hold.0.park().await;
    Ok(())
}

/// A burst processor concludes a drain once its idle timeout has passed and a fetch begun after its demand came back
/// underfilled. It used to conclude that while a *newer* fetch, sized by its own demand, was still in flight, and
/// leave: the row that fetch then claimed went into the intake buffer with no idle processor left to take it, and sat
/// `running` under this worker with no handler until a busy slot happened to free up — or, once past its timeout, until
/// the sweeper aborted it as stuck without its handler ever having run.
///
/// The fetch is held at a gate across the idle processor's timeout, standing in for the few milliseconds of claim it
/// took to straddle that timeout in production.
#[sqlx::test(migrations = "./migrations")]
async fn test_a_burst_processor_does_not_drain_under_a_fetch_that_counted_it(pool: PgPool) {
    const DEQUEUE_TIMEOUT: Duration = Duration::from_millis(1_000);
    const GATE: i32 = 47_130;
    let db = TestDb::new(pool.clone()).await;
    install_statement_gate(
        &pool,
        "repro_hold_counts_claim",
        GATE,
        "UPDATE",
        "OLD.status = 'queued' AND NEW.status = 'running' AND NEW.name = 'counts'",
    )
    .await;
    let hold = HandlerGate::default();
    let counter = Arc::new(AtomicU32::new(0));
    // Hold the gate before starting the worker so no extra round trip sits between `hold.started()` and enqueuing.
    let gate = hold_gate(&pool, GATE, &db.database).await;
    db.queue.enqueue(holds_a_burst_slot::job(())).await.unwrap().unwrap();
    let worker = test_worker(db.queue.clone())
        .register_job(holds_a_burst_slot)
        .register_job(counts)
        .state(hold.clone())
        .state(counter.clone())
        .concurrency(2)
        .burst(true)
        .dequeue_timeout(DEQUEUE_TIMEOUT)
        .build()
        .unwrap();
    let run = tokio::spawn(worker.run_until(CancellationToken::new()));

    // One processor is busy for good. The other went idle at startup and has seen its fetch come back empty, so only
    // its idle timeout stands between it and a drain.
    hold.started().await;
    let idle_since = tokio::time::Instant::now();
    let job = db.queue.enqueue(counts::job(())).await.unwrap().unwrap();
    wait_for_advisory_waiter(&pool, GATE, "the idle processor's fetch never reached the new job").await;
    // The idle processor's timeout runs out while the fetch its demand sized is still in flight.
    tokio::time::sleep_until(idle_since + DEQUEUE_TIMEOUT + Duration::from_millis(250)).await;
    gate.rollback().await.unwrap();

    let row = wait_terminal(&db.queue, job.id(), 10).await;
    assert_eq!(row.status, JobStatus::Complete, "the fetched job must run while the other slot is still busy");
    assert_eq!(counter.load(Ordering::SeqCst), 1);

    hold.release();
    tokio::time::timeout(Duration::from_secs(30), run)
        .await
        .expect("the burst must still drain and return")
        .unwrap()
        .unwrap();
}

/// The deadline of a heartbeat a test expects to land. Opening the lease's own connection gets half of it, and under
/// `cargo llvm-cov` with the parallel suite that takes longer than the 250ms a 500ms deadline left, after which the
/// heartbeat fell back to a pool the test had saturated or silenced. A heartbeat stuck on a dead connection still
/// misses this deadline, and one waiting behind the pool outlasts the 10s around it, so the tests tell them apart.
const LANDING_DEADLINE: Duration = Duration::from_secs(4);

async fn lease_of(queue: &Queue, worker_id: Uuid) -> pgqueue::WorkerInfo {
    list_workers(queue).await.into_iter().find(|worker| worker.id == worker_id).expect("the worker's lease")
}

/// A pool can set its sessions up in an `after_connect` hook, with a `SET ROLE` for one, which the lease's own
/// connection does not run. The server then refused every heartbeat on it, and the lease lapsed under a worker whose
/// pool worked.
#[sqlx::test(migrations = "./migrations")]
async fn test_a_heartbeat_refused_without_the_pools_session_setup_renews_through_the_pool(pool: PgPool) {
    sqlx::raw_sql(
        "CREATE FUNCTION pgqueue.require_session_setup() RETURNS trigger LANGUAGE plpgsql AS $$
         BEGIN
             IF current_setting('pgqueue_test.ready', true) IS DISTINCT FROM 'on' THEN
                 RAISE EXCEPTION 'session was not set up' USING ERRCODE = 'insufficient_privilege';
             END IF;
             RETURN NEW;
         END
         $$;
         CREATE TRIGGER require_session_setup BEFORE INSERT OR UPDATE ON pgqueue.workers
         FOR EACH ROW EXECUTE FUNCTION pgqueue.require_session_setup();",
    )
    .execute(&pool)
    .await
    .unwrap();
    let hooked = sqlx::postgres::PgPoolOptions::new()
        .max_connections(1)
        .after_connect(|connection, _| {
            Box::pin(async move {
                sqlx::raw_sql("SET pgqueue_test.ready = 'on'").execute(connection).await?;
                Ok(())
            })
        })
        .connect_with(pool.connect_options().as_ref().clone())
        .await
        .unwrap();
    let db = TestDb::new(hooked).await;
    let worker_id = Uuid::now_v7();
    let mut lease = pgqueue::__test_support::WorkerLease::new(&db.queue, worker_id);
    for heartbeat in 1..=2 {
        lease
            .renew(Duration::from_secs(30), LANDING_DEADLINE)
            .await
            .unwrap_or_else(|error| panic!("heartbeat {heartbeat} did not fall back to the pool: {error}"));
    }
    assert!(lease_expiry(&pool, worker_id).await > jiff::Timestamp::now());
}

/// Runs all eight non-trigger `WorkerLease` heartbeat fault, pool-fallback, lifetime, closed-pool, and silent-socket
/// scenarios concurrently against one database using distinct `worker_id`s.
#[sqlx::test(migrations = "./migrations")]
async fn test_worker_lease_heartbeats_handle_pool_and_connection_faults(pool: PgPool) {
    let ttl = Duration::from_secs(30);

    // 1. Saturated pool: heartbeat renews on its own connection without queueing behind the pool.
    let saturated_pool = async {
        let db = TestDb::new(pool_with_max(&pool, 1).await).await;
        let worker_id = Uuid::now_v7();
        db.queue.write_worker_lease(worker_id, json!({}), None, ttl, true).await.unwrap();
        let before = lease_of(&db.queue, worker_id).await;

        let held = db.queue.pool().acquire().await.unwrap();
        tokio::time::timeout(
            Duration::from_secs(10),
            pgqueue::__test_support::write_worker_lease_within(&db.queue, worker_id, ttl, LANDING_DEADLINE),
        )
        .await
        .expect("the heartbeat waited for the pool's only connection")
        .expect("a heartbeat on a connection of its own renews the lease whatever the pool is doing");
        drop(held);

        let after = lease_of(&db.queue, worker_id).await;
        assert!(after.heartbeat_at > before.heartbeat_at, "the heartbeat did not land: {before:?} -> {after:?}");
        assert!(after.expires_at > before.expires_at, "the lease was not renewed: {before:?} -> {after:?}");
    };

    // 2. Refused own connection: falls back to the pool and still writes after waiting past its deadline for a slot.
    let queued_for_pool = async {
        let deadline = Duration::from_millis(500);
        let (relay, queue) = relayed_queue(&pool, 1).await;
        relay.refuse_new_connections();
        let worker_id = Uuid::now_v7();
        let mut lease = pgqueue::__test_support::WorkerLease::new(&queue, worker_id);
        tokio::time::timeout(Duration::from_secs(10), lease.renew(ttl, deadline))
            .await
            .expect("the heartbeat never returned")
            .expect("a heartbeat refused a connection of its own renews on the pool's idle one");
        let before = lease_expiry(&pool, worker_id).await;

        let held = queue.pool().acquire().await.unwrap();
        let heartbeat = tokio::spawn(async move { lease.renew(ttl, deadline).await });
        tokio::time::sleep(Duration::from_millis(650)).await;
        drop(held);
        tokio::time::timeout(Duration::from_secs(10), heartbeat)
            .await
            .expect("the heartbeat never returned")
            .unwrap()
            .expect("a heartbeat that waited its turn for a connection must still be written");
        assert!(lease_expiry(&pool, worker_id).await > before, "the lease was not renewed");
    };

    // 3. Stalled own connection: gives opening half the deadline (300ms) and falls back to the warm pool.
    let stalled_own = async {
        let deadline = Duration::from_millis(600);
        let (relay, queue) = relayed_queue(&pool, 1).await;
        relay.stall_new_connections();
        let worker_id = Uuid::now_v7();
        let mut lease = pgqueue::__test_support::WorkerLease::new(&queue, worker_id);
        tokio::time::timeout(Duration::from_secs(10), lease.renew(ttl, deadline))
            .await
            .expect("the heartbeat never returned")
            .expect("a heartbeat whose own connection is never served renews through the pool");
        assert!(lease_expiry(&pool, worker_id).await > jiff::Timestamp::now(), "the lease was not written");
    };

    // 4. Lease row locked: abandoned at its deadline, server lock wait ends cleanly, succeeds once unlocked.
    let locked_row = async {
        let db = TestDb::new(pool_with_max(&pool, 1).await).await;
        let worker_id = Uuid::now_v7();
        db.queue.write_worker_lease(worker_id, json!({}), None, ttl, true).await.unwrap();

        let mut operator = pool.begin().await.unwrap();
        sqlx::query("SELECT id FROM pgqueue.workers WHERE id = $1 FOR UPDATE")
            .bind(worker_id)
            .fetch_one(&mut *operator)
            .await
            .unwrap();
        let mut lease = pgqueue::__test_support::WorkerLease::new(&db.queue, worker_id);
        for round in 0..3 {
            let error = tokio::time::timeout(Duration::from_secs(10), lease.renew(ttl, Duration::from_millis(150)))
                .await
                .unwrap_or_else(|_| panic!("round {round}: a blocked heartbeat must be abandoned at its deadline"))
                .expect_err("the lease row is locked");
            assert!(
                matches!(error, Error::WorkerTask("worker lease heartbeat exceeded its deadline")),
                "round {round}: {error}"
            );
            wait_until(
                Duration::from_secs(5),
                Duration::from_millis(10),
                &format!("round {round}: the abandoned heartbeat kept waiting on the lease row's lock"),
                || async { lock_waiters(&pool, Some("%INSERT INTO pgqueue.workers%")).await == 0 },
            )
            .await;
        }
        operator.rollback().await.unwrap();
        lease.renew(ttl, Duration::from_secs(5)).await.expect("released, the lease row takes the next heartbeat");
    };

    // 5. Pool `max_lifetime`: heartbeat retires its own connection once it ages past `max_lifetime`.
    let max_lifetime = async {
        let lifetime = Duration::from_millis(150);
        let pooled = sqlx::postgres::PgPoolOptions::new()
            .max_connections(2)
            .max_lifetime(lifetime)
            .connect_with(pool.connect_options().as_ref().clone())
            .await
            .unwrap();
        let queue = Queue::builder("postgres://unused").pool(pooled).connect().await.unwrap();
        let worker_id = Uuid::now_v7();
        let mut lease = pgqueue::__test_support::WorkerLease::new(&queue, worker_id);
        let started = std::time::Instant::now();
        lease.renew(ttl, LANDING_DEADLINE).await.expect("the first heartbeat opens the lease's own connection");
        let first = lease.backend_pid().await.expect("the lease keeps its connection after a heartbeat lands");
        lease.renew(ttl, LANDING_DEADLINE).await.unwrap();
        if started.elapsed() < lifetime {
            assert_eq!(lease.backend_pid().await, Some(first), "a heartbeat within the lifetime keeps its connection");
        }

        tokio::time::sleep(lifetime + Duration::from_millis(50)).await;
        lease.renew(ttl, LANDING_DEADLINE).await.expect("a heartbeat past the lifetime lands on a fresh connection");
        let replaced = lease.backend_pid().await.expect("the lease keeps its new connection");
        assert_ne!(replaced, first, "the heartbeat past the lifetime kept its connection");
    };

    // 6. Closed pool: heartbeat stops renewing and closes its own connection.
    let closed_pool = async {
        let queue = TestDb::new(pool_with_max(&pool, 2).await).await.queue;
        let mut lease = pgqueue::__test_support::WorkerLease::new(&queue, Uuid::now_v7());
        lease.renew(ttl, LANDING_DEADLINE).await.expect("the first heartbeat opens the lease's own connection");
        assert!(lease.backend_pid().await.is_some());

        queue.pool().close().await;
        let error = lease.renew(ttl, LANDING_DEADLINE).await.expect_err("a closed pool's lease is not renewed");
        assert!(matches!(error, Error::Db(sqlx::Error::PoolClosed)), "{error}");
        assert_eq!(lease.backend_pid().await, None, "the lease's own connection is closed with the pool");
    };

    // 7. Dead idle pooled connections: heartbeat renews on its own connection without touching the dead pool.
    let dead_pooled = async {
        let (relay, queue) = relayed_queue(&pool, 4).await;
        let worker_id = Uuid::now_v7();
        queue.write_worker_lease(worker_id, json!({}), None, ttl, true).await.unwrap();
        let before = lease_expiry(&pool, worker_id).await;

        relay.silence_open_connections();
        tokio::time::timeout(
            Duration::from_secs(10),
            pgqueue::__test_support::write_worker_lease_within(&queue, worker_id, ttl, LANDING_DEADLINE),
        )
        .await
        .expect("the heartbeat waited on a pooled connection that will never answer")
        .expect("a heartbeat that does not wait on the pool renews the lease");
        assert!(lease_expiry(&pool, worker_id).await > before, "the lease was not renewed");
        drop(queue);
    };

    // 8. Silent own connection: replaced after either deadline abandonment or mid-write cancellation.
    let silent_own = async {
        let (relay, queue) = relayed_queue(&pool, 1).await;
        let worker_id = Uuid::now_v7();
        let mut lease = pgqueue::__test_support::WorkerLease::new(&queue, worker_id);
        lease.renew(ttl, LANDING_DEADLINE).await.expect("the first heartbeat opens the lease's own connection");
        let before = lease_expiry(&pool, worker_id).await;

        relay.silence_open_connections();
        let error = tokio::time::timeout(Duration::from_secs(10), lease.renew(ttl, Duration::from_millis(200)))
            .await
            .expect("a heartbeat on a connection that stopped answering must be abandoned at its deadline")
            .expect_err("the silenced connection cannot answer");
        assert!(matches!(error, Error::WorkerTask("worker lease heartbeat exceeded its deadline")), "{error}");
        tokio::time::timeout(Duration::from_secs(10), lease.renew(ttl, LANDING_DEADLINE))
            .await
            .expect("the heartbeat after an abandoned one never returned")
            .expect("the heartbeat after an abandoned one must land on a fresh connection");
        let renewed = lease_expiry(&pool, worker_id).await;
        assert!(renewed > before, "the lease was not renewed");

        relay.silence_open_connections();
        let dropped = tokio::time::timeout(Duration::from_millis(100), lease.renew(ttl, Duration::from_secs(5))).await;
        assert!(dropped.is_err(), "a write on a silenced connection cannot finish");
        tokio::time::timeout(Duration::from_secs(10), lease.renew(ttl, LANDING_DEADLINE))
            .await
            .expect("the heartbeat after a dropped one never returned")
            .expect("the heartbeat after a dropped one must land on a fresh connection");
        assert!(lease_expiry(&pool, worker_id).await > renewed, "the lease was not renewed");
        drop(lease);
        drop(queue);
    };

    tokio::join!(
        saturated_pool,
        queued_for_pool,
        stalled_own,
        locked_row,
        max_lifetime,
        closed_pool,
        dead_pooled,
        silent_own,
    );
}

/// A queue whose pool of `size` connections, every one of them open and idle, reaches the test database through a
/// [`SilenceableRelay`].
async fn relayed_queue(pool: &PgPool, size: u32) -> (SilenceableRelay, Queue) {
    relayed_queue_named(pool, size, "default").await
}

pub(crate) async fn relayed_queue_named(pool: &PgPool, size: u32, name: &str) -> (SilenceableRelay, Queue) {
    let (relay, options) = SilenceableRelay::start(pool).await;
    let options = options.application_name(&format!("relayed-{name}"));
    let relayed = sqlx::postgres::PgPoolOptions::new()
        .min_connections(size)
        .max_connections(size)
        .connect_with(options)
        .await
        .unwrap();
    let queue = Queue::builder("postgres://unused").name(name).pool(relayed).connect().await.unwrap();
    (relay, queue)
}

/// When `worker_id`'s lease expires, read over `pool` rather than through a relay a test may have silenced.
async fn lease_expiry(pool: &PgPool, worker_id: Uuid) -> jiff::Timestamp {
    sqlx::query_scalar::<_, jiff_sqlx::Timestamp>("SELECT expires_at FROM pgqueue.workers WHERE id = $1")
        .bind(worker_id)
        .fetch_one(pool)
        .await
        .unwrap()
        .to_jiff()
}

#[sqlx::test(migrations = "./migrations")]
async fn test_locked_and_silent_finalizations_release_the_only_pool_slot(pool: PgPool) {
    tokio::join!(
        check_finalization_releases_pool_slot(&pool, false),
        check_finalization_releases_pool_slot(&pool, true),
    );
}

async fn check_finalization_releases_pool_slot(pool: &PgPool, silence: bool) {
    let queue_name = if silence { "silent_fin" } else { "locked_fin" };
    let app_name = format!("relayed-{queue_name}");
    let db = TestDb::with(pool.clone(), |b| b.name(queue_name)).await;
    let (relay, worker_queue) = relayed_queue_named(pool, 1, queue_name).await;
    pgqueue::__test_support::set_lock_timeouts(&worker_queue, Duration::from_millis(250), Duration::from_millis(250));
    let state = HandlerGate::default();
    let handle = db.queue.enqueue(succeeds_during_abort::job(())).await.unwrap().unwrap();
    // Keep the worker lease alive while waiting for a replacement connection. The 2s deadline exceeds both the 250ms
    // the first write waits on the row and the 1s a retry does, so `silence = false` hits the server bound while
    // `silence = true` hits the finalize deadline. A deadline shorter than a retry's wait closes the connection on
    // every try, and on a busy machine the second job never gets to open another before the first job's next one.
    let worker = pgqueue::__test_support::worker_shutdown_timeouts(
        pgqueue::__test_support::worker_finalize_deadline(
            test_worker(worker_queue)
                .register_job(succeeds_during_abort)
                .register_job(registration_collision_a)
                .timers(WorkerTimers { worker_info: Duration::from_secs(30), ..test_timers() })
                .state(state.clone())
                .concurrency(2),
            Duration::from_secs(2),
        ),
        WorkerShutdownTimeouts { retry_interval: Duration::from_millis(150), ..WorkerShutdownTimeouts::default() },
    )
    .build()
    .unwrap();
    let token = CancellationToken::new();
    let run = tokio::spawn(worker.run_until(token.clone()));

    state.started().await;
    let operator = hold_row_lock(pool, handle.id()).await;
    state.release();

    wait_until(Duration::from_secs(5), Duration::from_millis(10), "finish never waited on the lock", || async {
        sqlx::query_scalar::<_, i64>(
            "SELECT count(*) FROM pg_stat_activity
             WHERE datname = current_database() AND application_name = $1
               AND wait_event_type = 'Lock' AND query LIKE $2",
        )
        .bind(&app_name)
        .bind(FINISH_STATEMENT)
        .fetch_one(pool)
        .await
        .unwrap()
            > 0
    })
    .await;
    if silence {
        // The server will time out on the row lock, but the first write will never get that reply.
        relay.silence_open_connections();
    }
    // The worker must be able to claim and settle a second job before the operator lets go of the first.
    let other = db.queue.enqueue(registration_collision_a::job(())).await.unwrap().unwrap();
    assert_eq!(wait_terminal(&db.queue, other.id(), 30).await.status, JobStatus::Complete);

    operator.rollback().await.unwrap();
    assert_eq!(wait_terminal(&db.queue, handle.id(), 10).await.status, JobStatus::Complete);
    stop_run(&token, run).await;
}

/// Jobs that finish together share one statement, so a connection lost under it leaves every one of them not knowing
/// whether its outcome was recorded. Each has to find out for itself: the server may well have committed the batch, as
/// here, and running a handler again or failing the job would both be wrong.
#[sqlx::test(migrations = "./migrations")]
async fn test_jobs_finished_together_survive_losing_the_connection(pool: PgPool) {
    const GATE: i32 = 47_131;
    const JOBS: usize = 4;
    let db = TestDb::new(pool.clone()).await;
    let (relay, worker_queue) = relayed_queue(&pool, 5).await;
    install_statement_gate(&pool, "repro_hold_finish", GATE, "UPDATE", "OLD.status = 'running'").await;
    let gate = hold_gate(&pool, GATE, &db.database).await;
    let state = HandlerGate::default();
    let mut ids = Vec::new();
    for _ in 0..JOBS {
        ids.push(db.queue.enqueue(succeeds_during_abort::job(())).await.unwrap().unwrap().id());
    }
    let worker = pgqueue::__test_support::worker_shutdown_timeouts(
        test_worker(worker_queue).register_job(succeeds_during_abort).state(state.clone()).concurrency(JOBS),
        WorkerShutdownTimeouts { retry_interval: Duration::from_millis(50), ..WorkerShutdownTimeouts::default() },
    )
    .build()
    .unwrap();
    let health = worker.health();
    let token = CancellationToken::new();
    let run = tokio::spawn(worker.run_until(token.clone()));
    for _ in 0..JOBS {
        state.started().await;
    }
    for _ in 0..JOBS {
        state.release();
    }
    wait_for_advisory_waiter(&pool, GATE, "no finish reached the gate").await;
    relay.cut_open_connections();

    let reported =
        wait_for_some(Duration::from_secs(5), Duration::from_millis(5), "the failure was not reported", || {
            let snapshot = health.snapshot();
            async move { snapshot.failures.into_iter().find(|failure| failure.component == WorkerComponent::Finalize) }
        })
        .await;
    assert_eq!(reported.message.matches("error communicating with database").count(), 1, "{}", reported.message);
    gate.rollback().await.unwrap();

    for id in ids {
        let row = wait_terminal(&db.queue, id, 20).await;
        assert_eq!((row.status, row.attempts), (JobStatus::Complete, 1), "{:?}", row.error);
        assert_eq!(row.result, Some(json!("handler finished")));
    }
    // Only finalization: a sweep the cut landed on stays reported until the next one, a minute later.
    wait_until(Duration::from_secs(10), Duration::from_millis(25), "finalization never recovered", || async {
        !health.snapshot().failures.iter().any(|failure| failure.component == WorkerComponent::Finalize)
    })
    .await;
    stop_run(&token, run).await;
}

/// Graceful shutdown completes cleanly and leaves no lingering server lock waiter when another session holds the
/// worker's lease row `FOR UPDATE`.
#[sqlx::test(migrations = "./migrations")]
async fn test_shutdown_succeeds_promptly_when_worker_lease_row_is_locked(pool: PgPool) {
    let db = TestDb::new(pool_with_max(&pool, 8).await).await;
    // Keep periodic heartbeats (which use the 5s `HEARTBEAT_DEADLINE_FLOOR`) out of the 2s shutdown window so this
    // test observes only the shutdown lease writes' own server lock waits.
    let timers = WorkerTimers { worker_info: Duration::from_secs(30), ..test_timers() };
    let worker = pgqueue::__test_support::worker_shutdown_timeouts(
        test_worker(db.queue.clone())
            .register_job(always_fails)
            .timers(timers)
            .shutdown_grace(Duration::from_millis(50)),
        WorkerShutdownTimeouts { shutdown_step: Duration::from_millis(200), ..WorkerShutdownTimeouts::default() },
    )
    .build()
    .unwrap();
    let worker_id = worker.id();
    let health = worker.health();
    let token = CancellationToken::new();
    let run = tokio::spawn(worker.run_until(token.clone()));

    wait_until(Duration::from_secs(5), Duration::from_millis(20), "worker did not become ready", || async {
        health.snapshot().status == WorkerHealthStatus::Ready
    })
    .await;
    // Wait for `worker_info_loop`'s immediate `t = 0` tick to commit its update (advancing the tuple's `ctid` past the
    // startup insert) so the periodic heartbeat is asleep for 30s and only the shutdown writes touch the locked row.
    wait_until(Duration::from_secs(5), Duration::from_millis(20), "initial heartbeat tick did not land", || async {
        sqlx::query_scalar::<_, Option<String>>("SELECT ctid::text FROM pgqueue.workers WHERE id = $1")
            .bind(worker_id)
            .fetch_optional(&pool)
            .await
            .unwrap()
            .flatten()
            .is_some_and(|ctid| ctid != "(0,1)")
    })
    .await;

    let mut operator = pool.begin().await.unwrap();
    sqlx::query("SELECT id FROM pgqueue.workers WHERE id = $1 FOR UPDATE")
        .bind(worker_id)
        .fetch_one(&mut *operator)
        .await
        .unwrap();

    token.cancel();
    tokio::time::timeout(Duration::from_secs(10), run)
        .await
        .expect("worker shutdown hung behind locked lease row")
        .unwrap()
        .expect("graceful shutdown must succeed even when lease expiry times out");
    wait_until(
        Duration::from_millis(500),
        Duration::from_millis(20),
        "shutdown left a server backend waiting behind the worker lease lock",
        || async { lock_waiters(&pool, None).await == 0 },
    )
    .await;

    operator.rollback().await.unwrap();
}

#[sqlx::test(migrations = "./migrations")]
async fn test_concurrent_shutdown_refunds_close_intake_only_once(pool: PgPool) {
    let db = TestDb::new(pool_with_max(&pool, 8).await).await;
    let (started, mut starts) = tokio::sync::mpsc::unbounded_channel();
    let (dropped, _drops) = tokio::sync::mpsc::unbounded_channel();
    let worker = Worker::builder(db.queue.clone())
        .register_job(waits_after_row_deletion)
        .state(MissingRowProbe { started, dropped })
        .concurrency(100)
        .shutdown_grace(Duration::from_millis(50))
        .build()
        .unwrap();
    for tag in 0..100 {
        db.queue.enqueue(waits_after_row_deletion::job(tag)).await.unwrap().unwrap();
    }
    // Only count attempts to close an already closed lease from the refund statement.
    sqlx::raw_sql(
        "CREATE TABLE redundant_closes (id uuid);
         CREATE FUNCTION record_repeated_close() RETURNS trigger LANGUAGE plpgsql AS $$
         BEGIN
             IF current_query() LIKE '%intake_closed AS%' THEN
                 INSERT INTO redundant_closes VALUES (NEW.id);
             END IF;
             RETURN NEW;
         END $$;
         CREATE TRIGGER record_repeated_close AFTER UPDATE ON pgqueue.workers
             FOR EACH ROW WHEN (NOT OLD.accepting AND NOT NEW.accepting) EXECUTE FUNCTION record_repeated_close()",
    )
    .execute(&pool)
    .await
    .unwrap();
    let stop = CancellationToken::new();
    let run = tokio::spawn(worker.run_until(stop.clone()));
    tokio::time::timeout(Duration::from_secs(15), async {
        for _ in 0..100 {
            starts.recv().await.unwrap();
        }
    })
    .await
    .unwrap();
    stop.cancel();
    tokio::time::timeout(Duration::from_secs(10), run).await.unwrap().unwrap().unwrap();
    let (refunds, redundant) = sqlx::query_as::<_, (i64, i64)>(
        "SELECT count(*), (SELECT count(*) FROM redundant_closes)
         FROM pgqueue.jobs WHERE status = 'queued' AND refunds = 1",
    )
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!((refunds, redundant), (100, 0));
}

#[sqlx::test(migrations = "./migrations")]
async fn test_shutdown_gives_an_unlocked_attempt_a_turn_at_the_only_pool_slot(pool: PgPool) {
    let db = TestDb::new(pool_with_max(&pool, 1).await).await;
    let control = TestDb::new(pool.clone()).await;
    let state = HandlerGate::default();
    let worker = pgqueue::__test_support::worker_shutdown_timeouts(
        Worker::builder(db.queue.clone())
            .register_job(finishes_on_cancellation)
            .register_job(succeeds_during_abort)
            .state(state.clone())
            .concurrency(6)
            .shutdown_grace(Duration::from_millis(100)),
        WorkerShutdownTimeouts {
            shutdown_write: Duration::from_millis(900),
            force_finalize: Duration::from_millis(1800),
            hard_shutdown: Duration::from_millis(3600),
            shutdown_step: Duration::from_millis(600),
            retry_interval: Duration::from_millis(50),
        },
    )
    .build()
    .unwrap();
    let token = CancellationToken::new();
    let run = tokio::spawn(worker.run_until(token.clone()));
    let mut operator = pool.begin().await.unwrap();
    for _ in 0..5 {
        let handle = control.queue.enqueue(finishes_on_cancellation::job(())).await.unwrap().unwrap();
        state.started().await;
        sqlx::query("SELECT id FROM pgqueue.jobs WHERE id = $1 FOR UPDATE")
            .bind(handle.id())
            .fetch_one(&mut *operator)
            .await
            .unwrap();
    }
    let handle = control.queue.enqueue(succeeds_during_abort::job(())).await.unwrap().unwrap();
    state.started().await;
    token.cancel();
    let row = wait_status(&control.queue, handle.id(), JobStatus::Queued, 15).await;
    assert_eq!(row.refunds, 1);
    operator.rollback().await.unwrap();
    tokio::time::timeout(Duration::from_secs(30), run).await.unwrap().unwrap().unwrap();
}

#[sqlx::test(migrations = "./migrations")]
async fn test_forced_shutdown_refunds_an_attempt_when_the_lock_clears_within_budget(pool: PgPool) {
    let db = TestDb::new(pool_with_max(&pool, 4).await).await;
    let state = HandlerGate::default();
    let handle = db.queue.enqueue(succeeds_during_abort::job(())).await.unwrap().unwrap();
    let worker = pgqueue::__test_support::worker_shutdown_timeouts(
        test_worker(db.queue.clone())
            .register_job(succeeds_during_abort)
            .state(state.clone())
            .concurrency(1)
            .shutdown_grace(Duration::from_millis(50)),
        WorkerShutdownTimeouts {
            shutdown_write: Duration::from_millis(900),
            force_finalize: Duration::from_millis(2700),
            hard_shutdown: Duration::from_millis(4500),
            shutdown_step: Duration::from_millis(600),
            retry_interval: Duration::from_millis(50),
        },
    )
    .build()
    .unwrap();
    let token = CancellationToken::new();
    let run = tokio::spawn(worker.run_until(token.clone()));
    state.started().await;
    let operator = hold_row_lock(&pool, handle.id()).await;
    token.cancel();
    wait_for_lock_waiter(&db, "%WITH requeued AS (%", "shutdown did not attempt a refund").await;
    // Past the first write's budget, and well within the force window.
    tokio::time::sleep(Duration::from_millis(1200)).await;
    operator.rollback().await.unwrap();
    tokio::time::timeout(Duration::from_secs(30), run).await.unwrap().unwrap().unwrap();
    let row = handle.fetch_job().await.unwrap();
    assert_eq!(row.status, JobStatus::Queued);
    assert_eq!(row.refunds, 1);
}

/// Each refund in a transaction of its own, a forced shutdown ran out of time with attempts still `running`, and the
/// sweeper aborted those with no attempt to spare. A slow statement stands in for the round trips to a remote database.
/// The refund they share passes over a row an operator holds, which would otherwise fail it for all of them.
#[sqlx::test(migrations = "./migrations")]
async fn test_a_forced_shutdown_refunds_every_unlocked_attempt_behind_a_small_pool(pool: PgPool) {
    const ATTEMPTS: usize = 30;
    let db = TestDb::with(pool_with_max(&pool, 2).await, |builder| builder.sweep_grace(Duration::from_secs(60))).await;
    db.queue.enqueue_batch((0..ATTEMPTS).map(|_| succeeds_during_abort::job(()))).await.unwrap();
    let worker = pgqueue::__test_support::worker_shutdown_timeouts(
        test_worker(db.queue.clone())
            .register_job(succeeds_during_abort)
            .state(HandlerGate::default())
            .concurrency(ATTEMPTS)
            .shutdown_grace(Duration::from_millis(50)),
        WorkerShutdownTimeouts {
            shutdown_write: Duration::from_millis(900),
            force_finalize: Duration::from_millis(1800),
            hard_shutdown: Duration::from_millis(3600),
            shutdown_step: Duration::from_millis(600),
            retry_interval: Duration::from_millis(50),
        },
    )
    .build()
    .unwrap();
    let token = CancellationToken::new();
    let run = tokio::spawn(worker.run_until(token.clone()));
    let count = async |status: &str| {
        sqlx::query_scalar::<_, i64>(
            "SELECT count(*) FROM pgqueue.jobs WHERE status = $1 AND max_attempts = 1 + refunds",
        )
        .bind(status)
        .fetch_one(&pool)
        .await
        .unwrap()
    };
    wait_until(Duration::from_secs(10), Duration::from_millis(20), "the jobs never started", || async {
        count("running").await == ATTEMPTS as i64
    })
    .await;
    sqlx::raw_sql(
        "CREATE FUNCTION slow_write() RETURNS trigger LANGUAGE plpgsql AS $$
         BEGIN PERFORM pg_sleep(0.15); RETURN NULL; END $$;
         CREATE TRIGGER slow_write AFTER UPDATE ON pgqueue.jobs
         FOR EACH STATEMENT EXECUTE FUNCTION slow_write();
         CREATE TABLE commit_limits (lock_timeout text);
         CREATE FUNCTION note_commit_limit() RETURNS trigger LANGUAGE plpgsql AS $$
         BEGIN INSERT INTO commit_limits VALUES (current_setting('lock_timeout')); RETURN NULL; END $$;
         CREATE CONSTRAINT TRIGGER note_commit_limit AFTER UPDATE ON pgqueue.jobs
         DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION note_commit_limit()",
    )
    .execute(&pool)
    .await
    .unwrap();

    let locked = sqlx::query_scalar("SELECT id FROM pgqueue.jobs LIMIT 1").fetch_one(&pool).await.unwrap();
    let operator = hold_row_lock(&pool, locked).await;

    token.cancel();
    tokio::time::timeout(Duration::from_secs(30), run).await.unwrap().unwrap().unwrap();
    operator.rollback().await.unwrap();
    assert_eq!(count("running").await, 1, "attempts other than the locked one were left for the sweeper to abort");
    assert_eq!(count("queued").await, ATTEMPTS as i64 - 1);
    // A commit that notifies waits for the others to finish theirs, within what is left of the shared refund's write
    // budget (900ms at most) rather than one attempt's split share of it (60ms at most).
    let limits = sqlx::query_scalar::<_, String>("SELECT DISTINCT lock_timeout FROM commit_limits")
        .fetch_all(&pool)
        .await
        .unwrap();
    assert_eq!(limits.len(), 1, "all rows share one refund transaction: {limits:?}");
    let limit_ms: u64 = limits[0]
        .strip_suffix("ms")
        .unwrap_or_else(|| panic!("expected millisecond lock_timeout, got {:?}", limits[0]))
        .parse()
        .unwrap();
    assert!((200..=900).contains(&limit_ms), "a shared refund committed within one attempt's share: got {:?}", limits);
}

/// One row the server refuses fails the shared refund of a forced shutdown, and each attempt then has to give itself
/// back.
#[sqlx::test(migrations = "./migrations")]
async fn test_a_refused_shutdown_refund_does_not_take_the_others_with_it(pool: PgPool) {
    const ATTEMPTS: usize = 8;
    let db = TestDb::new(pool_with_max(&pool, 4).await).await;
    let refused = db.queue.enqueue(succeeds_during_abort::job(())).await.unwrap().unwrap();
    db.queue.enqueue_batch((1..ATTEMPTS).map(|_| succeeds_during_abort::job(()))).await.unwrap();
    let refuse_refund = format!(
        "CREATE FUNCTION refuse_refund() RETURNS trigger LANGUAGE plpgsql AS $$
         BEGIN RAISE EXCEPTION 'refused'; END $$;
         CREATE TRIGGER refuse_refund BEFORE UPDATE ON pgqueue.jobs
         FOR EACH ROW WHEN (NEW.refunds > OLD.refunds AND OLD.id = '{}') EXECUTE FUNCTION refuse_refund()",
        refused.id()
    );
    sqlx::raw_sql(sqlx::AssertSqlSafe(refuse_refund)).execute(&pool).await.unwrap();

    let timeouts = WorkerShutdownTimeouts {
        shutdown_write: Duration::from_millis(750),
        force_finalize: Duration::from_millis(2000),
        hard_shutdown: Duration::from_millis(4000),
        shutdown_step: Duration::from_millis(750),
        retry_interval: Duration::from_millis(50),
    };
    assert_eq!(
        refunds_of_a_forced_shutdown(&pool, &db.queue, ATTEMPTS, timeouts, async || {}).await,
        ATTEMPTS as i64 - 1
    );
}

/// The shared refund runs on one connection. When that connection stops answering, the batch has to end in time to be
/// sent again on another; it used to take the whole time every attempt had, and then left each to give itself back in
/// what remained, too little for hundreds behind a small pool.
#[sqlx::test(migrations = "./migrations")]
async fn test_a_shutdown_refund_on_a_silent_connection_does_not_take_the_others_with_it(pool: PgPool) {
    const ATTEMPTS: usize = 60;
    let (relay, queue) = stalled_queue(&pool, |relay| relay.stall_statement(SHARED_REFUND)).await;
    queue.enqueue_batch((0..ATTEMPTS).map(|_| succeeds_during_abort::job(()))).await.unwrap();
    slow_down_job_updates(&pool, 60).await;

    let timeouts = WorkerShutdownTimeouts {
        shutdown_write: Duration::from_millis(900),
        force_finalize: Duration::from_millis(1650),
        hard_shutdown: Duration::from_millis(3600),
        shutdown_step: Duration::from_millis(600),
        retry_interval: Duration::from_millis(50),
    };
    assert_eq!(refunds_of_a_forced_shutdown(&pool, &queue, ATTEMPTS, timeouts, async || {}).await, ATTEMPTS as i64);
    assert!(relay.has_stalled_the_statement(), "the shutdown sent no shared refund");
}

/// The server had requeued the jobs when the connection stopped answering, and kept their rows locked for as long as it
/// let the transaction sit idle, so the refund sent again skipped every one of them.
#[sqlx::test(migrations = "./migrations")]
async fn test_a_shutdown_refund_cut_off_before_its_commit_does_not_take_the_others_with_it(pool: PgPool) {
    const ATTEMPTS: usize = 60;
    let (relay, queue) = stalled_queue(&pool, |relay| {
        relay.stall(Stall { statement: SHARED_REFUND, then: Some("COMMIT") });
    })
    .await;
    queue.enqueue_batch((0..ATTEMPTS).map(|_| succeeds_during_abort::job(()))).await.unwrap();
    slow_down_job_updates(&pool, 60).await;

    // `shutdown_write` must outlast Postgres's 1s `idle_in_transaction_session_timeout` so the stalled commit's row
    // locks have cleared before the retry batch runs, while `force_finalize - shutdown_write` (250ms) stays shorter
    // than 60 single-row updates behind 3 connections (1200ms).
    let timeouts = WorkerShutdownTimeouts {
        shutdown_write: Duration::from_millis(1750),
        force_finalize: Duration::from_millis(2000),
        hard_shutdown: Duration::from_millis(4500),
        shutdown_step: Duration::from_millis(600),
        retry_interval: Duration::from_millis(50),
    };
    assert_eq!(refunds_of_a_forced_shutdown(&pool, &queue, ATTEMPTS, timeouts, async || {}).await, ATTEMPTS as i64);
    assert!(relay.has_stalled_the_statement(), "the shutdown sent no shared refund");
}

/// A shared refund that is committed just as its connection is lost counts for each attempt it gave back. Sent again,
/// it finds none of them left, and each attempt was then reported as one the database had not confirmed. Asked about
/// one by one behind a small pool, most of them still were.
#[sqlx::test(migrations = "./migrations")]
async fn test_a_shutdown_refund_that_loses_its_reply_is_still_counted(pool: PgPool) {
    const ATTEMPTS: usize = 100;
    let (relay, queue) = relayed_queue(&pool, 1).await;
    // Even a fast server has no time to be asked about each. The first to be asked about here keeps the connection.
    relay.stall_statement(pgqueue::__test_support::RECORDED_BEFORE_SQL);
    queue.enqueue_batch((0..ATTEMPTS).map(|_| succeeds_during_abort::job(()))).await.unwrap();
    hold_commits(&pool, "OLD.status = 'running'").await;
    let (events, _recording) = crate::RecordedEvents::start("message");

    let timeouts = WorkerShutdownTimeouts {
        shutdown_step: Duration::from_millis(600),
        shutdown_write: Duration::from_millis(900),
        force_finalize: Duration::from_millis(1800),
        hard_shutdown: Duration::from_millis(3600),
        retry_interval: Duration::from_millis(50),
    };
    let (refunded, ()) =
        tokio::join!(refunds_of_a_forced_shutdown(&pool, &queue, ATTEMPTS, timeouts, async || {}), async {
            lose_replies(&pool, &relay, SilenceableRelay::cut_open_connections, 1).await;
            // Disarm `hold_commits` so any subsequent split batch commits immediately instead of blocking 30s.
            sqlx::query("DELETE FROM held_commits").execute(&pool).await.unwrap();
        },);
    assert!(!relay.has_stalled_the_statement(), "the shutdown fell back to single-row confirmation");
    assert_eq!(refunded, ATTEMPTS as i64);
    assert_eq!(queue.stats().retried, ATTEMPTS as u64);
    assert!(events.matching("job result was not confirmed by the database").is_empty());
}

/// A shared refund that lost its reply is still counted if it cannot be repeated at first and the attempt's own is
/// refused. By the time the worker tries again, its abort poll may have seen that the attempt lost its job, which was
/// to that refund.
#[sqlx::test(migrations = "./migrations")]
async fn test_a_shutdown_refund_in_doubt_is_still_counted_after_a_refused_one(pool: PgPool) {
    hold_commits(&pool, "OLD.status = 'running'").await;
    let refuse_refunds = format!(
        "CREATE SEQUENCE shared_refunds;
         CREATE SEQUENCE own_refunds;
         CREATE FUNCTION refuse_refund() RETURNS trigger LANGUAGE plpgsql AS $$
         BEGIN
             IF current_query() LIKE '%{SHARED_REFUND}%' THEN
                 IF nextval('shared_refunds') IN (2, 3) THEN
                     PERFORM pg_terminate_backend(pg_backend_pid());
                 END IF;
             ELSIF current_query() LIKE '%WITH requeued AS (%' THEN
                 IF nextval('own_refunds') = 1 THEN
                     RAISE EXCEPTION 'refused' USING ERRCODE = 'read_only_sql_transaction';
                 END IF;
             END IF;
             RETURN NULL;
         END $$;
         CREATE TRIGGER refuse_refund BEFORE UPDATE ON pgqueue.jobs FOR EACH STATEMENT EXECUTE FUNCTION refuse_refund()"
    );
    sqlx::raw_sql(sqlx::AssertSqlSafe(refuse_refunds)).execute(&pool).await.unwrap();
    for abort_poll in [Duration::from_secs(60), Duration::from_millis(50)] {
        let restart = "ALTER SEQUENCE shared_refunds RESTART; ALTER SEQUENCE own_refunds RESTART";
        sqlx::raw_sql(restart).execute(&pool).await.unwrap();
        let (relay, queue) = relayed_queue(&pool, 4).await;
        let id = queue.enqueue(errs_on_shutdown_cancellation::job(())).await.unwrap().unwrap().id();
        let probe = CancellationObservedProbe::default();
        let retry_interval =
            if abort_poll < Duration::from_secs(1) { Duration::from_secs(1) } else { Duration::from_millis(500) };
        let worker = pgqueue::__test_support::worker_shutdown_timeouts(
            test_worker(queue.clone())
                .register_job(errs_on_shutdown_cancellation)
                .state(probe.clone())
                .timers(WorkerTimers { abort: abort_poll, ..test_timers() })
                .shutdown_grace(Duration::from_secs(30)),
            // Leaves the abort poll time between two tries.
            WorkerShutdownTimeouts { retry_interval, ..WorkerShutdownTimeouts::default() },
        )
        .build()
        .unwrap();
        let (events, _recording) = crate::RecordedEvents::start("message");
        let token = CancellationToken::new();
        let run = tokio::spawn(worker.run_until(token.clone()));
        probe.started().await;
        token.cancel();
        lose_replies(&pool, &relay, SilenceableRelay::cut_open_connections, 1).await;
        tokio::time::timeout(Duration::from_secs(30), run).await.expect("worker did not stop").unwrap().unwrap();

        let row = queue.fetch_job(id).await.unwrap().unwrap();
        assert_eq!((row.status, row.refunds), (JobStatus::Queued, 1));
        let refunds = "SELECT s.last_value, o.last_value, o.is_called FROM shared_refunds s, own_refunds o";
        let refunds: (i64, i64, bool) = sqlx::query_as(refunds).fetch_one(&pool).await.unwrap();
        assert_eq!(refunds, (4, 1, true), "the refund was not refused as intended");
        if abort_poll < Duration::from_secs(1) {
            assert!(
                !events.matching("in-flight job row is no longer this attempt's").is_empty(),
                "the abort poll did not observe the superseded attempt before retry"
            );
        }
        assert_eq!(queue.stats().retried, 1, "abort poll every {abort_poll:?}");
        sqlx::query("DELETE FROM pgqueue.jobs").execute(&pool).await.unwrap();
    }
}

/// A failure that lost its reply is still counted and logged if the worker is stopped before it tries again. A shutdown
/// gives back what ended as aborted, and a refund cannot tell that the failure was recorded.
#[sqlx::test(migrations = "./migrations")]
async fn test_a_failure_in_doubt_is_still_reported_when_a_shutdown_begins(pool: PgPool) {
    hold_commits(&pool, "OLD.status = 'running'").await;
    let (relay, queue) = relayed_queue(&pool, 4).await;
    let id = queue.enqueue(gives_up_as_aborted::job(()).max_attempts(1)).await.unwrap().unwrap().id();
    let worker = pgqueue::__test_support::worker_shutdown_timeouts(
        test_worker(queue.clone()).register_job(gives_up_as_aborted).shutdown_grace(Duration::from_millis(100)),
        // Keep the retry asleep until shutdown forces it, so it can never land before `token.cancel()`.
        WorkerShutdownTimeouts { retry_interval: Duration::from_secs(60), ..WorkerShutdownTimeouts::default() },
    )
    .build()
    .unwrap();
    let (events, _recording) = crate::RecordedEvents::start("message");
    let token = CancellationToken::new();
    let run = tokio::spawn(worker.run_until(token.clone()));
    lose_replies(&pool, &relay, SilenceableRelay::cut_open_connections, 1).await;
    wait_until(Duration::from_secs(10), Duration::from_millis(5), "the write did not fail", || async {
        !events.matching("failed to finalize job; retrying").is_empty()
    })
    .await;
    token.cancel();
    assert!(events.matching("job failed").is_empty(), "the retry ran before shutdown began");
    tokio::time::timeout(Duration::from_secs(30), run).await.expect("worker did not stop").unwrap().unwrap();

    assert_eq!(queue.fetch_job(id).await.unwrap().unwrap().status, JobStatus::Failed);
    assert_eq!(queue.stats().failed, 1);
    assert_eq!(events.matching("job failed").len(), 1);
}

/// Jobs that an operator aborted just before a forced shutdown are finished under it once their refunds are refused.
/// Each used to ask first whether an earlier refund had been made, although none had gone unanswered, and hundreds of
/// them behind a small pool then found no time for the abort.
#[sqlx::test(migrations = "./migrations")]
async fn test_a_forced_shutdown_finishes_the_jobs_aborted_just_before_it(pool: PgPool) {
    const ATTEMPTS: usize = 5;
    let recorded_before = pgqueue::__test_support::RECORDED_BEFORE_SQL;
    let (relay, queue) = stalled_queue(&pool, |relay| relay.stall_statement(recorded_before)).await;
    queue.enqueue_batch((0..ATTEMPTS).map(|_| succeeds_during_abort::job(()))).await.unwrap();
    // As `Queue::abort_job` does.
    let abort = async || {
        sqlx::query("UPDATE pgqueue.jobs SET status = 'aborting', error = 'operator said stop', touched_at = now()")
            .execute(&pool)
            .await
            .unwrap();
    };
    let timeouts = WorkerShutdownTimeouts::default();
    assert_eq!(refunds_of_a_forced_shutdown(&pool, &queue, ATTEMPTS, timeouts, abort).await, 0);
    assert!(!relay.has_stalled_the_statement(), "an answered refund was asked about");
    let aborted: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM pgqueue.jobs WHERE status = 'aborted' AND error = 'operator said stop'",
    )
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(aborted, ATTEMPTS as i64);
}

/// A job deleted just before a forced shutdown was given back to nobody. It used to be reported, and counted, as
/// requeued.
#[sqlx::test(migrations = "./migrations")]
async fn test_a_forced_shutdown_does_not_count_a_deleted_job_as_requeued(pool: PgPool) {
    let db = TestDb::new(pool.clone()).await;
    db.queue.enqueue(succeeds_during_abort::job(())).await.unwrap().unwrap();
    let (events, _recording) = crate::RecordedEvents::start("message");
    let delete = async || {
        sqlx::query("DELETE FROM pgqueue.jobs").execute(&pool).await.unwrap();
    };
    refunds_of_a_forced_shutdown(&pool, &db.queue, 1, WorkerShutdownTimeouts::default(), delete).await;
    assert_eq!(db.queue.stats().retried, 0);
    assert_eq!(events.matching("job result was not confirmed by the database").len(), 1);
}

/// An attempt gives up on its refund before the worker stops waiting for its own tasks. The run used to end with the
/// last attempt all the same, and took the refund still being sent with it.
#[sqlx::test(migrations = "./migrations")]
async fn test_a_shutdown_waits_for_the_refund_being_sent(pool: PgPool) {
    let (relay, queue) = stalled_queue(&pool, |relay| relay.stall_statement(SHARED_REFUND)).await;
    queue.enqueue(succeeds_during_abort::job(())).await.unwrap();
    // Retry takes 500ms (< 2s `shutdown_write`), landing at 2000+500 = 2500ms (> 2300ms `force_finalize`, < 4.5s hard).
    slow_down_job_updates(&pool, 500).await;

    let timeouts = WorkerShutdownTimeouts {
        shutdown_step: Duration::from_millis(450),
        shutdown_write: Duration::from_millis(2000),
        force_finalize: Duration::from_millis(2300),
        hard_shutdown: Duration::from_millis(4500),
        retry_interval: Duration::from_millis(50),
    };
    assert_eq!(refunds_of_a_forced_shutdown(&pool, &queue, 1, timeouts, async || {}).await, 1);
    assert!(relay.has_stalled_the_statement(), "the shutdown sent no shared refund");
}

/// The bound on that wait runs from when the attempts are stopped, like their own. Counted from the end of the grace,
/// it was over too soon once closing the intake had outlasted a short grace, which a handler that blocks the runtime
/// does.
#[sqlx::test(migrations = "./migrations")]
async fn test_a_shutdown_slow_to_begin_still_waits_for_the_refund_being_sent(pool: PgPool) {
    let (relay, queue) = stalled_queue(&pool, |relay| relay.stall_statement(SHARED_REFUND)).await;
    queue.enqueue(blocks_on_cancellation::job(())).await.unwrap();
    // The handler blocks for 2.5s, so the retry lands at 2500+2500 = 5s, past the 4.5s counted from the grace's end.
    slow_down_job_updates(&pool, 500).await;

    let timeouts = WorkerShutdownTimeouts {
        shutdown_step: Duration::from_millis(450),
        shutdown_write: Duration::from_millis(2000),
        force_finalize: Duration::from_millis(2300),
        hard_shutdown: Duration::from_millis(4500),
        retry_interval: Duration::from_millis(50),
    };
    assert_eq!(refunds_of_a_forced_shutdown(&pool, &queue, 1, timeouts, async || {}).await, 1);
    assert!(relay.has_stalled_the_statement(), "the shutdown sent no shared refund");
}

/// With every idle connection of the pool dead, as a failover leaves them, a refund sent again on the next one was as
/// lost as the first. The pool may have no other to give either, if the rest of the application waits for it too.
#[sqlx::test(migrations = "./migrations")]
async fn test_a_shutdown_refund_gets_past_a_pool_of_silent_connections(pool: PgPool) {
    const ATTEMPTS: usize = 30;
    const CONNECTIONS: u32 = 4;
    let timeouts = WorkerShutdownTimeouts {
        shutdown_step: Duration::from_millis(600),
        shutdown_write: Duration::from_millis(900),
        force_finalize: Duration::from_millis(2600),
        hard_shutdown: Duration::from_millis(4000),
        retry_interval: Duration::from_millis(50),
    };
    let mut refunded = 0;
    // More than once, because a worker opens a connection for its refunds only once, within half a second, and a busy
    // machine can take longer.
    for name in ["first", "second", "third"] {
        let (relay, queue) = relayed_queue_named(&pool, CONNECTIONS, name).await;
        queue.enqueue_batch((0..ATTEMPTS).map(|_| succeeds_during_abort::job(()))).await.unwrap();
        let mut application = tokio::task::JoinSet::new();
        refunded = refunds_of_a_forced_shutdown(&pool, &queue, ATTEMPTS, timeouts, async || {
            relay.silence_open_connections();
            for _ in 0..CONNECTIONS {
                let relayed = queue.pool().clone();
                application.spawn(async move {
                    let _connection = relayed.acquire().await;
                    std::future::pending::<()>().await;
                });
            }
            // Lets them get in line before the refunds.
            tokio::task::yield_now().await;
        })
        .await;
        if refunded == ATTEMPTS as i64 {
            break;
        }
    }
    assert_eq!(refunded, ATTEMPTS as i64);
}

/// Each try of a stopping worker to record an outcome went to another idle connection of the pool, and all of them can
/// be silent, though a new one would have worked. A job that had finished was left `running`.
#[sqlx::test(migrations = "./migrations")]
async fn test_a_stopping_worker_records_an_outcome_past_a_pool_of_silent_connections(pool: PgPool) {
    // More than the shipped ones, for the sake of a busy machine.
    let timeouts = WorkerShutdownTimeouts {
        shutdown_write: Duration::from_secs(4),
        force_finalize: Duration::from_secs(8),
        hard_shutdown: Duration::from_secs(10),
        ..WorkerShutdownTimeouts::default()
    };
    for (name, grace) in [
        ("forced", Duration::from_millis(50)),
        ("graceful", Duration::from_secs(8)),
    ] {
        // More of them than the rest of the worker uses up meanwhile.
        let (relay, queue) = relayed_queue_named(&pool, 20, name).await;
        let id = queue.enqueue(succeeds_during_abort::job(())).await.unwrap().unwrap().id();
        let gate = HandlerGate::default();
        let worker =
            Worker::builder(queue).register_job(succeeds_during_abort).state(gate.clone()).shutdown_grace(grace);
        let worker = pgqueue::__test_support::worker_shutdown_timeouts(worker, timeouts).build().unwrap();
        let shutdown = CancellationToken::new();
        let run = tokio::spawn(worker.run_until(shutdown.clone()));
        gate.started().await;
        relay.silence_open_connections();
        gate.release();
        shutdown.cancel();
        let stopped = tokio::time::timeout(Duration::from_secs(30), run).await.expect("worker did not stop").unwrap();
        let status = sqlx::query_scalar::<_, String>("SELECT status::text FROM pgqueue.jobs WHERE id = $1").bind(id);
        assert_eq!(status.fetch_one(&pool).await.unwrap(), "complete", "{name}");
        stopped.unwrap_or_else(|error| panic!("{name}: {error}"));
    }
}

/// A statement without an answer lasts a minute, and if it held the pool's only connection, a worker stopped meanwhile
/// left the jobs that finished `running`. A dequeue also failed the run, however large the pool.
#[sqlx::test(migrations = "./migrations")]
async fn test_a_stopping_worker_gives_up_on_a_silent_statement(pool: PgPool) {
    const ABORT_POLL: &str = "SELECT j.id, j.status, j.attempts, j.worker_id,";
    const SWEEP: &str = "ORDER BY expires_at, dedupe_key, scheduled_at";
    const DUE_CRONS: &str = "LEFT JOIN pgqueue.cron_schedules s";
    for (name, connections, statement) in [
        ("dequeue", 1, DEQUEUE),
        ("dequeue-of-two", 2, DEQUEUE),
        ("abort-poll", 1, ABORT_POLL),
        ("sweep", 1, SWEEP),
        ("due-crons", 1, DUE_CRONS),
    ] {
        let (relay, queue) = relayed_queue_named(&pool, connections, name).await;
        let id = queue.enqueue(succeeds_during_abort::job(())).await.unwrap().unwrap().id();
        let gate = HandlerGate::default();
        let worker = test_worker(queue)
            .register_job(succeeds_during_abort)
            .state(gate.clone())
            .schedule_cron("0 3 1 1 *", succeeds_during_abort::job(()))
            .timers(WorkerTimers { sweep: Duration::from_millis(200), ..test_timers() })
            // One for the job and one to go on dequeuing for.
            .concurrency(2)
            .shutdown_grace(Duration::from_secs(20))
            .build()
            .unwrap();
        let shutdown = CancellationToken::new();
        let run = tokio::spawn(worker.run_until(shutdown.clone()));
        gate.started().await;
        relay.stall_statement(statement);
        relay.cut_open_connections();
        wait_until(Duration::from_secs(10), Duration::from_millis(5), "the statement was never sent", || async {
            relay.has_stalled_the_statement()
        })
        .await;
        gate.release();
        shutdown.cancel();
        let stopped = tokio::time::timeout(Duration::from_secs(40), run).await.expect("worker did not stop").unwrap();
        let status = sqlx::query_scalar::<_, String>("SELECT status::text FROM pgqueue.jobs WHERE id = $1").bind(id);
        assert_eq!(status.fetch_one(&pool).await.unwrap(), "complete", "{name}");
        stopped.unwrap_or_else(|error| panic!("{name}: {error}"));
    }
}

/// The two seconds that a stop leaves an abort poll are for its answer, and not for its turn in a busy pool. Cut off in
/// the queue each time, the polls never saw an operator's abort, and the worker waited out its grace for the job.
#[sqlx::test(migrations = "./migrations")]
async fn test_a_stopping_worker_learns_of_an_abort_through_a_busy_pool(pool: PgPool) {
    const HOLDERS: u32 = 4;
    const HELD: Duration = Duration::from_millis(400);
    let shared = pool_with_max(&pool, 1).await;
    let queue = build_abort_test_db(shared.clone()).await.queue;
    let operator = build_abort_test_db(pool).await.queue;
    let id = operator.enqueue(succeeds_during_abort::job(())).await.unwrap().unwrap().id();
    let gate = HandlerGate::default();
    let worker = test_worker(queue)
        .register_job(succeeds_during_abort)
        .state(gate.clone())
        .concurrency(1)
        .shutdown_grace(Duration::from_secs(60));
    // Shorter than anybody waits for the connection while each of the others has it once.
    let timeouts = WorkerShutdownTimeouts { shutdown_write: HELD * 2, ..WorkerShutdownTimeouts::default() };
    let worker = pgqueue::__test_support::worker_shutdown_timeouts(worker, timeouts).build().unwrap();
    let shutdown = CancellationToken::new();
    let run = tokio::spawn(worker.run_until(shutdown.clone()));
    gate.started().await;

    let mut holders = tokio::task::JoinSet::new();
    for _ in 0..HOLDERS {
        let shared = shared.clone();
        holders.spawn(async move {
            loop {
                let connection = shared.acquire().await.unwrap();
                tokio::time::sleep(HELD).await;
                drop(connection);
            }
        });
    }
    shutdown.cancel();
    tokio::time::sleep(HELD * HOLDERS).await;
    assert!(operator.abort_job(id, "operator").await.unwrap());
    // Before the job's own timeout could end it.
    let stopped = tokio::time::timeout(Duration::from_secs(20), run).await;
    stopped.expect("the worker never learned of the abort").unwrap().unwrap();
    assert_eq!(operator.fetch_job(id).await.unwrap().unwrap().status, JobStatus::Aborted);
}

/// PostgreSQL reports a session it ends as an error like any other, which passed for a refusal of the refund itself.
/// The connection it is then sent again on lacks what the pool sets its sessions up with in an `after_connect` hook,
/// such as a `SET ROLE`, and is refused for it, so the pool gets the refund back.
#[sqlx::test(migrations = "./migrations")]
async fn test_a_shutdown_refund_on_a_terminated_session_does_not_take_the_others_with_it(pool: PgPool) {
    const ATTEMPTS: usize = 40;
    let hooked = sqlx::postgres::PgPoolOptions::new()
        .max_connections(3)
        .after_connect(|connection, _| {
            Box::pin(async move {
                sqlx::raw_sql("SET pgqueue_test.ready = 'on'").execute(connection).await?;
                Ok(())
            })
        })
        .connect_with(pool.connect_options().as_ref().clone())
        .await
        .unwrap();
    let db = TestDb::new(hooked).await;
    db.queue.enqueue_batch((0..ATTEMPTS).map(|_| succeeds_during_abort::job(()))).await.unwrap();
    // So slow that the refunds sent one by one do not fit into the time there is.
    slow_down_job_updates(&pool, 500).await;
    sqlx::raw_sql(
        "CREATE SEQUENCE large_refunds;
         CREATE FUNCTION refuse_large_refunds() RETURNS trigger LANGUAGE plpgsql AS $$
         BEGIN
             IF (SELECT count(*) FROM changed WHERE refunds > 0) > 15 THEN
                 IF nextval('large_refunds') = 1 THEN
                     PERFORM pg_terminate_backend(pg_backend_pid());
                 ELSIF current_setting('pgqueue_test.ready', true) IS DISTINCT FROM 'on' THEN
                     RAISE EXCEPTION 'session was not set up' USING ERRCODE = 'insufficient_privilege';
                 END IF;
             END IF;
             RETURN NULL;
         END $$;
         CREATE TRIGGER refuse_large_refunds AFTER UPDATE ON pgqueue.jobs REFERENCING NEW TABLE AS changed
         FOR EACH STATEMENT EXECUTE FUNCTION refuse_large_refunds()",
    )
    .execute(&pool)
    .await
    .unwrap();

    let timeouts = WorkerShutdownTimeouts {
        shutdown_write: Duration::from_millis(2500),
        force_finalize: Duration::from_millis(5000),
        hard_shutdown: Duration::from_millis(7000),
        shutdown_step: Duration::from_millis(600),
        retry_interval: Duration::from_millis(50),
    };
    assert_eq!(refunds_of_a_forced_shutdown(&pool, &db.queue, ATTEMPTS, timeouts, async || {}).await, ATTEMPTS as i64);
    let large_refunds: i64 = sqlx::query_scalar("SELECT last_value FROM large_refunds").fetch_one(&pool).await.unwrap();
    // On the pool, its own connection, and the pool again. A busy machine can take too long to open that connection,
    // or split the refunds into several large batches.
    assert!(large_refunds >= 2, "the refund was not sent again");
}

/// What a relay recognizes the refund that attempts share by.
const SHARED_REFUND: &str = "AS r(id, attempts, error)";

/// A queue with a pool of three behind a relay, on which `stall` picks what to stall before the first connection opens.
async fn stalled_queue(pool: &PgPool, stall: impl FnOnce(&SilenceableRelay)) -> (SilenceableRelay, Queue) {
    let (relay, options) = SilenceableRelay::start(pool).await;
    stall(&relay);
    // Nothing prepared, so every statement carries its text for the relay to recognize.
    let options = options.statement_cache_capacity(0);
    let relayed = sqlx::postgres::PgPoolOptions::new().max_connections(3).connect_with(options).await.unwrap();
    (relay, Queue::builder("postgres://unused").pool(relayed).connect().await.unwrap())
}

/// Makes every finalization or refund update (`OLD.status = 'running'`) take as long as one does on a distant or busy
/// server, without slowing down dequeue claims (`OLD.status = 'queued'`).
async fn slow_down_job_updates(pool: &PgPool, ms: u32) {
    let slow_update = format!(
        "CREATE FUNCTION slow_update() RETURNS trigger LANGUAGE plpgsql AS $$
         BEGIN
             IF EXISTS (SELECT 1 FROM prev WHERE status = 'running') THEN
                 PERFORM pg_sleep({ms} / 1000.0);
             END IF;
             RETURN NULL;
         END $$;
         CREATE TRIGGER slow_update AFTER UPDATE ON pgqueue.jobs REFERENCING OLD TABLE AS prev
         FOR EACH STATEMENT EXECUTE FUNCTION slow_update()"
    );
    sqlx::raw_sql(sqlx::AssertSqlSafe(slow_update)).execute(pool).await.unwrap();
}

/// Holds up the commit of every transaction that changes a job as `change`, a condition on `OLD` and `NEW`, says, until
/// [`release_commits`]. The server goes through with a commit whose client is gone, and only then finds that out. After
/// half a minute it goes through with any, or one that a failed test left behind would keep the next run from starting.
pub(crate) async fn hold_commits(pool: &PgPool, change: &str) {
    let hold_commit = format!(
        "CREATE TABLE held_commits AS SELECT '0'::xid8 AS first;
         CREATE FUNCTION hold_commit() RETURNS trigger LANGUAGE plpgsql AS $$
         BEGIN
             WHILE ({change}) AND pg_current_xact_id() >= (SELECT first FROM held_commits)
                 AND clock_timestamp() < statement_timestamp() + interval '30 seconds' LOOP
                 PERFORM pg_sleep(0.01);
             END LOOP;
             RETURN NULL;
         END $$;
         CREATE CONSTRAINT TRIGGER hold_commit AFTER INSERT OR UPDATE OR DELETE ON pgqueue.jobs
         DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION hold_commit()"
    );
    sqlx::raw_sql(sqlx::AssertSqlSafe(hold_commit)).execute(pool).await.unwrap();
}

/// Lets go of the commits held up so far, and holds up only those of later transactions.
pub(crate) async fn release_commits(pool: &PgPool) {
    sqlx::query("UPDATE held_commits SET first = pg_current_xact_id()").execute(pool).await.unwrap();
}

/// Waits until [`hold_commits`] holds up `statements` different statements, and returns the server processes that make
/// them.
pub(crate) async fn wait_for_held_commits(pool: &PgPool, statements: i64) -> Vec<i32> {
    wait_for_some(Duration::from_secs(10), Duration::from_millis(5), "nothing was being committed", || async {
        let (held, processes) = sqlx::query_as::<_, (i64, Vec<i32>)>(
            "SELECT count(DISTINCT query), coalesce(array_agg(pid), '{}') FROM pg_stat_activity
             WHERE datname = current_database() AND wait_event = 'PgSleep'",
        )
        .fetch_one(pool)
        .await
        .unwrap();
        (held == statements).then_some(processes)
    })
    .await
}

/// Has the server end the session whose commit [`hold_commits`] holds up, which commits nothing, and holds up no other.
pub(crate) async fn roll_back_the_held_commit(pool: &PgPool) {
    let committing = wait_for_held_commits(pool, 1).await;
    let end = "SELECT pg_terminate_backend(pid) FROM unnest($1) AS pid";
    sqlx::query(end).bind(committing).execute(pool).await.unwrap();
    sqlx::query("DELETE FROM held_commits").execute(pool).await.unwrap();
}

/// The ways in which a commit can lose its reply: its connection is closed, or a proxy says that it lost the server.
const LOSSES: [fn(&SilenceableRelay); 2] = [
    SilenceableRelay::cut_open_connections,
    SilenceableRelay::lose_server,
];

/// Has `statements` different statements lose the replies to their commits, which go through before the client sees the
/// disconnect.
async fn lose_replies(pool: &PgPool, relay: &SilenceableRelay, loss: fn(&SilenceableRelay), statements: i64) {
    let committing = wait_for_held_commits(pool, statements).await;
    // Silence first so the commit reply never reaches the client while we wait for PostgreSQL to finish committing.
    relay.silence_open_connections();
    release_commits(pool).await;
    wait_until(Duration::from_secs(10), Duration::from_millis(5), "held commit did not finish", || async {
        sqlx::query_scalar::<_, bool>(
            "SELECT count(*) = 0 FROM pg_stat_activity WHERE pid = ANY($1) AND xact_start IS NOT NULL",
        )
        .bind(&committing)
        .fetch_one(pool)
        .await
        .unwrap()
    })
    .await;
    loss(relay);
}

/// Jobs that finished while the worker was still taking work keep their outcomes when it is stopped with the write that
/// records them on a connection that no longer answers. That write used to be given all the time there was, and then to
/// keep its connection, the only one here, from the write that replaced it.
#[sqlx::test(migrations = "./migrations")]
async fn test_a_silent_finalization_is_retried_before_a_shutdown_ends(pool: PgPool) {
    const JOBS: usize = 4;
    let (relay, options) = SilenceableRelay::start(&pool).await;
    relay.stall_statement("pgqueue.finish_batch(");
    let relayed = sqlx::postgres::PgPoolOptions::new().max_connections(1).connect_with(options).await.unwrap();
    let queue = Queue::builder("postgres://unused").pool(relayed).connect().await.unwrap();
    queue.enqueue_batch((0..JOBS).map(|_| succeeds_during_abort::job(()))).await.unwrap();
    let state = HandlerGate::default();
    let worker = pgqueue::__test_support::worker_shutdown_timeouts(
        test_worker(queue)
            .register_job(succeeds_during_abort)
            .state(state.clone())
            .concurrency(JOBS)
            .shutdown_grace(Duration::from_millis(50)),
        WorkerShutdownTimeouts {
            shutdown_write: Duration::from_millis(3000),
            force_finalize: Duration::from_millis(5000),
            hard_shutdown: Duration::from_millis(8000),
            shutdown_step: Duration::from_millis(600),
            retry_interval: Duration::from_millis(50),
        },
    )
    .build()
    .unwrap();
    let token = CancellationToken::new();
    let run = tokio::spawn(worker.run_until(token.clone()));
    for _ in 0..JOBS {
        state.started().await;
        state.release();
    }
    wait_until(Duration::from_secs(10), Duration::from_millis(10), "no outcome was written", || async {
        relay.has_stalled_the_statement()
    })
    .await;
    token.cancel();
    tokio::time::timeout(Duration::from_secs(30), run).await.expect("worker did not stop").unwrap().unwrap();

    let recorded: i64 = sqlx::query_scalar("SELECT count(*) FROM pgqueue.jobs WHERE status = 'complete'")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(recorded, JOBS as i64);
}

/// A retry in flight as the grace runs out, or begun soon after, ends early enough for another one. Given all the time
/// a forced shutdown has, a retry on a connection that no longer answered was the last, and the outcome was lost.
#[sqlx::test(migrations = "./migrations")]
async fn test_a_silent_finalization_retry_leaves_a_shutdown_time_for_another(pool: PgPool) {
    for (in_flight, aborted) in [(true, false), (false, false), (false, true)] {
        assert_a_silent_retry_is_followed_by_another(&pool, in_flight, aborted).await;
    }
}

/// `in_flight` says whether the retry begins before the grace runs out, and `aborted` whether an operator ends the job.
async fn assert_a_silent_retry_is_followed_by_another(pool: &PgPool, in_flight: bool, aborted: bool) {
    let (relay, options) = SilenceableRelay::start(pool).await;
    let relayed = sqlx::postgres::PgPoolOptions::new().max_connections(4).connect_with(options).await.unwrap();
    let queue = Queue::builder("postgres://unused").pool(relayed).connect().await.unwrap();
    let control = TestDb::new(pool.clone()).await.queue;
    let handle = control.enqueue(succeeds_during_abort::job(())).await.unwrap().unwrap();
    // Refuses the first try, so the write that goes silent is a retry.
    sqlx::raw_sql(
        "CREATE OR REPLACE FUNCTION refuse_finish() RETURNS trigger LANGUAGE plpgsql AS $$
         BEGIN RAISE EXCEPTION 'refused'; END $$;
         CREATE TRIGGER refuse_finish BEFORE UPDATE ON pgqueue.jobs
         FOR EACH ROW WHEN (NEW.status IN ('complete', 'aborted')) EXECUTE FUNCTION refuse_finish()",
    )
    .execute(pool)
    .await
    .unwrap();
    let gate = HandlerGate::default();
    let worker = pgqueue::__test_support::worker_shutdown_timeouts(
        test_worker(queue)
            .register_job(succeeds_during_abort)
            .state(gate.clone())
            .shutdown_grace(Duration::from_millis(50)),
        WorkerShutdownTimeouts {
            shutdown_write: Duration::from_millis(1500),
            force_finalize: Duration::from_millis(2500),
            hard_shutdown: Duration::from_millis(4000),
            shutdown_step: Duration::from_millis(600),
            // A retry that is not in flight waits for the grace to run out.
            retry_interval: if in_flight { Duration::from_millis(50) } else { Duration::from_secs(60) },
        },
    )
    .build()
    .unwrap();
    let health = worker.health();
    let token = CancellationToken::new();
    let run = tokio::spawn(worker.run_until(token.clone()));
    gate.started().await;
    if aborted {
        assert!(control.abort_job(handle.id(), "operator said stop").await.unwrap());
    } else {
        gate.release();
    }
    wait_until(Duration::from_secs(10), Duration::from_millis(10), "no try was refused", || async {
        health.snapshot().failures.iter().any(|failure| failure.component == WorkerComponent::Finalize)
    })
    .await;
    relay.stall_statement("WHEN 'aborting' THEN $8 OR");
    relay.cut_open_connections();
    if in_flight {
        wait_until(Duration::from_secs(10), Duration::from_millis(10), "no retry went silent", || async {
            relay.has_stalled_the_statement()
        })
        .await;
    }
    sqlx::raw_sql("DROP TRIGGER refuse_finish ON pgqueue.jobs").execute(pool).await.unwrap();
    token.cancel();
    tokio::time::timeout(Duration::from_secs(30), run).await.expect("worker did not stop").unwrap().unwrap();

    assert!(relay.has_stalled_the_statement(), "no retry went silent");
    let expected = if aborted { JobStatus::Aborted } else { JobStatus::Complete };
    assert_eq!(handle.fetch_job().await.unwrap().status, expected, "in flight: {in_flight}, aborted: {aborted}");
}

/// A connection that goes silent under one of a wait's statements costs the wait that statement. The wait used to stay
/// on it for as long as its caller would, or for good without a timeout, whatever became of the job.
#[sqlx::test(migrations = "./migrations")]
async fn test_a_wait_outlasts_a_connection_that_goes_silent_under_it(pool: PgPool) {
    let db = TestDb::new(pool.clone()).await;
    // Its read of the job, and its registration for the completion notification.
    for statement in ["pgqueue.job_outcome(", "SET awaited = true"] {
        let (relay, queue) = stalled_queue(&pool, |relay| relay.stall_statement(statement)).await;
        pgqueue::__test_support::set_io_timeout(&queue, Duration::from_millis(300));
        let handle = queue.enqueue(repro_noop::job(())).await.unwrap().unwrap();
        let id = handle.id();
        let wait = tokio::spawn(async move { handle.wait(None).await });
        wait_until(Duration::from_secs(10), Duration::from_millis(10), "the wait sent no such statement", || async {
            relay.has_stalled_the_statement()
        })
        .await;
        wait_until(Duration::from_secs(10), Duration::from_millis(10), "the wait did not register", || async {
            sqlx::query_scalar::<_, bool>("SELECT awaited FROM pgqueue.jobs WHERE id = $1")
                .bind(id)
                .fetch_one(&pool)
                .await
                .unwrap()
        })
        .await;

        let worker = test_worker(db.queue.clone())
            .register_job(repro_noop)
            .burst(true)
            .dequeue_timeout(Duration::from_millis(50))
            .build()
            .unwrap();
        worker.run_until(CancellationToken::new()).await.unwrap();
        let waited = tokio::time::timeout(Duration::from_secs(10), wait).await;
        waited.expect("the wait is still on the silent connection").unwrap().unwrap();
    }
}

/// A read that takes long is not one whose connection is gone. Cut off after the same time each time, a large result on
/// a slow connection would never reach its caller.
#[sqlx::test(migrations = "./migrations")]
async fn test_a_wait_gives_a_slow_read_more_time_each_time(pool: PgPool) {
    let db = TestDb::new(pool.clone()).await;
    let handle = db.queue.enqueue(repro_noop::job(())).await.unwrap().unwrap();
    let worker = test_worker(db.queue.clone())
        .register_job(repro_noop)
        .burst(true)
        .dequeue_timeout(Duration::from_millis(50))
        .build()
        .unwrap();
    worker.run_until(CancellationToken::new()).await.unwrap();
    sqlx::raw_sql(
        "ALTER FUNCTION pgqueue.job_outcome(uuid, text, boolean, integer) RENAME TO fast_job_outcome;
         CREATE FUNCTION pgqueue.job_outcome(uuid, text, boolean, integer)
         RETURNS TABLE (status text, attempts integer, awaited boolean, result jsonb, error text)
         LANGUAGE sql AS $$
             SELECT pg_sleep(0.5);
             SELECT * FROM pgqueue.fast_job_outcome($1, $2, $3, $4)
         $$",
    )
    .execute(&pool)
    .await
    .unwrap();
    pgqueue::__test_support::set_io_timeout(&db.queue, Duration::from_millis(100));
    pgqueue::__test_support::set_wait_poll_intervals(&db.queue, Duration::from_millis(1), Duration::from_millis(1));
    let waited = tokio::time::timeout(Duration::from_secs(10), handle.wait(None)).await;
    waited.expect("the slow read was never given enough time").unwrap();
}

/// A failover can silence every idle connection of a pool at once. SQLx pings an idle one before it hands that out, for
/// up to the pool's whole `acquire_timeout`, so each of them held up another operation for half a minute.
#[sqlx::test(migrations = "./migrations")]
async fn test_silenced_connections_hold_up_only_one_operation(pool: PgPool) {
    let own_pool = async || {
        let (relay, options) = SilenceableRelay::start(&pool).await;
        let url = sqlx::ConnectOptions::to_url_lossy(&options);
        let queue = Queue::builder(url.as_str()).connections(4, 4).connect().await.unwrap();
        (relay, queue)
    };
    let applications_pool = async || {
        let (relay, options) = SilenceableRelay::start(&pool).await;
        let limits = sqlx::postgres::PgPoolOptions::new().min_connections(4).max_connections(4);
        let relayed = limits.connect_with(options).await.unwrap();
        (relay, Queue::builder("postgres://unused").pool(relayed).connect().await.unwrap())
    };
    // 1. The queue does not wait for one of them for longer than a second, whoever made the pool, and then has the
    // others tested. Those give up their places as fast.
    for (relay, queue) in [own_pool().await, applications_pool().await] {
        relay.silence_open_connections();
        for _ in 0..5 {
            let answered = tokio::time::timeout(Duration::from_secs(8), queue.counts()).await;
            answered.expect("a silent connection held up an operation").unwrap();
        }
        let pool = queue.pool();
        wait_until(Duration::from_secs(5), Duration::from_millis(10), "a silent connection kept its place", || async {
            pool.num_idle() == pool.size() as usize
        })
        .await;
    }

    // 2. An application's own queries on the queue's pool do not wait for longer than ten seconds either.
    let select = async |queue: Queue| sqlx::query("SELECT 1").execute(queue.pool()).await.map(drop);
    let (relay, queue) = own_pool().await;
    relay.silence_open_connections();
    let read = tokio::spawn({
        let queue = queue.clone();
        async move { sqlx::query("SELECT 1").execute(queue.pool()).await.map(drop) }
    });
    // Has it wait for the answer, and then lets that wait's ten seconds pass at once.
    tokio::time::sleep(Duration::from_millis(100)).await;
    tokio::time::pause();
    for _ in 0..10 {
        tokio::time::advance(Duration::from_secs(1)).await;
    }
    tokio::time::resume();
    let answered = tokio::time::timeout(Duration::from_secs(5), read).await;
    answered.expect("the query is still on the silent connection").unwrap().unwrap();
    for _ in 0..4 {
        let answered = tokio::time::timeout(Duration::from_secs(5), select(queue.clone())).await;
        answered.expect("another silent connection held up another query").unwrap();
    }

    // 3. Nor does the first one have to wait that long to spare the others.
    let (relay, queue) = own_pool().await;
    relay.silence_open_connections();
    let abandoned = tokio::time::timeout(Duration::from_millis(1500), select(queue.clone())).await;
    abandoned.expect_err("the silent connection answered");
    for _ in 0..4 {
        let answered = tokio::time::timeout(Duration::from_secs(5), select(queue.clone())).await;
        answered.expect("another silent connection held up another query").unwrap();
    }
}

/// Nor does a silent connection keep a worker from starting: the first write of its lease took one as it was, and then
/// waited for the answer for as long as a heartbeat may take, ten seconds by default.
#[sqlx::test(migrations = "./migrations")]
async fn test_a_worker_starts_on_a_pool_of_silent_connections(pool: PgPool) {
    let (relay, queue) = relayed_queue(&pool, 4).await;
    relay.silence_open_connections();
    let worker = Worker::builder(queue).register_job(repro_noop).build().unwrap();
    let id = worker.id();
    let shutdown = CancellationToken::new();
    let run = tokio::spawn(worker.run_until(shutdown.clone()));
    wait_until(Duration::from_secs(8), Duration::from_millis(20), "the worker did not start", || async {
        let started = sqlx::query_scalar("SELECT EXISTS (SELECT FROM pgqueue.workers WHERE id = $1)").bind(id);
        started.fetch_one(&pool).await.unwrap()
    })
    .await;
    crate::stop_run(&shutdown, run).await;
}

/// A connection that was only just returned to a busy pool still counts as idle, but belongs to whoever has waited
/// longest. An operation that came by took it for one of its own that did not answer: after a second it gave up its
/// place in the queue, and had the connections of a sound pool tested.
#[sqlx::test(migrations = "./migrations")]
async fn test_an_operation_keeps_its_place_in_a_busy_pool(pool: PgPool) {
    let busy = pool_with_max(&pool, 1).await;
    let queue = Queue::builder("postgres://unused").pool(busy.clone()).connect().await.unwrap();
    // Nothing polls the turns meanwhile, so one that has come up keeps the connection where it is.
    let get_in_line = || {
        let mut turn = Box::pin(busy.acquire());
        let mut context = std::task::Context::from_waker(std::task::Waker::noop());
        assert!(turn.as_mut().poll(&mut context).is_pending(), "the connection was free");
        turn
    };
    let held = busy.acquire().await.unwrap();
    let first = get_in_line();
    drop(held);
    wait_until(Duration::from_secs(10), Duration::from_millis(5), "the connection was not returned", || async {
        busy.num_idle() == 1
    })
    .await;
    let counted = tokio::spawn(async move { queue.counts().await });
    tokio::time::sleep(Duration::from_millis(100)).await;
    let last = get_in_line();
    tokio::time::sleep(Duration::from_millis(1500)).await;
    drop(first.await.unwrap());
    let counted = tokio::time::timeout(Duration::from_secs(10), counted).await;
    counted.expect("the operation was overtaken").unwrap().unwrap();
    drop(last);
}

/// A connection can also go silent just as the pool hands it to an operation that had to wait for it. Its ping then had
/// the pool's whole `acquire_timeout`, and the operation failed.
#[sqlx::test(migrations = "./migrations")]
async fn test_a_connection_silenced_after_a_wait_for_it_holds_up_no_operation(pool: PgPool) {
    let (relay, options) = SilenceableRelay::start(&pool).await;
    let silences = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let handed_out = Arc::clone(&silences);
    let busy = sqlx::postgres::PgPoolOptions::new()
        .max_connections(1)
        .test_before_acquire(false)
        .before_acquire(move |connection, _| {
            if handed_out.swap(false, Ordering::SeqCst) {
                relay.silence_open_connections();
            }
            Box::pin(async move { sqlx::Connection::ping(connection).await.map(|()| true) })
        })
        .connect_with(options)
        .await
        .unwrap();
    let queue = Queue::builder("postgres://unused").pool(busy.clone()).connect().await.unwrap();
    let held = busy.acquire().await.unwrap();
    silences.store(true, Ordering::SeqCst);
    let counted = tokio::spawn(async move { queue.counts().await });
    tokio::time::sleep(Duration::from_millis(100)).await;
    drop(held);
    let counted = tokio::time::timeout(Duration::from_secs(10), counted).await;
    counted.expect("the silent connection held up the operation").unwrap().unwrap();
    assert!(!silences.load(Ordering::SeqCst), "no connection went silent");
}

/// Another thread can return a connection just as an operation takes a silent one, and the pool then has as many idle
/// ones as before. The operation waited for the pool's whole `acquire_timeout`, and failed.
#[sqlx::test(migrations = "./migrations")]
async fn test_a_connection_returned_meanwhile_hides_no_silent_one(pool: PgPool) {
    let (relay, options) = SilenceableRelay::start(&pool).await;
    // What the pool's hook does first, in the poll in which an operation takes an idle connection.
    let returning = Arc::new(Mutex::new(None::<std::pin::Pin<Box<dyn Future<Output = ()> + Send>>>));
    let meanwhile = Arc::clone(&returning);
    let mixed = sqlx::postgres::PgPoolOptions::new()
        .max_connections(2)
        .test_before_acquire(false)
        .before_acquire(move |connection, _| {
            let returned = meanwhile.lock().unwrap().take();
            Box::pin(async move {
                if let Some(returned) = returned {
                    returned.await;
                }
                sqlx::Connection::ping(connection).await.map(|()| true)
            })
        })
        .connect_with(options)
        .await
        .unwrap();
    let queue = Queue::builder("postgres://unused").pool(mixed.clone()).connect().await.unwrap();
    let silent = mixed.acquire().await.unwrap();
    // Not through the relay, which cannot silence it.
    mixed.set_connect_options(pool.connect_options().as_ref().clone());
    let mut sound = mixed.acquire().await.unwrap();
    drop(silent);
    wait_until(Duration::from_secs(10), Duration::from_millis(5), "the connection was not returned", || async {
        mixed.num_idle() == 1
    })
    .await;
    // The ping of its return is answered while nobody asks, so the hook finds the rest done in one poll.
    let mut returned = Box::pin(sound.return_to_pool());
    let mut context = std::task::Context::from_waker(std::task::Waker::noop());
    assert!(returned.as_mut().poll(&mut context).is_pending(), "the ping was answered at once");
    tokio::time::sleep(Duration::from_millis(200)).await;
    *returning.lock().unwrap() = Some(returned);

    relay.silence_open_connections();
    let counted = tokio::time::timeout(Duration::from_secs(10), queue.counts()).await;
    counted.expect("the silent connection held up the operation").unwrap();
    assert!(returning.lock().unwrap().is_none(), "no connection was returned meanwhile");
}

/// A pool can hold sound connections beside a silent one, such as those opened since. They stay in it.
#[sqlx::test(migrations = "./migrations")]
async fn test_only_the_silent_connections_of_a_pool_are_replaced(pool: PgPool) {
    let (relay, relayed) = SilenceableRelay::start(&pool).await;
    let mixed = sqlx::postgres::PgPoolOptions::new().max_connections(3).connect_with(relayed).await.unwrap();
    let queue = Queue::builder("postgres://unused").pool(mixed.clone()).connect().await.unwrap();
    let rests = async || {
        wait_until(Duration::from_secs(10), Duration::from_millis(5), "a connection stayed in use", || async {
            mixed.num_idle() == mixed.size() as usize
        })
        .await;
    };
    rests().await;
    let first = mixed.acquire().await.unwrap();
    while let Some(another) = mixed.try_acquire() {
        another.close().await.unwrap();
    }
    // Not through the relay, which cannot silence them.
    mixed.set_connect_options(pool.connect_options().as_ref().clone());
    let mut sound = [
        mixed.acquire().await.unwrap(),
        mixed.acquire().await.unwrap(),
    ];
    let mut kept = Vec::new();
    for connection in &mut sound {
        kept.push(backend_pid(connection).await);
    }
    // The pool hands out first what came back first.
    drop(first);
    wait_until(Duration::from_secs(10), Duration::from_millis(5), "the first connection stayed in use", || async {
        mixed.num_idle() == 1
    })
    .await;
    drop(sound);
    rests().await;

    relay.silence_open_connections();
    let answered = tokio::time::timeout(Duration::from_secs(10), queue.counts()).await;
    answered.expect("the silent connection held up the read").unwrap();
    rests().await;
    let mut held = Vec::new();
    while let Some(mut connection) = mixed.try_acquire() {
        held.push((backend_pid(&mut connection).await, connection));
    }
    assert!(kept.iter().all(|process| held.iter().any(|(pid, _)| pid == process)), "a sound connection was replaced");
}

/// The server process behind `connection`.
async fn backend_pid(connection: &mut sqlx::PgConnection) -> i32 {
    sqlx::query_scalar("SELECT pg_backend_pid()").fetch_one(connection).await.unwrap()
}

/// One call an application makes on a queue, on one of a consumer's attempts included.
type Call = fn(Queue, Arc<pgqueue::Attempt>) -> std::pin::Pin<Box<dyn Future<Output = Result<(), Error>> + Send>>;

/// The text a relay recognizes a consumer's dequeue by.
const DEQUEUE: &str = "WITH claim_lock AS";

/// Every such call that sends a statement of its own, and the text a relay recognizes that statement by.
const CALLS: [(&str, Call); 18] = [
    ("pgqueue.enqueue_keyless(", |queue, _| {
        Box::pin(async move { queue.enqueue(registration_collision_a::job(())).await.map(drop) })
    }),
    ("pgqueue.enqueue_keyed(", |queue, _| {
        Box::pin(async move { queue.enqueue(registration_collision_a::job(()).dedupe_key("one")).await.map(drop) })
    }),
    ("INSERT INTO pgqueue.jobs (", |queue, _| {
        Box::pin(async move { queue.enqueue_batch([registration_collision_a::job(())]).await.map(drop) })
    }),
    ("pgqueue.lock_and_read_dedupe_holders(", |queue, _| {
        Box::pin(async move {
            queue.enqueue_batch([registration_collision_a::job(()).dedupe_key("batched")]).await.map(drop)
        })
    }),
    ("FROM pgqueue.jobs WHERE id = $1", |queue, _| {
        Box::pin(async move { queue.fetch_job(Uuid::nil()).await.map(drop) })
    }),
    ("ORDER BY enqueued_at DESC", |queue, _| {
        Box::pin(async move { queue.jobs_page(pgqueue::JobFilter::default()).await.map(drop) })
    }),
    ("AS oldest_ready_at", |queue, _| Box::pin(async move { queue.counts().await.map(drop) })),
    ("ORDER BY started_at, id", |queue, _| {
        Box::pin(async move { queue.workers_page(pgqueue::WorkerFilter::default()).await.map(drop) })
    }),
    ("WITH doomed AS (", |queue, _| {
        Box::pin(async move { queue.purge_queued_jobs(Some("absent"), 1).await.map(drop) })
    }),
    ("AS notify_skipped", |queue, _| Box::pin(async move { queue.abort_job(Uuid::nil(), "called").await.map(drop) })),
    ("SET retried_at = now()", |queue, _| {
        Box::pin(async move { queue.retry_job(Uuid::nil(), "called").await.map(drop) })
    }),
    ("AS counted_from", |queue, _| Box::pin(async move { queue.cron_schedules().await.map(drop) })),
    ("DELETE FROM pgqueue.cron_schedules", |queue, _| {
        Box::pin(async move { queue.remove_cron_schedule("absent").await.map(drop) })
    }),
    ("INSERT INTO pgqueue.workers", |queue, _| {
        Box::pin(async move { queue.consumer(Uuid::now_v7()).heartbeat(json!({}), None, Duration::from_secs(9)).await })
    }),
    (DEQUEUE, |queue, _| Box::pin(async move { queue.consumer(Uuid::now_v7()).dequeue(1).await.map(drop) })),
    ("WITH requeued AS (", |_, attempt| Box::pin(async move { attempt.retry("called").await.map(drop) })),
    ("pgqueue.finish_batch(", |_, attempt| {
        Box::pin(async move { attempt.finish(JobStatus::Complete, None, None).await.map(drop) })
    }),
    // Sent for a row that is no longer the attempt's.
    ("FROM finished) AS finished", |_, attempt| {
        Box::pin(async move {
            attempt.finish(JobStatus::Aborted, None, None).await?;
            attempt.finish(JobStatus::Complete, None, None).await.map(drop)
        })
    }),
];

/// One attempt for [`CALLS`] to settle, of a job that may run again.
async fn claim_attempt(queue: &Queue) -> Arc<pgqueue::Attempt> {
    queue.enqueue_raw(crate::with_config("called", |config| config.max_attempts = 2)).await.unwrap();
    let consumer = leased_consumer(queue, Uuid::now_v7()).await;
    Arc::new(consumer.dequeue(1).await.unwrap().remove(0))
}

/// An application can give up on a call at any time, and does so when its connection stops answering. The call then
/// used to keep its place in the pool until the operating system gave up on the connection too, a quarter of an hour
/// later.
#[sqlx::test(migrations = "./migrations")]
async fn test_a_call_on_a_silent_connection_can_be_dropped_and_ends_by_itself(pool: PgPool) {
    let (relay, options) = SilenceableRelay::start(&pool).await;
    // Nothing prepared, so every statement carries its text for the relay to recognize.
    let options = options.statement_cache_capacity(0);
    let relayed = sqlx::postgres::PgPoolOptions::new().max_connections(1).connect_with(options).await.unwrap();
    let queue = Queue::builder("postgres://unused").pool(relayed.clone()).connect().await.unwrap();
    let attempt = claim_attempt(&queue).await;
    // The next call opens a connection, and only one opened by then has its statement stalled.
    let stall_next = async |statement| {
        relayed.acquire().await.unwrap().close().await.unwrap();
        relay.stall_statement(statement);
    };

    for (statement, call) in CALLS {
        stall_next(statement).await;
        tokio::select! {
            answered = call(queue.clone(), Arc::clone(&attempt)) => panic!("{statement} was answered: {answered:?}"),
            () = wait_until(Duration::from_secs(5), Duration::from_millis(2), "a call sent no statement", || async {
                relay.has_stalled_the_statement()
            }) => {}
        }
        let freed = tokio::time::timeout(Duration::from_secs(3), relayed.acquire()).await;
        freed.unwrap_or_else(|_| panic!("{statement}: the dropped call kept its place in the pool")).unwrap();
    }

    // Nor does a call that nobody drops wait for good. A purge, which can take long, waits for an hour.
    stall_next("WITH doomed AS (").await;
    let purging = queue.clone();
    let purge = tokio::spawn(async move { purging.purge_queued_jobs(None, 1).await });
    wait_until(Duration::from_secs(5), Duration::from_millis(2), "the purge sent no statement", || async {
        relay.has_stalled_the_statement()
    })
    .await;
    tokio::time::pause();
    tokio::time::advance(Duration::from_secs(60 * 60)).await;
    tokio::task::yield_now().await;
    assert!(!purge.is_finished(), "a purge had less than its hour");
    tokio::time::advance(Duration::from_secs(2 * 60)).await;
    tokio::time::resume();
    let failed = tokio::time::timeout(Duration::from_secs(5), purge).await.expect("a purge waits for good").unwrap();
    assert!(matches!(failed, Err(Error::Db(sqlx::Error::Io(_)))), "{failed:?}");

    pgqueue::__test_support::set_io_timeout(&queue, Duration::from_millis(50));
    pgqueue::__test_support::set_lock_timeouts(&queue, Duration::from_millis(50), Duration::from_millis(50));
    let mut unanswered = CALLS.to_vec();
    unanswered.retain(|(statement, _)| *statement != "WITH doomed AS (");
    unanswered.push(("pgqueue.enqueue_keyless(", |queue, _| {
        Box::pin(async move { queue.enqueue_and_wait(registration_collision_a::job(()), None).await })
    }));
    for (statement, call) in unanswered {
        stall_next(statement).await;
        let failed = tokio::time::timeout(Duration::from_secs(5), call(queue.clone(), Arc::clone(&attempt))).await;
        let failed = failed.unwrap_or_else(|_| panic!("{statement} waits for an answer that never comes"));
        assert!(matches!(failed, Err(Error::Db(sqlx::Error::Io(_)))), "{statement}: {failed:?}");
    }
}

/// SQLx pings a connection that goes back to its pool, and waits for the answer without a limit. One that went silent
/// just then kept its place, and a pool of one served nobody until the operating system gave up on the connection.
#[sqlx::test(migrations = "./migrations")]
async fn test_a_connection_silent_in_its_release_frees_its_place(pool: PgPool) {
    let (relay, queue) = relayed_queue(&pool, 1).await;
    queue.counts().await.unwrap();
    // The release has a task of its own, and none has run since the call returned.
    relay.silence_open_connections();
    tokio::task::yield_now().await;
    tokio::time::pause();
    tokio::time::advance(Duration::from_secs(11)).await;
    tokio::time::resume();
    let counted = tokio::time::timeout(Duration::from_secs(5), queue.counts()).await;
    counted.expect("the silent connection kept its place in the pool").unwrap();
}

/// An application's own queries on the queue's pool share its places. The limit for the queue's operations left theirs
/// out.
#[sqlx::test(migrations = "./migrations")]
async fn test_a_connection_silent_as_an_application_releases_it_frees_its_place(pool: PgPool) {
    let (relay, options) = SilenceableRelay::start(&pool).await;
    let url = sqlx::ConnectOptions::to_url_lossy(&options);
    let queue = Queue::builder(url.as_str()).connections(0, 1).connect().await.unwrap();
    let connection = queue.pool().acquire().await.unwrap();
    relay.silence_open_connections();
    drop(connection);
    tokio::task::yield_now().await;
    tokio::time::pause();
    tokio::time::advance(Duration::from_secs(61)).await;
    tokio::time::resume();
    let counted = tokio::time::timeout(Duration::from_secs(5), queue.counts()).await;
    counted.expect("the silent connection kept its place in the pool").unwrap();
}

/// Connecting a queue asks the server about its settings and its migrations, and prepares it for those it lacks. On a
/// connection that went silent, an application waited there for good instead of failing to start.
#[sqlx::test(migrations = "./migrations")]
async fn test_connecting_a_queue_on_a_silent_connection_ends_by_itself(pool: PgPool) {
    const SET_LOCK_TIMEOUT: &str = "SELECT set_config('lock_timeout'";
    const SET_SEARCH_PATH: &str = "SELECT set_config('search_path'";
    const FIND_SCHEMA: &str = "FROM pg_catalog.pg_namespace";
    for (is_migrated, statement, then) in [
        (true, "current_setting('server_version_num')", None),
        (true, "SELECT current_setting('lock_timeout')", None),
        (true, SET_LOCK_TIMEOUT, None),
        (true, FIND_SCHEMA, None),
        (true, "SELECT to_regclass('pgqueue.migrations')", None),
        (true, "FROM pgqueue.migrations", None),
        (true, SET_LOCK_TIMEOUT, Some(SET_SEARCH_PATH)),
        (true, SET_SEARCH_PATH, Some(SET_LOCK_TIMEOUT)),
        (false, "pg_advisory_lock(", None),
        (false, "pg_advisory_lock(", Some(FIND_SCHEMA)),
        (false, "CREATE SCHEMA", None),
        (false, "CREATE SCHEMA", Some(FIND_SCHEMA)),
        (false, SET_SEARCH_PATH, None),
        (false, "deadlock_timeout", None),
        (false, "deadlock_timeout", Some(SET_LOCK_TIMEOUT)),
        (false, "pg_advisory_unlock(", None),
        (false, "pg_advisory_unlock(", Some(SET_SEARCH_PATH)),
    ] {
        if !is_migrated {
            sqlx::query("DROP SCHEMA IF EXISTS pgqueue CASCADE").execute(&pool).await.unwrap();
        }
        let (relay, options) = SilenceableRelay::start(&pool).await;
        relay.stall(Stall { statement, then });
        // Nothing prepared, so every statement carries its text for the relay to recognize.
        let options = options.statement_cache_capacity(0);
        let relayed = sqlx::postgres::PgPoolOptions::new().max_connections(1).connect_lazy_with(options);
        let connect = tokio::spawn(Queue::builder("postgres://unused").pool(relayed).connect());
        wait_until(Duration::from_secs(30), Duration::from_millis(2), statement, || async {
            relay.has_stalled_the_statement()
        })
        .await;
        tokio::time::pause();
        // The wait for a migration's locks, and as long as any answer may take.
        tokio::time::advance(Duration::from_secs(30 + 61)).await;
        tokio::time::resume();
        let failed = tokio::time::timeout(Duration::from_secs(5), connect).await;
        let failed = failed.unwrap_or_else(|_| {
            panic!("{statement} waits for an answer that never comes, then: {then:?}, migrated: {is_migrated}")
        });
        let error = failed.unwrap().err();
        assert!(
            matches!(
                error,
                Some(
                    Error::Db(sqlx::Error::Io(_))
                        | Error::Migration(sqlx::migrate::MigrateError::Execute(sqlx::Error::Io(_)))
                )
            ),
            "{statement}, then: {then:?}, migrated: {is_migrated}: {error:?}"
        );
    }
}

/// PostgreSQL does not notice that a client is gone while its statement waits for a lock. If calls dropped then left
/// their sessions waiting, one long migration could use up every connection the server has. Calls that are not dropped
/// outlast the lock.
#[sqlx::test(migrations = "./migrations")]
async fn test_a_call_dropped_in_a_lock_wait_leaves_no_session_waiting(pool: PgPool) {
    let db = TestDb::new(pool_with_max(&pool, 4).await).await;
    pgqueue::__test_support::set_lock_timeouts(&db.queue, Duration::from_millis(100), Duration::from_millis(100));
    let attempt = claim_attempt(&db.queue).await;
    let holder = lock_every_table(&pool).await;
    // A dequeue gives up on a lock by itself.
    let waiting = CALLS.into_iter().filter(|(statement, _)| *statement != DEQUEUE).collect::<Vec<_>>();
    for &(statement, call) in &waiting {
        tokio::select! {
            answered = call(db.queue.clone(), Arc::clone(&attempt)) => {
                panic!("{statement} did not wait for the lock: {answered:?}")
            }
            () = wait_until(Duration::from_secs(5), Duration::from_millis(2), "a call met no lock", || async {
                lock_waiters(&pool, None).await > 0
            }) => {}
        }
        wait_until(
            Duration::from_secs(5),
            Duration::from_millis(5),
            "a dropped call left its session waiting",
            || async { lock_waiters(&pool, None).await == 0 },
        )
        .await;
    }

    let mut calls = tokio::task::JoinSet::new();
    for (statement, call) in waiting {
        let answer = call(db.queue.clone(), Arc::clone(&attempt));
        calls.spawn(async move { (statement, answer.await) });
    }
    // Several times as long as one of their waits.
    tokio::time::sleep(Duration::from_millis(500)).await;
    holder.rollback().await.unwrap();
    while let Some(answered) = calls.join_next().await {
        let (statement, answered) = answered.unwrap();
        answered.unwrap_or_else(|error| panic!("{statement} did not outlast the lock: {error}"));
    }
}

/// The longer a call has waited for a lock, the longer the server may leave it unanswered while it waits on. Two
/// minutes into a migration, that would otherwise pass for a connection that went silent.
#[sqlx::test(migrations = "./migrations")]
async fn test_a_call_outlasts_a_lock_held_for_longer_than_an_answer_may_take(pool: PgPool) {
    let db = TestDb::new(pool_with_max(&pool, 4).await).await;
    // An answer may take 1.2 seconds, and the waits for the lock take 0.1, 0.2, 0.4, 0.8, 1.6 and 3.2.
    pgqueue::__test_support::set_io_timeout(&db.queue, Duration::from_millis(200));
    pgqueue::__test_support::set_lock_timeouts(&db.queue, Duration::from_millis(100), Duration::from_millis(100));
    let holder = lock_every_table(&pool).await;
    let queue = db.queue.clone();
    let call = tokio::spawn(async move { queue.enqueue(registration_collision_a::job(())).await.map(drop) });
    tokio::time::sleep(Duration::from_millis(3500)).await;
    holder.rollback().await.unwrap();
    call.await.unwrap().expect("the call did not outlast the lock");
}

/// A batch waits for the lock of each of its dedupe keys, and others can let go of those one after the other. That
/// takes longer than the server may leave any other call unanswered.
#[sqlx::test(migrations = "./migrations")]
async fn test_a_batch_outlasts_locks_that_are_released_one_after_the_other(pool: PgPool) {
    let db = TestDb::new(pool.clone()).await;
    let (relay, options) = SilenceableRelay::start(&pool).await;
    let relayed = sqlx::postgres::PgPoolOptions::new().max_connections(1).connect_with(options).await.unwrap();
    let queue = Queue::builder("postgres://unused").pool(relayed.clone()).connect().await.unwrap();
    // Another call would fail after 1.5 seconds.
    pgqueue::__test_support::set_io_timeout(&queue, Duration::from_millis(250));
    pgqueue::__test_support::set_lock_timeouts(&queue, Duration::from_millis(250), Duration::from_millis(250));
    let keys = (0..30).map(|index| format!("key-{index}")).collect::<Vec<_>>();
    let batch = || keys.iter().map(|key| registration_collision_a::job(()).dedupe_key(key));

    let namespace = pgqueue::__test_support::dedupe_enqueue_lock_key(&db.database);
    let mut holder = pool.acquire().await.unwrap();
    // In the order in which the batch takes them.
    let locks = sqlx::query_scalar::<_, i32>(
        "SELECT id FROM (
             SELECT DISTINCT hashtext(length($2)::text || ':' || $2 || key) AS id FROM unnest($3::text[]) AS keys(key)
         ) AS locks
         CROSS JOIN LATERAL (SELECT pg_advisory_lock($1, id)) AS held
         ORDER BY id",
    )
    .bind(namespace)
    .bind(queue.name())
    .bind(&keys)
    .fetch_all(&mut *holder)
    .await
    .unwrap();
    let release = async {
        for lock in &locks {
            tokio::time::sleep(Duration::from_millis(100)).await;
            sqlx::query("SELECT pg_advisory_unlock($1, $2)")
                .bind(namespace)
                .bind(lock)
                .execute(&mut *holder)
                .await
                .unwrap();
        }
    };
    let (enqueued, ()) = tokio::join!(queue.enqueue_batch(batch()), release);
    assert_eq!(enqueued.expect("the batch did not outlast the locks").len(), keys.len());

    // The locks are no excuse for a connection that was silent before the batch asked for them.
    relayed.acquire().await.unwrap().close().await.unwrap();
    relay.stall_statement("BEGIN");
    let failed = tokio::time::timeout(Duration::from_secs(5), queue.enqueue_batch(batch())).await;
    let failed = failed.expect("the batch waited for locks it never asked for");
    assert!(matches!(failed, Err(Error::Db(sqlx::Error::Io(_)))), "{failed:?}");
}

/// An administrator can end a session, or shut the server down, and the server then says so. Some calls reported only
/// that their connection was gone, which is what their rollback had failed with.
#[sqlx::test(migrations = "./migrations")]
async fn test_a_call_reports_why_the_server_ended_its_session(pool: PgPool) {
    let db = TestDb::new(pool_with_max(&pool, 4).await).await;
    let attempt = claim_attempt(&db.queue).await;
    let _holder = lock_every_table(&pool).await;
    for (statement, call) in CALLS {
        let answer = tokio::spawn(call(db.queue.clone(), Arc::clone(&attempt)));
        wait_until(Duration::from_secs(5), Duration::from_millis(2), "a call outlived its session", || async {
            sqlx::query(
                "SELECT pg_terminate_backend(pid) FROM pg_stat_activity
                 WHERE datname = current_database() AND wait_event_type = 'Lock'",
            )
            .execute(&pool)
            .await
            .unwrap();
            answer.is_finished()
        })
        .await;
        let error = answer.await.unwrap().unwrap_err();
        let reason =
            matches!(&error, Error::Db(sqlx::Error::Database(error)) if error.code().as_deref() == Some("57P01"));
        assert!(reason, "{statement}: {error:?}");
    }
}

/// Holds every table a call of [`CALLS`] needs, as a migration does.
async fn lock_every_table(pool: &PgPool) -> sqlx::PgTransaction<'static> {
    let mut holder = pool.begin().await.unwrap();
    sqlx::raw_sql("LOCK TABLE pgqueue.jobs, pgqueue.workers, pgqueue.cron_schedules IN ACCESS EXCLUSIVE MODE")
        .execute(&mut *holder)
        .await
        .unwrap();
    holder
}

/// A large batch takes longer to send over a slow link than other calls take to be answered. Its connection was then
/// taken for one that had gone silent, on every try.
#[sqlx::test(migrations = "./migrations")]
async fn test_a_large_batch_has_time_to_be_sent_over_a_slow_link(pool: PgPool) {
    let (_relay, queue) = queue_on_a_slow_link(&pool).await;
    let started = tokio::time::Instant::now();
    queue.enqueue_batch([finalizes_by_payload::job("x".repeat(1_000_000))]).await.unwrap();
    assert!(started.elapsed() > SLOW_LINK_ANSWER_TIMEOUT, "the link was too fast to tell");
}

/// A page can hold a hundred megabytes, and its rows keep arriving for as long as the link takes. Given only as long as
/// other answers, a large page failed on every try.
#[sqlx::test(migrations = "./migrations")]
async fn test_a_large_page_has_time_to_arrive_over_a_slow_link(pool: PgPool) {
    sqlx::query(
        "INSERT INTO pgqueue.jobs (queue, name, payload)
         SELECT 'default', 'large', to_jsonb(repeat('x', 100_000)) FROM generate_series(1, 10)",
    )
    .execute(&pool)
    .await
    .unwrap();
    sqlx::query(
        "INSERT INTO pgqueue.workers (id, queue, stats, started_at, expires_at)
         SELECT gen_random_uuid(), 'default', to_jsonb(repeat('x', 100_000)), now(), now() + interval '1 hour'
         FROM generate_series(1, 10)",
    )
    .execute(&pool)
    .await
    .unwrap();
    let (relay, queue) = queue_on_a_slow_link(&pool).await;

    let started = tokio::time::Instant::now();
    let jobs = async { (queue.jobs_page(pgqueue::JobFilter::default()).await, started.elapsed()) };
    let workers = async { (queue.workers_page(pgqueue::WorkerFilter::default()).await, started.elapsed()) };
    let ((jobs, jobs_took), (workers, workers_took)) = tokio::join!(jobs, workers);
    assert_eq!((jobs.unwrap().len(), workers.unwrap().len()), (10, 10));
    assert!(jobs_took.min(workers_took) > SLOW_LINK_ANSWER_TIMEOUT, "the link was too fast to tell");

    // A connection that goes silent partway through a page still fails the call.
    let reading = queue.clone();
    let page = tokio::spawn(async move { reading.jobs_page(pgqueue::JobFilter::default()).await });
    tokio::time::sleep(Duration::from_millis(500)).await;
    relay.silence_open_connections();
    let failed = tokio::time::timeout(Duration::from_secs(10), page).await.expect("the call waits for good").unwrap();
    assert!(matches!(failed, Err(Error::Db(sqlx::Error::Io(_)))), "{failed:?}");
}

/// How long a call of [`queue_on_a_slow_link`] waits for an answer that does not begin to arrive.
const SLOW_LINK_ANSWER_TIMEOUT: Duration = Duration::from_millis(250 * 6);

/// A queue whose link passes on half a megabyte a second.
async fn queue_on_a_slow_link(pool: &PgPool) -> (SilenceableRelay, Queue) {
    let (relay, queue) = stalled_queue(pool, SilenceableRelay::slow_down_after_refusal).await;
    pgqueue::__test_support::set_io_timeout(&queue, SLOW_LINK_ANSWER_TIMEOUT / 6);
    pgqueue::__test_support::set_lock_timeouts(&queue, Duration::from_millis(50), Duration::from_millis(50));
    sqlx::query("SELECT 'refused'").execute(queue.pool()).await.unwrap();
    assert!(relay.has_slowed_down());
    (relay, queue)
}

/// A consumer that gets no answer makes the same call again, as its documentation says. Told only that the row was no
/// longer its own, it took a job it had completed for one that was aborted, and nothing counted the outcome.
#[sqlx::test(migrations = "./migrations")]
async fn test_a_consumer_recognizes_its_own_transition_after_a_lost_reply(pool: PgPool) {
    hold_commits(&pool, "OLD.status = 'running'").await;
    let (relay, queue) = relayed_queue(&pool, 2).await;
    let transitions: [(&str, Call); 2] = [
        ("finish", |_, attempt| {
            Box::pin(async move {
                assert!(attempt.finish(JobStatus::Complete, Some(json!(1)), None).await?, "it finished the job");
                Ok(())
            })
        }),
        ("retry", |_, attempt| {
            Box::pin(async move {
                assert!(attempt.retry("called").await?, "it requeued the job");
                Ok(())
            })
        }),
    ];
    for ((name, transition), loss) in
        transitions.into_iter().flat_map(|transition| LOSSES.map(|loss| (transition, loss)))
    {
        let attempt = claim_attempt(&queue).await;
        let lost = transition(queue.clone(), Arc::clone(&attempt));
        let (lost, ()) = tokio::join!(lost, lose_replies(&pool, &relay, loss, 1));
        lost.expect_err("the connection was lost before the reply");
        // The job did not fail, so that is still refused, and leaves open what became of the lost call.
        assert!(!attempt.finish(JobStatus::Failed, None, Some("called")).await.unwrap(), "{name}");
        let again = transition(queue.clone(), Arc::clone(&attempt)).await;
        again.unwrap_or_else(|error| panic!("{name}: {error}"));
        sqlx::query("DELETE FROM pgqueue.jobs").execute(&pool).await.unwrap();
    }

    // The batch leaves out a row that is locked. Then the run of a cron has a statement of its own, which records that
    // the cron succeeded. A failure of that used to count as one of the record alone in a run retried by hand, which
    // has no dedupe key.
    queue.enqueue_raw(crate::with_config("called", |_| {})).await.unwrap();
    sqlx::query("UPDATE pgqueue.jobs SET kind = 'cron'").execute(&pool).await.unwrap();
    let attempt = leased_consumer(&queue, Uuid::now_v7()).await.dequeue(1).await.unwrap().remove(0);
    let operator = hold_row_lock(&pool, attempt.job().id).await;
    let lose_reply = async {
        wait_until(Duration::from_secs(10), Duration::from_millis(10), "the finish did not wait", || async {
            crate::lock_waiters(&pool, Some("%pgqueue.finish_cron(%")).await > 0
        })
        .await;
        operator.rollback().await.unwrap();
        lose_replies(&pool, &relay, SilenceableRelay::lose_server, 1).await;
    };
    let (lost, ()) = tokio::join!(attempt.finish(JobStatus::Complete, None, None), lose_reply);
    lost.expect_err("the connection was lost before the reply");
    assert!(attempt.finish(JobStatus::Complete, None, None).await.unwrap(), "it finished the job");

    let stats = queue.stats();
    assert_eq!((stats.complete, stats.retried, stats.failed), (3, 2, 0), "each outcome counts once");
}

/// The recovery of an attempt that was dropped can lose its reply too. Made again, it found the job as it had left it
/// itself, and said that others had changed it.
#[sqlx::test(migrations = "./migrations")]
async fn test_a_dropped_attempt_is_recovered_once_after_a_lost_reply(pool: PgPool) {
    hold_commits(&pool, "OLD.status = 'running'").await;
    let (relay, queue) = relayed_queue(&pool, 1).await;
    let (resolutions, _recording) = crate::RecordedEvents::start("resolution");
    for (loss, recovered) in LOSSES.into_iter().zip(1..) {
        drop(claim_attempt(&queue).await);
        lose_replies(&pool, &relay, loss, 1).await;
        wait_until(Duration::from_secs(10), Duration::from_millis(10), "the attempt was not recovered", || async {
            resolutions.matching("").len() == recovered
        })
        .await;
        // Or the next claim could take it for its second and last attempt.
        sqlx::query("DELETE FROM pgqueue.jobs").execute(&pool).await.unwrap();
    }
    assert_eq!(resolutions.matching("Requeued").len(), LOSSES.len());
    assert_eq!(queue.stats().retried, LOSSES.len() as u64);
}

/// A consumer can drop an attempt whose outcome lost its reply. Nobody was left to hear of the outcome then, and it
/// went uncounted.
#[sqlx::test(migrations = "./migrations")]
async fn test_an_outcome_without_a_reply_is_counted_after_its_attempt_was_dropped(pool: PgPool) {
    hold_commits(&pool, "OLD.status = 'running'").await;
    let (relay, queue) = relayed_queue(&pool, 1).await;
    let (resolutions, _recording) = crate::RecordedEvents::start("resolution");
    let resolved = async |count: usize| {
        wait_until(Duration::from_secs(10), Duration::from_millis(10), "the attempt was not looked after", || async {
            resolutions.matching("").len() == count
        })
        .await;
        resolutions.matching("").pop().unwrap()
    };
    let outcomes = [
        ("Complete", false),
        // A consumer may fall back to an abort first, which is refused then.
        ("Complete", true),
        ("Failed", false),
        ("Aborted", false),
        ("Queued", false),
    ];
    for ((outcome, falls_back), count) in outcomes.into_iter().zip(1..) {
        let attempt = claim_attempt(&queue).await;
        let transition = async {
            match outcome {
                "Complete" => attempt.finish(JobStatus::Complete, None, None).await,
                "Failed" => attempt.finish(JobStatus::Failed, None, Some("called")).await,
                "Aborted" => attempt.finish(JobStatus::Aborted, None, None).await,
                _ => attempt.retry("called").await,
            }
        };
        let (lost, ()) = tokio::join!(transition, lose_replies(&pool, &relay, LOSSES[0], 1));
        lost.expect_err("the connection was lost before the reply");
        if falls_back {
            assert!(!attempt.finish(JobStatus::Aborted, None, None).await.unwrap());
        }
        drop(attempt);
        assert_eq!(resolved(count).await, format!("Recorded({outcome})"));
        sqlx::query("DELETE FROM pgqueue.jobs").execute(&pool).await.unwrap();
    }

    // One that was rolled back does not count, not even when the job has been claimed again since.
    let attempt = claim_attempt(&queue).await;
    let transition = attempt.finish(JobStatus::Complete, None, None);
    let (lost, ()) = tokio::join!(transition, roll_back_the_held_commit(&pool));
    lost.expect_err("the server ended the session");
    sqlx::query("UPDATE pgqueue.jobs SET attempts = attempts + 1").execute(&pool).await.unwrap();
    drop(attempt);
    assert_eq!(resolved(outcomes.len() + 1).await, "Unchanged");

    let stats = queue.stats();
    assert_eq!((stats.complete, stats.failed, stats.aborted, stats.retried), (2, 1, 1, 1), "each outcome counts once");
}

/// A claim fails the jobs it cannot read, and can lose the reply to that. They then went uncounted, because no later
/// claim finds them.
#[sqlx::test(migrations = "./migrations")]
async fn test_unreadable_jobs_of_a_lost_claim_are_counted(pool: PgPool) {
    hold_commits(&pool, "NEW.status = 'failed'").await;
    let (relay, queue) = relayed_queue(&pool, 1).await;
    // Nested past what serde_json reads, which PostgreSQL stores all the same.
    let unreadable = "INSERT INTO pgqueue.jobs (queue, name, payload)
                      VALUES ('default', 'unreadable', (repeat('[', 200) || repeat(']', 200))::jsonb)";
    let claim = async || pgqueue::__test_support::dequeue(&queue, 1, Uuid::now_v7()).await;
    for (loss, failed) in LOSSES.into_iter().zip(1..) {
        sqlx::query(unreadable).execute(&pool).await.unwrap();
        let (lost, ()) = tokio::join!(claim(), lose_replies(&pool, &relay, loss, 1));
        lost.expect_err("the connection was lost before the reply");
        wait_until(Duration::from_secs(10), Duration::from_millis(10), "the job was not counted", || async {
            queue.stats().failed == failed
        })
        .await;
    }

    // A claim that was rolled back failed nothing, so the next one finds the job again.
    sqlx::query(unreadable).execute(&pool).await.unwrap();
    let (lost, ()) = tokio::join!(claim(), roll_back_the_held_commit(&pool));
    lost.expect_err("the server ended the session");
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert_eq!(queue.stats().failed, 2, "a job that did not fail was counted");
    assert!(claim().await.unwrap().is_empty());
    assert_eq!(queue.stats().failed, 3);
}

/// The server can end the session of a recovery in the middle of its commit, which then gave no job back. Only a
/// recovery that did is over when its reply is lost.
#[sqlx::test(migrations = "./migrations")]
async fn test_a_recovery_that_was_rolled_back_is_made_again(pool: PgPool) {
    hold_commits(&pool, "OLD.status = 'running'").await;
    let control = TestDb::new(pool.clone()).await.queue;
    let (relay, queue) = relayed_queue(&pool, 1).await;
    let given_back = async |id: Uuid, refunds: i32| {
        roll_back_the_held_commit(&pool).await;
        wait_until(Duration::from_secs(10), Duration::from_millis(10), "the job was not given back", || async {
            control.fetch_job(id).await.unwrap().unwrap().status == JobStatus::Queued
        })
        .await;
        assert_eq!(control.fetch_job(id).await.unwrap().unwrap().refunds, refunds);
        sqlx::query("DELETE FROM pgqueue.jobs").execute(&pool).await.unwrap();
        sqlx::query("INSERT INTO held_commits VALUES ('0')").execute(&pool).await.unwrap();
    };

    for asks_during_the_commit in [false, true] {
        let attempt = claim_attempt(&queue).await;
        let id = attempt.job().id;
        drop(attempt);
        if asks_during_the_commit {
            wait_for_held_commits(&pool, 1).await;
            relay.cut_open_connections();
            wait_until(Duration::from_secs(10), Duration::from_millis(10), "the recovery did not ask", || async {
                sqlx::query_scalar::<_, bool>(
                    "SELECT count(*) > 0 FROM pg_stat_activity
                     WHERE datname = current_database() AND state = 'idle' AND query LIKE 'SELECT pg_xact_status(%'",
                )
                .fetch_one(&pool)
                .await
                .unwrap()
            })
            .await;
        }
        given_back(id, 0).await;
    }

    queue.enqueue(counts::job(())).await.unwrap().unwrap();
    let worker_id = Uuid::now_v7();
    let lost = pgqueue::__test_support::dequeue(&queue, 1, worker_id).await.unwrap().remove(0);
    let claims = [(lost.id, lost.attempts, lost.started_at)];
    pgqueue::__test_support::drop_armed_dequeue_claim_guard(&queue, worker_id, &claims);
    given_back(lost.id, 1).await;
}

/// The recovery of a lost claim finishes the jobs that were aborted since, and can lose its own reply. They then went
/// uncounted.
#[sqlx::test(migrations = "./migrations")]
async fn test_an_aborted_job_of_a_lost_claim_is_counted_after_a_lost_reply(pool: PgPool) {
    hold_commits(&pool, "OLD.status = 'aborting'").await;
    let control = TestDb::new(pool.clone()).await.queue;
    let (relay, queue) = relayed_queue(&pool, 1).await;
    let (events, _recording) = crate::RecordedEvents::start("message");
    for (loss, recovered) in LOSSES.into_iter().zip(1..) {
        let worker_id = Uuid::now_v7();
        control.enqueue(counts::job(())).await.unwrap().unwrap();
        let lost = pgqueue::__test_support::dequeue(&control, 1, worker_id).await.unwrap().remove(0);
        assert!(control.abort_job(lost.id, "operator").await.unwrap());
        let claims = [(lost.id, lost.attempts, lost.started_at)];
        pgqueue::__test_support::drop_armed_dequeue_claim_guard(&queue, worker_id, &claims);
        lose_replies(&pool, &relay, loss, 1).await;
        wait_until(Duration::from_secs(10), Duration::from_millis(10), "the claim was not recovered", || async {
            events.matching("resolved unacknowledged dequeue claims").len() == recovered
        })
        .await;
        assert_eq!(control.fetch_job(lost.id).await.unwrap().unwrap().status, JobStatus::Aborted);
    }
    assert_eq!(queue.stats().aborted, LOSSES.len() as u64);
}

/// Two calls that finish an attempt at the same time are not one call made again: only one of them finishes it. Both
/// said that they had, and the outcome counted twice.
#[sqlx::test(migrations = "./migrations")]
async fn test_a_transition_is_reported_to_one_caller(pool: PgPool) {
    hold_commits(&pool, "OLD.status = 'running'").await;
    let db = TestDb::new(pool_with_max(&pool, 4).await).await;
    let attempt = claim_attempt(&db.queue).await;
    let finish = async || attempt.finish(JobStatus::Complete, None, None).await.unwrap();
    let release = async {
        // The second call goes on to wait for the row once its batch has left that out.
        wait_for_held_commits(&pool, 1).await;
        wait_for_lock_waiter(&db, "%WITH candidate AS (%", "the second call did not wait").await;
        release_commits(&pool).await;
    };
    let (first, second, ()) = tokio::join!(finish(), finish(), release);
    assert_ne!(first, second, "one call finished the attempt");
    assert!(!finish().await, "a call after both had been answered finished it once more");
    assert_eq!(db.queue.stats().complete, 1);

    // Dropped before it was answered, a call is made again.
    let attempt = claim_attempt(&db.queue).await;
    let finish = async || attempt.finish(JobStatus::Complete, None, None).await.unwrap();
    tokio::select! {
        finished = finish() => panic!("the held commit was answered: {finished}"),
        _ = wait_for_held_commits(&pool, 1) => release_commits(&pool).await,
    }
    assert!(finish().await, "the call did not recognize what it had done");
    assert_eq!(db.queue.stats().complete, 2);
}

/// An outcome that is committed just as its connection is lost is reported once the next try finds it on the row, even
/// when the job has run again since. That try was only refused, so nothing counted the outcome, and a failed job never
/// logged the line that alerts match.
#[sqlx::test(migrations = "./migrations")]
async fn test_an_outcome_recorded_on_a_lost_connection_is_still_reported(pool: PgPool) {
    hold_commits(&pool, "OLD.status = 'running'").await;
    for loss in LOSSES {
        assert_a_lost_outcome_is_reported(&pool, loss).await;
    }
}

async fn assert_a_lost_outcome_is_reported(pool: &PgPool, loss: fn(&SilenceableRelay)) {
    let db = TestDb::with(pool.clone(), |builder| builder.sweep_grace(Duration::from_secs(60))).await;
    let completes = db.queue.enqueue(succeeds_during_abort::job(())).await.unwrap().unwrap();
    let fails = db.queue.enqueue(fails_during_abort::job(())).await.unwrap().unwrap();
    let retries = db.queue.enqueue(fails_as_sweeper_marks::job(())).await.unwrap().unwrap();
    // As one that was retried by hand, it has no dedupe key.
    let cron_run = db.queue.enqueue(succeeds_during_abort::job(())).await.unwrap().unwrap();
    sqlx::query("UPDATE pgqueue.jobs SET kind = 'cron' WHERE id = $1").bind(cron_run.id()).execute(pool).await.unwrap();
    let (relay, queue) = relayed_queue(pool, 4).await;
    let gate = HandlerGate::default();
    let worker = pgqueue::__test_support::worker_shutdown_timeouts(
        test_worker(queue.clone())
            .register_job(succeeds_during_abort)
            .register_job(fails_during_abort)
            .register_job(fails_as_sweeper_marks)
            .state(gate.clone())
            .concurrency(4),
        WorkerShutdownTimeouts { retry_interval: Duration::from_millis(50), ..WorkerShutdownTimeouts::default() },
    )
    .build()
    .unwrap();
    let worker_id = worker.id();
    let (events, _recording) = crate::RecordedEvents::start("message");
    let token = CancellationToken::new();
    let run = tokio::spawn(worker.run_until(token.clone()));
    for _ in 0..4 {
        gate.started().await;
    }
    for _ in 0..4 {
        gate.release();
    }
    // The finishes share a statement, and the retry has one of its own.
    lose_replies(pool, &relay, loss, 2).await;
    wait_until(Duration::from_secs(15), Duration::from_millis(20), "an outcome was not counted", || async {
        // The job that runs again is committed too, and so is whatever had to wait for its turn.
        release_commits(pool).await;
        let stats = queue.stats();
        (stats.complete, stats.failed, stats.retried) == (3, 1, 1)
    })
    .await;
    assert_eq!(events.matching("job failed").len(), 1);
    assert_eq!(events.matching("job attempt failed; retrying").len(), 1);
    assert!(events.matching("job result was not confirmed by the database").is_empty());
    wait_until(Duration::from_secs(10), Duration::from_millis(20), "the worker did not count an outcome", || async {
        // Its lease can lapse for a moment on a busy machine.
        list_workers(&db.queue).await.iter().filter(|worker| worker.id == worker_id).any(|worker| {
            let count = |outcome: &str| worker.stats[outcome].as_i64();
            (count("complete"), count("failed"), count("retried")) == (Some(3), Some(1), Some(1))
        })
    })
    .await;
    stop_run(&token, run).await;
    let stats = queue.stats();
    assert_eq!((stats.complete, stats.failed, stats.retried, stats.aborted), (3, 1, 1, 0));
    for (id, status, attempts) in [
        (completes.id(), JobStatus::Complete, 1),
        (cron_run.id(), JobStatus::Complete, 1),
        (fails.id(), JobStatus::Failed, 1),
        (retries.id(), JobStatus::Complete, 2),
    ] {
        let row = db.queue.fetch_job(id).await.unwrap().unwrap();
        assert_eq!((row.status, row.attempts), (status, attempts));
    }
}

/// What a worker records for an outcome that is refused, because an operator aborted the job or left it no attempt to
/// retry with, is reported even if the reply to it is lost. It used to pass for the work of another worker, or for the
/// refused outcome if the job was not kept.
#[sqlx::test(migrations = "./migrations")]
async fn test_a_fallback_outcome_that_loses_its_reply_is_still_reported(pool: PgPool) {
    const ABORT: &str = "status = 'aborting', error = 'operator said stop', touched_at = now()";
    hold_commits(&pool, "OLD.status = 'aborting' OR NEW.status = 'failed'").await;
    let db = TestDb::with(pool.clone(), |builder| builder.sweep_grace(Duration::from_secs(60))).await;
    let (relay, queue) = relayed_queue(&pool, 4).await;
    let gate = HandlerGate::default();
    let quiet = Duration::from_secs(60);
    let worker = pgqueue::__test_support::worker_shutdown_timeouts(
        test_worker(queue.clone())
            .register_job(succeeds_during_abort)
            .register_job(fails_as_sweeper_marks)
            .state(gate.clone())
            // Only its refused write tells the worker of the abort.
            .timers(WorkerTimers { abort: quiet, sweep: quiet, ..test_timers() })
            .concurrency(1),
        WorkerShutdownTimeouts { retry_interval: Duration::from_millis(50), ..WorkerShutdownTimeouts::default() },
    )
    .build()
    .unwrap();
    let (events, _recording) = crate::RecordedEvents::start("message");
    let token = CancellationToken::new();
    let run = tokio::spawn(worker.run_until(token.clone()));

    let (mut aborted, mut failed) = (0, 0);
    for loss in LOSSES {
        let unkept = JobRetention::DeleteImmediately;
        let retries = db.queue.enqueue(fails_as_sweeper_marks::job(())).await;
        let retries_unkept = db.queue.enqueue(fails_as_sweeper_marks::job(()).failed_retention(unkept)).await;
        let succeeds_unkept = db.queue.enqueue(succeeds_during_abort::job(()).failed_retention(unkept)).await;
        let lowered = db.queue.enqueue(fails_as_sweeper_marks::job(())).await;
        for (id, change) in [
            (retries.unwrap().unwrap().id(), ABORT),
            (retries_unkept.unwrap().unwrap().id(), ABORT),
            (succeeds_unkept.unwrap().unwrap().id(), ABORT),
            (lowered.unwrap().unwrap().id(), "max_attempts = 1"),
        ] {
            gate.started().await;
            let change = format!("UPDATE pgqueue.jobs SET {change} WHERE id = $1 AND status = 'running'");
            let changed = sqlx::query(sqlx::AssertSqlSafe(&*change)).bind(id).execute(&pool).await.unwrap();
            assert_eq!(changed.rows_affected(), 1, "the jobs ran in another order");
            gate.release();
            lose_replies(&pool, &relay, loss, 1).await;
            if change.contains(ABORT) {
                aborted += 1;
            } else {
                failed += 1;
            }
            wait_until(Duration::from_secs(15), Duration::from_millis(20), "the outcome was not counted", || async {
                let stats = queue.stats();
                (stats.aborted, stats.failed) == (aborted, failed)
            })
            .await;
        }
    }
    stop_run(&token, run).await;
    let stats = queue.stats();
    assert_eq!((stats.aborted, stats.failed, stats.retried, stats.complete), (6, 2, 0, 0));
    assert_eq!(events.matching("job aborted").len(), 6);
    assert_eq!(events.matching("job failed").len(), 2);
    for wrong in [
        "elsewhere",
        "job attempt failed",
        "job result was not confirmed",
    ] {
        assert_eq!(events.matching(wrong), Vec::<String>::new());
    }
}

/// Finished jobs share a batch, but not one whose connection has stopped answering: the jobs after it go out on
/// another.
#[sqlx::test(migrations = "./migrations")]
async fn test_a_silent_finish_batch_does_not_hold_up_the_jobs_after_it(pool: PgPool) {
    let db = TestDb::new(pool.clone()).await;
    let (relay, options) = SilenceableRelay::start(&pool).await;
    relay.stall_statement("pgqueue.finish_batch(");
    let relayed = sqlx::postgres::PgPoolOptions::new().max_connections(4).connect_with(options).await.unwrap();
    let queue = Queue::builder("postgres://unused").pool(relayed).connect().await.unwrap();
    db.queue.enqueue(repro_noop::job(())).await.unwrap().unwrap();
    let worker = pgqueue::__test_support::worker_shutdown_timeouts(
        // With the shipped deadline, the silent batch goes on for longer than the next job is waited for.
        test_worker(queue).register_job(repro_noop).shutdown_grace(Duration::ZERO),
        WorkerShutdownTimeouts {
            shutdown_write: Duration::from_millis(200),
            force_finalize: Duration::from_millis(400),
            hard_shutdown: Duration::from_millis(800),
            shutdown_step: Duration::from_millis(200),
            retry_interval: Duration::from_millis(50),
        },
    )
    .build()
    .unwrap();
    let token = CancellationToken::new();
    let run = tokio::spawn(worker.run_until(token.clone()));
    wait_until(Duration::from_secs(10), Duration::from_millis(10), "no outcome was written", || async {
        relay.has_stalled_the_statement()
    })
    .await;

    let next = db.queue.enqueue(repro_noop::job(())).await.unwrap().unwrap();
    assert_eq!(wait_terminal(&db.queue, next.id(), 10).await.status, JobStatus::Complete);
    stop_run(&token, run).await;
}

/// A stopping worker's write gives the server a second to hear its `COMMIT`. A worker that is not stopping keeps the
/// usual half minute for a write it retries: handlers that block its runtime for over a second at a time hold up every
/// `COMMIT` that long, and a finished job was never recorded.
#[sqlx::test(migrations = "./migrations")]
async fn test_only_a_stopping_worker_shortens_the_wait_for_its_commit(pool: PgPool) {
    let db = TestDb::with(pool_with_max(&pool, 6).await, |builder| builder.sweep_grace(Duration::from_secs(60))).await;
    crate::record_idle_bounds(&pool).await;
    // Fail the initial finish (batch + single-row fallback) and retry writes immediately so the committed writes below
    // are always retries, without waiting out the 2s worker lock timeout.
    sqlx::raw_sql(
        "CREATE SEQUENCE fail_complete;
         CREATE SEQUENCE fail_retry;
         CREATE FUNCTION fail_initial_writes() RETURNS trigger LANGUAGE plpgsql AS $$
         BEGIN
             IF NEW.status = 'complete' AND nextval('fail_complete') <= 2 THEN
                 RAISE EXCEPTION 'injected finish failure';
             ELSIF NEW.status = 'queued' AND nextval('fail_retry') <= 1 THEN
                 RAISE EXCEPTION 'injected retry failure';
             END IF;
             RETURN NEW;
         END $$;
         CREATE TRIGGER fail_initial_writes BEFORE UPDATE ON pgqueue.jobs
         FOR EACH ROW WHEN (OLD.status = 'running' AND NEW.status IS DISTINCT FROM OLD.status)
         EXECUTE FUNCTION fail_initial_writes()",
    )
    .execute(&pool)
    .await
    .unwrap();

    for stopping in [false, true] {
        sqlx::raw_sql(
            "DELETE FROM pgqueue.jobs;
             ALTER SEQUENCE fail_complete RESTART WITH 1;
             ALTER SEQUENCE fail_retry RESTART WITH 1;",
        )
        .execute(&pool)
        .await
        .unwrap();
        crate::idle_bounds_seen(&pool).await;
        // One attempt to finish and one to retry, which are recorded by different statements.
        let finished = db.queue.enqueue(succeeds_during_abort::job(())).await.unwrap().unwrap().id();
        let retried = db.queue.enqueue(fails_after_release::job(())).await.unwrap().unwrap().id();
        let state = HandlerGate::default();
        let worker = pgqueue::__test_support::worker_shutdown_timeouts(
            test_worker(db.queue.clone())
                .register_job(succeeds_during_abort)
                .register_job(fails_after_release)
                .state(state.clone())
                .concurrency(2)
                .shutdown_grace(Duration::from_secs(10)),
            WorkerShutdownTimeouts { retry_interval: Duration::from_millis(50), ..WorkerShutdownTimeouts::default() },
        )
        .build()
        .unwrap();
        let worker_id = worker.id();
        let (events, recording) = crate::RecordedEvents::start("message");
        let token = CancellationToken::new();
        let run = tokio::spawn(worker.run_until(token.clone()));
        for _ in 0..2 {
            state.started().await;
        }
        if stopping {
            token.cancel();
            crate::wait_for_worker_intake_closed(&db, worker_id).await;
        }
        for _ in 0..2 {
            state.release();
        }
        wait_until(Duration::from_secs(10), Duration::from_millis(10), "a first try did not fail", || async {
            events.matching("failed to finalize job; retrying").len() >= 2
        })
        .await;
        drop(recording);
        wait_until(Duration::from_secs(10), Duration::from_millis(10), "an outcome was not recorded", || async {
            let recorded: i64 = sqlx::query_scalar(
                "SELECT count(*) FROM pgqueue.jobs
                 WHERE (id = $1 AND status = 'complete') OR (id = $2 AND error IS NOT NULL)",
            )
            .bind(finished)
            .bind(retried)
            .fetch_one(&pool)
            .await
            .unwrap();
            recorded == 2
        })
        .await;
        let seen = crate::idle_bounds_seen(&pool).await;
        let shortened = seen.iter().filter(|(writer, setting)| writer == "UPDATE jobs" && setting == "1s").count();
        assert_eq!(shortened, if stopping { 2 } else { 0 }, "{seen:?}");
        token.cancel();
        tokio::time::timeout(Duration::from_secs(15), run).await.expect("worker did not stop").unwrap().unwrap();
    }
}

#[pgqueue::job(max_attempts = 1, timeout_ms = 30_000)]
async fn returns_a_megabyte(_: (), state: JobState<HandlerGate>) -> anyhow::Result<String> {
    state.0.park().await;
    // At 500 KB/s this takes ~1.2s+ to upload, clearing Postgres's 1s stopping `idle_in_transaction_session_timeout`.
    Ok("x".repeat(600_000))
}

/// A job that ends during the shutdown grace keeps its outcome however long its result takes to reach the server. The
/// short time a shutdown gives a write to commit also ran while the write was being sent, so a result that took more
/// than a second to upload ended its session, try after try, and the job was left `running`. The first write, a batch,
/// commits itself, so the server refuses that one here.
#[sqlx::test(migrations = "./migrations")]
async fn test_a_result_that_is_slow_to_upload_is_recorded_during_a_shutdown(pool: PgPool) {
    let (relay, options) = SilenceableRelay::start(&pool).await;
    relay.slow_down_after_refusal();
    let relayed = sqlx::postgres::PgPoolOptions::new().max_connections(3).connect_with(options).await.unwrap();
    let queue = Queue::builder("postgres://unused").pool(relayed).connect().await.unwrap();
    let id = queue.enqueue(returns_a_megabyte::job(())).await.unwrap().unwrap().id();
    sqlx::raw_sql(
        "CREATE SEQUENCE outcomes;
         CREATE FUNCTION refuse_first_outcome() RETURNS trigger LANGUAGE plpgsql AS $$
         BEGIN
             IF nextval('outcomes') = 1 THEN RAISE EXCEPTION 'refused'; END IF;
             RETURN NEW;
         END $$;
         CREATE TRIGGER refuse_first_outcome BEFORE UPDATE ON pgqueue.jobs
         FOR EACH ROW WHEN (NEW.status = 'complete') EXECUTE FUNCTION refuse_first_outcome()",
    )
    .execute(&pool)
    .await
    .unwrap();
    let state = HandlerGate::default();
    let worker = pgqueue::__test_support::worker_shutdown_timeouts(
        test_worker(queue)
            .register_job(returns_a_megabyte)
            .state(state.clone())
            .shutdown_grace(Duration::from_secs(15)),
        WorkerShutdownTimeouts { retry_interval: Duration::from_millis(50), ..WorkerShutdownTimeouts::default() },
    )
    .build()
    .unwrap();
    let token = CancellationToken::new();
    let run = tokio::spawn(worker.run_until(token.clone()));
    state.started().await;
    token.cancel();
    state.release();
    tokio::time::timeout(Duration::from_secs(30), run).await.expect("worker did not stop").unwrap().unwrap();

    assert!(relay.has_slowed_down(), "the single-row fallback upload was not throttled");
    let status: String = sqlx::query_scalar("SELECT status::text FROM pgqueue.jobs WHERE id = $1")
        .bind(id)
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(status, "complete");
}

/// Jobs that end together once the worker is stopped are recorded together. One transaction each, thousands behind a
/// small pool outlasted the shutdown, and finished jobs were left `running` for the sweeper to abort.
#[sqlx::test(migrations = "./migrations")]
async fn test_jobs_that_finish_during_the_shutdown_grace_are_recorded_together(pool: PgPool) {
    const JOBS: usize = 100;
    let db = TestDb::new(pool_with_max(&pool, 4).await).await;
    // A grace that leaves little time splits it among the pending writes, which must not split the batch as well.
    for grace in [Duration::from_secs(15), Duration::from_millis(1500)] {
        db.queue.enqueue_batch((0..JOBS).map(|_| finishes_on_cancellation::job(()))).await.unwrap();
        let state = HandlerGate::default();
        let worker = test_worker(db.queue.clone())
            .register_job(finishes_on_cancellation)
            .state(state.clone())
            .concurrency(JOBS)
            .shutdown_grace(grace)
            .build()
            .unwrap();
        let token = CancellationToken::new();
        let run = tokio::spawn(worker.run_until(token.clone()));
        for _ in 0..JOBS {
            state.started().await;
        }
        token.cancel();
        tokio::time::timeout(Duration::from_secs(25), run).await.expect("worker did not stop").unwrap().unwrap();

        let (recorded, transactions) = sqlx::query_as::<_, (i64, i64)>(
            "WITH finished AS (DELETE FROM pgqueue.jobs RETURNING OLD.status, OLD.xmin::text AS writer)
             SELECT count(*) FILTER (WHERE status = 'complete'), count(DISTINCT writer) FROM finished",
        )
        .fetch_one(&pool)
        .await
        .unwrap();
        assert_eq!(recorded, JOBS as i64);
        assert!(transactions <= 20, "{JOBS} outcomes took {transactions} transactions with a grace of {grace:?}");
    }
}

/// One connection that stopped answering held the batch it was sent, up to 64 finished jobs, until the grace had run
/// out, and the time left was too little to record them one by one behind a small pool.
#[sqlx::test(migrations = "./migrations")]
async fn test_a_silent_finish_batch_leaves_its_jobs_time_to_be_recorded_one_by_one(pool: PgPool) {
    const JOBS: usize = 24;
    let (relay, queue) = stalled_queue(&pool, |relay| relay.stall_statement("pgqueue.finish_batch(")).await;
    queue.enqueue_batch((0..JOBS).map(|_| finishes_on_cancellation::job(()))).await.unwrap();
    let state = HandlerGate::default();
    let worker = pgqueue::__test_support::worker_shutdown_timeouts(
        test_worker(queue)
            .register_job(finishes_on_cancellation)
            .state(state.clone())
            .concurrency(JOBS)
            .timers(WorkerTimers::default())
            // The stalled batch is given up halfway through the grace, which leaves the other half to record the jobs,
            // several times what they need on an idle machine. The force window alone is too short for all of them.
            .shutdown_grace(Duration::from_secs(4)),
        WorkerShutdownTimeouts {
            shutdown_write: Duration::from_millis(250),
            force_finalize: Duration::from_millis(400),
            hard_shutdown: Duration::from_millis(1500),
            shutdown_step: Duration::from_millis(200),
            retry_interval: Duration::from_millis(50),
        },
    )
    .build()
    .unwrap();
    let token = CancellationToken::new();
    let run = tokio::spawn(worker.run_until(token.clone()));
    for _ in 0..JOBS {
        state.started().await;
    }
    slow_down_job_updates(&pool, 50).await;
    stop_run(&token, run).await;

    assert!(relay.has_stalled_the_statement(), "the outcomes were not sent in a batch");
    let recorded: i64 = sqlx::query_scalar("SELECT count(*) FROM pgqueue.jobs WHERE status = 'complete'")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(recorded, JOBS as i64);
}

/// Runs `attempts` queued [`succeeds_during_abort`] and [`blocks_on_cancellation`] jobs until all have started, stops
/// the worker right after `before_stop` with no grace to speak of, and returns how many of them it gave back with a
/// refund, read over `pool`.
async fn refunds_of_a_forced_shutdown(
    pool: &PgPool,
    queue: &Queue,
    attempts: usize,
    timeouts: WorkerShutdownTimeouts,
    before_stop: impl AsyncFnOnce(),
) -> i64 {
    let state = HandlerGate::default();
    let worker = pgqueue::__test_support::worker_shutdown_timeouts(
        test_worker(queue.clone())
            .register_job(succeeds_during_abort)
            .register_job(blocks_on_cancellation)
            .state(state.clone())
            .concurrency(attempts)
            // As in production, so the worker's other loops do not use up connections a test has made unusable.
            .timers(WorkerTimers::default())
            .shutdown_grace(Duration::from_millis(50)),
        timeouts,
    )
    .build()
    .unwrap();
    let token = CancellationToken::new();
    let run = tokio::spawn(worker.run_until(token.clone()));
    for _ in 0..attempts {
        state.started().await;
    }
    before_stop().await;
    token.cancel();
    let _ = tokio::time::timeout(Duration::from_secs(30), run).await.expect("worker did not stop").unwrap();
    sqlx::query_scalar(
        "SELECT count(*) FROM pgqueue.jobs
         WHERE queue = $1 AND status = 'queued' AND refunds = 1 AND max_attempts = 2",
    )
    .bind(queue.name())
    .fetch_one(pool)
    .await
    .unwrap()
}

/// Shutdown completes cleanly and leaves no lingering server lock waiter when a running job's row is locked
/// `FOR UPDATE`, both for a force-stopped attempt and for one already finalizing when `shutdown_grace` expires.
#[sqlx::test(migrations = "./migrations")]
async fn test_shutdown_succeeds_promptly_when_job_row_is_locked(pool: PgPool) {
    let db = TestDb::new(pool_with_max(&pool, 8).await).await;
    let q_force = db.another_queue(|b| b.name("locked_force")).await;
    let q_grace = db.another_queue(|b| b.name("locked_grace")).await;
    let timeouts = WorkerShutdownTimeouts {
        shutdown_write: Duration::from_millis(600),
        force_finalize: Duration::from_millis(1200),
        hard_shutdown: Duration::from_millis(2400),
        shutdown_step: Duration::from_millis(600),
        retry_interval: Duration::from_millis(50),
    };

    // Case 1: force-stopped attempt enters `finalize` after `shutdown_grace` expires.
    let case1 = async {
        let state = HandlerGate::default();
        let handle = q_force.enqueue(succeeds_during_abort::job(())).await.unwrap().unwrap();
        let worker = pgqueue::__test_support::worker_shutdown_timeouts(
            test_worker(q_force.clone())
                .register_job(succeeds_during_abort)
                .state(state.clone())
                .concurrency(1)
                .shutdown_grace(Duration::from_millis(50)),
            timeouts,
        )
        .build()
        .unwrap();
        let token = CancellationToken::new();
        let run = tokio::spawn(worker.run_until(token.clone()));

        state.started().await;
        let operator = hold_row_lock(&pool, handle.id()).await;
        token.cancel();
        tokio::time::timeout(Duration::from_secs(30), run)
            .await
            .expect("forced shutdown hung behind locked job row")
            .unwrap()
            .expect("forced shutdown must settle Unconfirmed rather than timing out processors");
        operator
    };

    // Case 2: attempt enters `finalize` during `shutdown_grace`, which expires while the job row stays locked.
    let case2 = async {
        let state = HandlerGate::default();
        let handle = q_grace.enqueue(finishes_on_cancellation::job(())).await.unwrap().unwrap();
        let worker = pgqueue::__test_support::worker_shutdown_timeouts(
            test_worker(q_grace.clone())
                .register_job(finishes_on_cancellation)
                .state(state.clone())
                .concurrency(1)
                .shutdown_grace(Duration::from_millis(150)),
            timeouts,
        )
        .build()
        .unwrap();
        let token = CancellationToken::new();
        let run = tokio::spawn(worker.run_until(token.clone()));

        state.started().await;
        let operator = hold_row_lock(&pool, handle.id()).await;
        token.cancel();
        tokio::time::timeout(Duration::from_secs(30), run)
            .await
            .expect("grace-expiry shutdown hung behind locked job row")
            .unwrap()
            .expect("grace-expiry shutdown must settle Unconfirmed rather than timing out processors");
        operator
    };

    let (operator1, operator2) = tokio::join!(case1, case2);
    wait_until(
        Duration::from_millis(500),
        Duration::from_millis(20),
        "shutdown left a server backend waiting behind a job lock",
        || async { lock_waiters(&pool, None).await == 0 },
    )
    .await;
    operator1.rollback().await.unwrap();
    operator2.rollback().await.unwrap();
}

/// Rows a stopping worker claimed and never started go back in one statement. One transaction each, a few milliseconds
/// from PostgreSQL, left hundreds `running` when the shutdown ran out of time, and the sweeper aborted those with no
/// attempt to spare. Each refund counts once, also if the reply to the statement is lost, and if the worker then cannot
/// repeat the statement and has to ask about one job at a time.
#[sqlx::test(migrations = "./migrations")]
async fn test_shutdown_requeues_buffered_jobs_together(pool: PgPool) {
    install_dequeue_handoff_gate(&pool).await;
    hold_commits(&pool, "OLD.status = 'running'").await;
    for loss in [None].into_iter().chain(LOSSES.map(Some)) {
        assert_buffered_jobs_are_requeued_together(&pool, loss).await;
        sqlx::query("DELETE FROM pgqueue.jobs").execute(&pool).await.unwrap();
    }

    let end_repeated_batches = "
        CREATE SEQUENCE batches;
        CREATE FUNCTION end_repeated_batch() RETURNS trigger LANGUAGE plpgsql AS $$
        BEGIN
            IF current_query() LIKE '%requeued_before AS (%' THEN
                IF nextval('batches') > 1 THEN
                    PERFORM pg_terminate_backend(pg_backend_pid());
                END IF;
            END IF;
            RETURN NULL;
        END $$;
        CREATE TRIGGER end_repeated_batch BEFORE UPDATE ON pgqueue.jobs
        FOR EACH STATEMENT EXECUTE FUNCTION end_repeated_batch()";
    sqlx::raw_sql(end_repeated_batches).execute(&pool).await.unwrap();
    assert_buffered_jobs_are_requeued_together(&pool, Some(LOSSES[0])).await;
    let batches = sqlx::query_scalar::<_, i64>("SELECT last_value FROM batches").fetch_one(&pool).await.unwrap();
    assert_eq!(batches, 3, "the batch is repeated on a connection of its own, then on the pool");
}

async fn assert_buffered_jobs_are_requeued_together(pool: &PgPool, loss: Option<fn(&SilenceableRelay)>) {
    let control = TestDb::new(pool_with_max(pool, 4).await).await;
    let (relay, options) = SilenceableRelay::start(pool).await;
    let relayed = sqlx::postgres::PgPoolOptions::new().max_connections(4).connect_with(options).await.unwrap();
    let db = TestDb::with(relayed, |builder| builder.sweep_grace(Duration::from_secs(60))).await;
    let dequeue_gate = hold_gate(control.queue.pool(), DEQUEUE_HANDOFF_GATE, &control.database).await;
    control.queue.enqueue_batch((0..40).map(|_| counts::job(()))).await.unwrap();

    let counter = Arc::new(AtomicU32::new(0));
    let worker =
        test_worker(db.queue.clone()).register_job(counts).state(counter.clone()).concurrency(40).build().unwrap();
    let worker_id = worker.id();
    let token = CancellationToken::new();
    let run = tokio::spawn(worker.run_until(token.clone()));
    wait_for_lock_waiter(&control, DEQUEUE_STATEMENT, "worker did not pause while dequeuing").await;
    token.cancel();
    wait_for_worker_intake_closed(&control, worker_id).await;
    dequeue_gate.rollback().await.unwrap();
    if let Some(loss) = loss {
        lose_replies(pool, &relay, loss, 1).await;
    } else {
        wait_for_held_commits(pool, 1).await;
        release_commits(pool).await;
    }
    tokio::time::timeout(Duration::from_secs(10), run).await.expect("shutdown did not finish").unwrap().unwrap();

    let (requeued, refunded, transactions) = sqlx::query_as::<_, (i64, i64, i64)>(
        "SELECT count(*) FILTER (WHERE status = 'queued' AND error = 'cancelled' AND worker_id IS NULL),
                count(*) FILTER (WHERE attempts = 1 AND max_attempts = 2 AND refunds = 1),
                count(DISTINCT xmin::text)
         FROM pgqueue.jobs",
    )
    .fetch_one(control.queue.pool())
    .await
    .unwrap();
    assert_eq!((requeued, refunded), (40, 40), "every claimed job goes back with its attempt refunded");
    assert_eq!(transactions, 1, "the buffered jobs were requeued one transaction at a time");
    assert_eq!(db.queue.stats().retried, 40, "each refund counts once");
    assert_eq!(counter.load(Ordering::SeqCst), 0);
}

/// A locked front row in the shutdown drain buffer must not consume the entire `HARD_SHUTDOWN_TIMEOUT` window and
/// starve unlocked buffered rows behind it.
#[sqlx::test(migrations = "./migrations")]
async fn test_shutdown_drains_unlocked_buffered_jobs_when_front_buffered_jobs_are_locked(pool: PgPool) {
    let control = TestDb::new(pool_with_max(&pool, 6).await).await;
    let db = TestDb::with(pool_with_max(&pool, 6).await, |builder| builder.sweep_grace(Duration::from_secs(60))).await;
    install_dequeue_handoff_gate(control.queue.pool()).await;
    // Block shutdown requeue for only the priority-0 front job; priority-1 stays unlocked.
    install_statement_gate(
        control.queue.pool(),
        "wait_at_front_buffered_requeue",
        SHUTDOWN_REQUEUE_GATE,
        "UPDATE",
        "OLD.priority = 0 AND OLD.status = 'running' AND NEW.status = 'queued' AND NEW.error = 'cancelled'",
    )
    .await;

    let dequeue_gate = hold_gate(control.queue.pool(), DEQUEUE_HANDOFF_GATE, &control.database).await;
    let front_gate = hold_gate(control.queue.pool(), SHUTDOWN_REQUEUE_GATE, &control.database).await;

    let front = control.queue.enqueue(counts::job(()).priority(0)).await.unwrap().unwrap();
    for _ in 0..5 {
        control.queue.enqueue(counts::job(()).priority(0)).await.unwrap();
    }
    let back = control.queue.enqueue(counts::job(()).priority(1)).await.unwrap().unwrap();
    let counter = Arc::new(AtomicU32::new(0));
    let worker = pgqueue::__test_support::worker_shutdown_timeouts(
        test_worker(db.queue.clone())
            .register_job(counts)
            .state(counter.clone())
            .concurrency(7)
            .shutdown_grace(Duration::from_millis(50)),
        WorkerShutdownTimeouts {
            // The dequeue held up below has to outlast the stop, for which a stop gives it as long as a write. So the
            // writes that the locks hold up have as long, too.
            hard_shutdown: Duration::from_secs(15),
            // The test waits for the intake to close, which a worker tries only once.
            shutdown_step: Duration::from_secs(3),
            retry_interval: Duration::from_millis(50),
            ..WorkerShutdownTimeouts::default()
        },
    )
    .build()
    .unwrap();
    let worker_id = worker.id();
    let token = CancellationToken::new();
    let run = tokio::spawn(worker.run_until(token.clone()));

    wait_for_lock_waiter(&control, DEQUEUE_STATEMENT, "worker did not pause while dequeuing").await;
    token.cancel();
    wait_for_worker_intake_closed(&control, worker_id).await;
    dequeue_gate.rollback().await.unwrap();

    // All six blocked rows must leave enough time to refund the unlocked row. Check `attempts > 0` alongside `Queued`
    // so polling right after releasing `dequeue_gate` cannot match the pre-dequeue row before the claim commits.
    wait_until(
        Duration::from_secs(15),
        Duration::from_millis(20),
        "unlocked buffered job behind a locked front row was not requeued before hard shutdown",
        || async {
            let job = back.fetch_job().await.unwrap();
            job.status == JobStatus::Queued && job.attempts > 0
        },
    )
    .await;
    assert_eq!(back.fetch_job().await.unwrap().max_attempts, 2, "requeued buffered job must receive an attempt refund");

    front_gate.rollback().await.unwrap();
    tokio::time::timeout(Duration::from_secs(10), run)
        .await
        .expect("worker shutdown did not finish after releasing front job lock")
        .unwrap()
        .expect("worker shutdown must succeed cleanly");
    assert_eq!(front.fetch_job().await.unwrap().status, JobStatus::Queued);
    assert_eq!(counter.load(Ordering::SeqCst), 0);
}
