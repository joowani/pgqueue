# PGQueue

Async and cron jobs for Rust, backed by PostgreSQL 18+.

## Features

- Turn async functions into background jobs with `#[pgqueue::job]`.
- Schedule cron jobs with `#[pgqueue::cron]`.
- Retry, delay, prioritize, deduplicate, batch, and wait for jobs.
- See when each cron job last succeeded and when its next success is due.
- View queues, workers, and jobs in the built-in dashboard.
- Link the trace of each job to the request that enqueued it.

## Requirements

- Rust 1.98.1 or newer.
- PostgreSQL 18 or newer, with `fsync` and `synchronous_commit` on to guarantee delivery.
- A `read committed` `default_transaction_isolation` (PostgreSQL's default) for the database role PGQueue uses.
- A direct connection or a session-pooling proxy. PgBouncer transaction and statement pooling are unsupported.

## Quick Start

Add PGQueue to an application with:

```toml
[dependencies]
anyhow = "1"
pgqueue = "0.6"
serde = { version = "1", features = ["derive"] }
tokio = { version = "1", features = ["macros", "rt-multi-thread"] }
```

## Enqueueing Jobs

Define a job and start a worker:

```rust
use pgqueue::{Queue, Worker};
use serde::{Deserialize, Serialize};

// The job's input, taken as the handler function's first parameter (must be JSON-serializable).
#[derive(Serialize, Deserialize)]
pub struct Email {
    pub address: String,
}

// The job's output, returned by the handler function (must be JSON-serializable).
#[derive(Serialize, Deserialize)]
pub struct Receipt {
    pub address: String,
}

// Define a background job.
#[pgqueue::job(
    // Job name, at most 255 bytes (optional; default: function name).
    name = "deliver_email",
    // Total attempts including the initial run (optional; default: 1).
    max_attempts = 5,
    // Max duration of each attempt in milliseconds (optional; default: 10,000; 0 disables timeout).
    timeout_ms = 30_000,
    // Result retention in milliseconds (optional; default: 600,000; 0 deletes immediately).
    result_ttl_ms = 3_600_000,
    // Retention of a failed or aborted job in milliseconds (optional; default: 604,800,000; 0 deletes immediately).
    failed_ttl_ms = 86_400_000,
    // Base retry delay in milliseconds (optional; default: 0).
    retry_delay_ms = 500,
    // Max exponential backoff in milliseconds (optional; default: disabled).
    // Backoff applies full jitter: each retry waits a uniformly random duration
    // up to the bound, so the delays above are ceilings rather than fixed waits.
    max_backoff_ms = 60_000,
    // Dequeue priority; lower values run first (optional; default: 0).
    priority = -10,
)]
pub async fn send_email(args: Email) -> anyhow::Result<Receipt> {
    println!("emailing {}", args.address);
    Ok(Receipt { address: args.address })
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let database_url = std::env::var("DATABASE_URL")?;
    let queue = Queue::connect(&database_url).await?;

    Worker::builder(queue)
        .register_job(send_email)
        .run()
        .await?;

    Ok(())
}
```

In another process, enqueue the job:

```rust
use std::time::Duration;

use crate::{send_email, Email, Receipt};
use pgqueue::{EnqueueResult, JobHandle, Queue};

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let database_url = std::env::var("DATABASE_URL")?;
    let queue = Queue::connect(&database_url).await?;

    // Enqueue without waiting for the job to finish.
    let job1 = send_email::job(Email { address: "user1@example.com".into() })
        .dedupe_key("welcome:user1@example.com")
        .delay(Duration::from_secs(5));
    let result: EnqueueResult<JobHandle<send_email>> = queue.enqueue(job1).await?;
    println!("job id: {}", result.job_id());

    // Enqueue and wait for the job to finish.
    let job2 = send_email::job(Email { address: "user2@example.com".into() });
    let receipt: Receipt = queue
        .enqueue_and_wait(job2, Some(Duration::from_secs(30)))
        .await?;
    println!("receipt for: {}", receipt.address);

    // Enqueue many jobs in one statement, with one worker wakeup for the whole batch.
    let batch = (3..=5).map(|n| send_email::job(Email { address: format!("user{n}@example.com") }));
    let results = queue.enqueue_batch(batch).await?;
    println!("enqueued {} jobs", results.len());

    Ok(())
}
```

`Queue::connect` sets up the `pgqueue` schema in the database, so its role must be allowed to create it. Every worker on
a queue must register every job. Use separate queues for workers with different jobs.

Whoever owns the `pgqueue` schema can run its own SQL with the rights of every role that uses the queue. So
`Queue::connect` refuses a schema that belongs to anyone but its own role, the database's owner, or a superuser. If
another role migrates the schema for your application, name that role with `QueueBuilder::schema_owner`.

A job's payload, result, and metadata (`JobBuilder::meta`) may each take up to 1 MiB of JSON, and its dedupe key up to
255 bytes. Enqueuing a job over these limits returns `Error::Config`, and a result over 1 MiB fails the job for good
after its handler has run. Store larger data elsewhere and put a reference to it in the job.

A payload that does not match its job's type fails the job for good, before its handler runs. The job's `error` says
why, and the worker's log leaves the reason out where it could quote the payload.

`Queue::enqueue_in` and `Queue::enqueue_batch_in` publish inside your own transaction, which holds each dedupe key's
lock until it ends. Every such lock takes an entry of PostgreSQL's lock table, which all sessions on the server share,
so one transaction may hold half of the table that `max_locks_per_transaction` × `max_connections` sizes, and at least
1,000. Beyond that limit, enqueuing a job with a dedupe key returns `Error::Config`. Split large batches across
transactions.

If a table of your own references `pgqueue.jobs`, declare the foreign key `ON DELETE CASCADE` or `ON DELETE SET NULL`.
Otherwise, PostgreSQL refuses to delete a referenced job once its retention ends, and the queue's other expired jobs
stay with it. Also give the referencing column an index, because PostgreSQL searches your table for every job it
deletes.

## Cron Jobs

Define cron jobs to run on a recurring schedule:

```rust
use pgqueue::{JobContext, Queue, Worker};

// Cron jobs have no payload. Parameters are context extractors.
#[pgqueue::cron(
    // Five-field crontab schedule (`minute hour day-of-month month day-of-week`) in UTC. Sunday is `0` or `7`.
    "0 * * * *",
    // Revision; increment after changes, highest wins across workers (optional; default: 0).
    // The stored schedule is compared verbatim, so *any* textual edit needs a bump — including a
    // semantically equivalent one like `SUN` to `0`, or a whitespace change. Editing the expression
    // without bumping the revision leaves workers disagreeing and disables the cron.
    revision = 1,
    // Job name, at most 250 bytes due to the cron dedupe key (optional; default: function name).
    name = "collect_hourly_metrics",
    // Total attempts including the initial run (optional; default: 1).
    max_attempts = 2,
    // Max duration of each attempt in milliseconds (optional; default: 10,000; 0 disables timeout).
    timeout_ms = 120_000,
    // Result retention in milliseconds (optional; default: 600,000; 0 deletes immediately).
    result_ttl_ms = 604_800_000,
    // Retention of a failed or aborted job in milliseconds (optional; default: 604,800,000; 0 deletes immediately).
    failed_ttl_ms = 2_592_000_000,
    // Base retry delay in milliseconds (optional; default: 0).
    retry_delay_ms = 1_000,
    // Max exponential backoff in milliseconds (optional; default: disabled).
    // Backoff applies full jitter, as above.
    max_backoff_ms = 60_000,
    // Dequeue priority; lower values run first (optional; default: 0).
    priority = 10,
)]
async fn collect_hourly_metrics(ctx: JobContext) -> anyhow::Result<()> {
    let queued = ctx.queue().counts().await?.queued;
    println!("{queued} job(s) queued");
    Ok(())
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let database_url = std::env::var("DATABASE_URL")?;
    // A queue of its own: every worker on a queue must register every job.
    let queue = Queue::builder(&database_url).name("cron").connect().await?;

    Worker::builder(queue)
        .register_cron(collect_hourly_metrics)
        .run()
        .await?;

    Ok(())
}
```

For schedules loaded at runtime, define a regular `#[pgqueue::job]` and use `WorkerBuilder::schedule_cron`:

```rust
use pgqueue::{Queue, Worker};

#[pgqueue::job]
async fn cleanup(_: ()) -> anyhow::Result<()> {
    println!("cleaning up");
    Ok(())
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let database_url = std::env::var("DATABASE_URL")?;
    // A queue of its own: every worker on a queue must register every job.
    let queue = Queue::builder(&database_url).name("maintenance").connect().await?;

    Worker::builder(queue)
        .schedule_cron("0 3 * * *", cleanup::job(()))
        .run()
        .await?;

    Ok(())
}
```

### Noticing a Cron That Stopped Succeeding

PGQueue records when a run of each cron last succeeded and keeps it after the job itself is deleted.
`Queue::cron_schedules` lists a queue's crons with that time and when the next success is due. Poll it to alert on a
cron whose runs fail, are skipped, or are never scheduled. This example also needs `jiff = "1.1"` in `[dependencies]`:

```rust
use std::time::Duration;

use pgqueue::Queue;

async fn report_overdue_crons(queue: &Queue) -> anyhow::Result<()> {
    // The next success is due when its run is scheduled, so allow for the time a run waits, takes, and retries.
    let grace = Duration::from_secs(30 * 60);
    for cron in queue.cron_schedules().await? {
        if jiff::Timestamp::now() > cron.next_success_due_at + grace {
            println!("{} is overdue; last success: {:?}", cron.name, cron.last_success_at);
        }
    }
    Ok(())
}
```

`next_success_due_at` is the first occurrence after the last success. For a cron that was just added or given a new
expression, it is the first occurrence after that instead, so neither makes a cron overdue at once.

- A cron removed from the code stays listed, and becomes overdue, until you call `Queue::remove_cron_schedule`.
- A run counts only if its cron still has the job, expression, payload, and `meta` it runs with, so one under way while
  a release changes any of them does not. A failed run retried with `Queue::retry_job` counts once it succeeds, if
  exactly one cron has these. A job enqueued directly does not count.
- If another transaction keeps the cron's row in `pgqueue.cron_schedules` locked, a worker that is stopping, a burst
  worker, or a run retried with `Queue::retry_job` does not wait for it. The run finishes, PGQueue logs a warning that
  its success was not recorded, and the cron can look overdue until its next success.
- The role that polls needs `SELECT` on `pgqueue.cron_schedules`. The role that runs cron jobs needs `SELECT` and
  `UPDATE` on it, which scheduling them already takes. Without both, jobs still finish, but their success is not
  recorded.

## Tracing

Each attempt runs inside a `job.run` span of the [`tracing`](https://docs.rs/tracing) crate. To find the request that
enqueued a job from the job's trace, enable the `opentelemetry` feature in both the processes that enqueue and the ones
that run jobs:

```toml
pgqueue = { version = "0.6", features = ["opentelemetry"] }
```

Every enqueue then saves the current span's W3C trace context with the job, and every attempt adds it to its `job.run`
span as a span link. It is a link and not a parent because a job can run long after the request and more than once. The
feature uses `opentelemetry` 0.33 and `tracing-opentelemetry` 0.34. The application must use the same versions, or
PGQueue does not see its spans. It must also install a `tracing_opentelemetry` layer with a tracer in its subscriber, as
it does to export spans, since without one there is no trace context to save.

- The context is stored under the reserved key `pgqueue:trace` in the job's `meta`. Handlers do not see the key, but
  `Queue::fetch_job`, `Queue::jobs_page`, the dashboard, and custom consumers do.
- A job whose `meta` is not a JSON object, or has no room left under the limit of 1 MiB, is enqueued without a context.
- A deduplicated enqueue keeps the first caller's context. Cron jobs have none.

## Dashboard

Enable the `dashboard` feature to use the built-in web dashboard:

```toml
pgqueue = { version = "0.6", features = ["dashboard"] }
```

The dashboard shows your queues, workers, and jobs. Run it as a standalone server behind a reverse proxy:

```rust
use pgqueue::{Dashboard, Queue};

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let database_url = std::env::var("DATABASE_URL")?;
    let default = Queue::connect(&database_url).await?;
    let cron = Queue::builder(&database_url).name("cron").connect().await?;

    Dashboard::new([default, cron])
        .basic_auth("admin", std::env::var("PGQUEUE_DASHBOARD_PASSWORD")?)
        .allowed_hosts(["queues.example.com"]) // the name clients reach the proxy by
        .trusted_proxy_hops(1) // one proxy in front, appending each client's address to X-Forwarded-For
        .serve_on("localhost", 8080) // reachable only through the proxy on this machine
        .run()
        .await?;

    Ok(())
}
```

The server speaks plain HTTP and sets `Secure` session cookies, so serve it through a reverse proxy that terminates
TLS. Have the proxy forward the client's `Host` header, port included, and append the client's address to
`X-Forwarded-For`; nginx does neither by default:

```nginx
proxy_set_header Host $http_host;
proxy_set_header X-Forwarded-For $proxy_add_x_forwarded_for;
```

`trusted_proxy_hops` is the number of such proxies in front of the dashboard. The dashboard throttles password guesses
per client, and reads each client's address from the entries those proxies appended. At the default of `0` it uses the
connection's address instead, which behind a proxy is the proxy's for every request, so a flood of wrong passwords from
anywhere locks everyone out, the operator included. Keep `0` for a dashboard that clients can connect to directly,
since they can write anything into the header.

A password changed in the dashboard applies only to the server that changed it, and only until that server restarts. To
replace a password for good, such as after a leak, change the one that your application passes to `basic_auth`.
