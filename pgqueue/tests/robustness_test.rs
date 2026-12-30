//! Adversarial input, encoding boundaries, randomized round-trips,
//! connection accounting, and a hostile `search_path`.
//!
//! These are not load tests — they run in the normal suite because they are
//! fast and deterministic. What they have in common is that each drives the
//! library with values a *caller* controls but a developer rarely types: SQL
//! and identifier metacharacters, multibyte text at byte-counted limits, and
//! randomly shaped JSON. The queue name is the sharpest of these, because it is
//! the one caller value that reaches a PostgreSQL *identifier* — `LISTEN` takes
//! no bind parameter — rather than a bind parameter.

use std::collections::HashSet;
use std::sync::Arc;
use std::time::Duration;

use pgqueue::{Error, JobFilter, JobStatus, Queue, Worker};
use serde_json::{Value, json};
use sqlx::PgPool;
use tokio_util::sync::CancellationToken;

use crate::cron_test::set_cron_due;
use crate::{
    EnqueueResultTestExt, QueueProtocolTestExt, Stats, TestDb, backdate_job_liveness, claim_in, hold_row_lock,
    leased_consumer, list_workers, new_job, test_timers,
};

/// Values a caller can supply that carry meaning to SQL, to PostgreSQL's
/// identifier quoting, or to `LIKE`/`starts_with` patterns.
///
/// `validate_queue_name` rejects only empty names, dot segments, names over 255
/// bytes, and control characters — so every string here is a legal queue name,
/// job name and dedupe key, and each must survive a full round trip.
const HOSTILE: &[(&str, &str)] = &[
    ("double_quote", "a\"b"),
    ("single_quote", "it's"),
    ("semicolon", "a;DROP TABLE pgqueue.jobs;--"),
    ("sql_comment", "a--b"),
    ("backslash", "a\\b"),
    ("percent", "100%_off"),
    ("dollar_quote", "a$$b"),
    ("brace", "{\"not\":\"json\"}"),
    ("newline_escape", "a\\nb"),
    ("unicode_quote", "a\u{2019}b"),
    ("emoji", "job-\u{1F600}"),
    ("rtl", "\u{202E}reversed"),
];

// ---------------------------------------------------------------------------
// Adversarial identifiers & encoding boundaries
// ---------------------------------------------------------------------------

/// The queue name reaches a channel *identifier*, not a bind parameter:
/// `Database::channel_name` interpolates it into `pgqueue_{queue}_done_{hash}`
/// and `PgListener` issues `LISTEN` on the result. A name carrying a quote or a
/// semicolon therefore has to survive identifier quoting rather than parameter
/// binding, which is a different code path with a different failure mode.
///
/// `enqueue_and_wait` alone does *not* establish that. `QueueNotifyListener::ensure_running` never fails — a refused
/// `LISTEN` only sets the health watch and logs — and `JobHandle::wait` has a polling fallback that resolves inside the
/// waiter's budget regardless, so a derived identifier PostgreSQL rejected would still let every assertion here pass.
/// The explicit `PgListener` below is what pins the claim: it `LISTEN`s on exactly the identifier the crate derives,
/// and then requires the completion `NOTIFY` to arrive on it, with no fallback to hide behind. The end-to-end wait is
/// kept beside it because it covers the rest of the path.
#[sqlx::test(migrations = "./migrations")]
async fn test_hostile_queue_names_survive_the_listen_notify_path(pool: PgPool) {
    // Plus one name long enough to be *truncated*. `channel_name` cuts to 46 bytes
    // on a char boundary before appending the hash, and every name above is far
    // too short to reach that path — so a cut that produced an over-long or
    // otherwise illegal identifier would have gone unnoticed here.
    let long_multibyte = "\u{e9}".repeat(80);
    let cases: Vec<(&'static str, String)> = HOSTILE
        .iter()
        .map(|(label, name)| (*label, (*name).to_string()))
        .chain(std::iter::once(("long_multibyte", long_multibyte)))
        .collect();
    let gate = Arc::new(tokio::sync::Semaphore::new(4));
    let mut set = tokio::task::JoinSet::new();
    for (label, hostile) in cases {
        let pool = pool.clone();
        let gate = Arc::clone(&gate);
        set.spawn(async move {
            let _permit = gate.acquire().await.unwrap();
            let db = TestDb::with(pool.clone(), |builder| builder.name(&hostile)).await;
            pgqueue::__test_support::set_wait_poll_intervals(
                &db.queue,
                Duration::from_millis(20),
                Duration::from_millis(50),
            );
            assert_eq!(db.queue.name(), hostile, "{label}: queue renamed itself");

            let waiting = db.queue.clone();
            let waiter =
                tokio::spawn(
                    async move { waiting.enqueue_and_wait(probe::job(()), Some(Duration::from_secs(30))).await },
                );

            // Claim and complete the row the waiter enqueued.
            let claimed = crate::wait_for_some(
                Duration::from_secs(30),
                Duration::from_millis(5),
                "hostile-queue job never became claimable",
                || async {
                    let batch = db.queue.dequeue(1, uuid::Uuid::now_v7()).await.unwrap();
                    (!batch.is_empty()).then_some(batch)
                },
            )
            .await;
            // Subscribed before the finish, or the notification it publishes is gone
            // before anything can observe it.
            let channel = pgqueue::__test_support::done_channel(&hostile);
            let mut listener = crate::listen(&pool, &channel).await;

            assert!(
                db.queue
                    .finish(&claimed[0], JobStatus::Complete, Some(json!(7u32)), None)
                    .await
                    .unwrap_or_else(|error| panic!("{label}: finish failed: {error}"))
            );

            let notification =
                crate::expect_notification(&mut listener, &format!("{label}: a completion on {channel:?}")).await;
            assert!(
                notification.payload().contains(&claimed[0].id.to_string()),
                "{label}: completion arrived on {channel:?} for another job: {}",
                notification.payload()
            );

            let value: u32 = waiter
                .await
                .unwrap_or_else(|error| panic!("{label}: waiter task: {error}"))
                .unwrap_or_else(|error| panic!("{label}: notification never arrived: {error}"));
            assert_eq!(value, 7, "{label}: waiter got the wrong result");

            let row = db.queue.fetch_job(claimed[0].id).await.unwrap().expect("row");
            assert_eq!(row.status, JobStatus::Complete, "{label}");
            assert_eq!(row.queue, hostile, "{label}: queue column mangled");
        });
    }
    while let Some(result) = set.join_next().await {
        result.unwrap();
    }
}

/// Typed so `enqueue_and_wait` above has something to deserialize; the value is
/// arbitrary, only its safe arrival matters.
#[pgqueue::job(name = "probe", max_attempts = 1)]
async fn probe(_: ()) -> anyhow::Result<u32> {
    Ok(7)
}

/// Percent-encodes every byte outside RFC 3986's unreserved set, so a hostile
/// value reaches a query string as exactly the bytes it is.
fn percent_encode(value: &str) -> String {
    value
        .bytes()
        .map(|byte| match byte {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'.' | b'_' | b'~' => char::from(byte).to_string(),
            _ => format!("%{byte:02X}"),
        })
        .collect()
}

/// Hostile job names, dedupe keys, schema integrity, byte-counted length limits,
/// multibyte channel truncation, and byte-for-byte Unicode JSONB round trips.
#[sqlx::test(migrations = "./migrations")]
async fn test_hostile_names_encoding_and_unicode_boundaries(pool: PgPool) {
    // 1. Hostile job names, dedupe keys, exact-match filter, typeahead prefix, and schema integrity.
    {
        let db = TestDb::new(pool.clone()).await;
        for (label, hostile) in HOSTILE {
            let id = db
                .queue
                .enqueue_raw(new_job(hostile, |job| {
                    job.dedupe_key = Some((*hostile).to_string());
                    job.payload = json!({ "value": hostile });
                }))
                .await
                .unwrap_or_else(|error| panic!("{label}: enqueue failed: {error}"))
                .unwrap();

            let row = db.queue.fetch_job(id).await.unwrap().expect("row");
            assert_eq!(row.name, *hostile, "{label}: name mangled");
            assert_eq!(row.dedupe_key.as_deref(), Some(*hostile), "{label}: key");
            assert_eq!(row.payload, json!({ "value": hostile }), "{label}: payload");

            assert!(
                db.queue
                    .enqueue_raw(new_job(hostile, |job| {
                        job.dedupe_key = Some((*hostile).to_string());
                    }))
                    .await
                    .unwrap()
                    .is_none(),
                "{label}: hostile dedupe key did not deduplicate"
            );
        }

        // `%` and `_` are `LIKE` wildcards; the listing's name filter is an equality.
        db.queue.enqueue_raw(new_job("100XYoff", |_| {})).await.unwrap().unwrap();
        let matched = db
            .queue
            .jobs_page(pgqueue::JobFilter {
                name: Some("100%_off".to_string()),
                limit: Some(100),
                ..Default::default()
            })
            .await
            .unwrap();
        assert_eq!(matched.len(), 1, "wildcards were interpreted as a pattern");
        assert_eq!(matched[0].name, "100%_off");

        let router = pgqueue::Dashboard::new([db.queue.clone()]).allow_unauthenticated().router().unwrap();
        let suggest = async |prefix: &str| {
            let path = format!("/api/queues/default/job-names?kind=job&prefix={}", percent_encode(prefix));
            let (status, body) = crate::dashboard_test::request(&router, "GET", &path, None).await;
            assert_eq!(status, axum::http::StatusCode::OK, "{prefix:?}: {body}");
            body["names"].as_array().unwrap().iter().map(|name| name.as_str().unwrap().to_string()).collect::<Vec<_>>()
        };
        for (label, hostile) in HOSTILE {
            assert!(suggest(hostile).await.iter().any(|name| name == hostile), "{label}: not suggested under itself");
        }
        assert_eq!(suggest("100%").await, ["100%_off"], "the prefix search interpreted `%` as a wildcard");

        // After every hostile value above, the schema must be intact (no injected tables, exact row count).
        let tables = sqlx::query_scalar::<_, String>(
            "SELECT tablename FROM pg_tables WHERE schemaname = 'pgqueue' ORDER BY tablename",
        )
        .fetch_all(&pool)
        .await
        .unwrap();
        assert_eq!(
            tables,
            vec![
                "cron_occurrences",
                "cron_schedules",
                "jobs",
                "migrations",
                "workers"
            ],
            "schema changed while hostile values were stored"
        );
        let rows = sqlx::query_scalar::<_, i64>("SELECT count(*) FROM pgqueue.jobs WHERE queue = 'default'")
            .fetch_one(&pool)
            .await
            .unwrap();
        assert_eq!(rows, HOSTILE.len() as i64 + 1, "row count does not match");
    }

    // 2. Length limits are measured in bytes, not characters (U+1F600 is 4 bytes).
    {
        let within = "\u{1F600}".repeat(63);
        let beyond = "\u{1F600}".repeat(64);
        assert_eq!(within.len(), 252);
        assert_eq!(beyond.len(), 256);

        let db = TestDb::with(pool.clone(), |builder| builder.name(&within)).await;
        let id = db
            .queue
            .enqueue_raw(new_job(&within, |job| {
                job.dedupe_key = Some(within.clone());
            }))
            .await
            .expect("252 bytes of emoji is within every limit")
            .unwrap();
        let row = db.queue.fetch_job(id).await.unwrap().expect("row");
        assert_eq!(row.name, within);
        assert_eq!(row.queue, within);

        let error = Queue::builder("postgres://unused")
            .pool(pool.clone())
            .name(&beyond)
            .connect()
            .await
            .expect_err("256 bytes must be refused even as 64 characters");
        assert!(error.to_string().contains("255"), "unexpected error: {error}");
        let error =
            db.queue.enqueue_raw(new_job(&beyond, |_| {})).await.expect_err("a 256-byte job name must be refused");
        assert!(error.to_string().contains("255"), "unexpected error: {error}");
    }

    // 3. Multibyte queue names truncate cleanly onto char boundaries and stay on distinct channels <= 63 bytes.
    {
        let shared = "\u{1F600}".repeat(20); // 80 bytes, cut steps back two, to 44
        let first = format!("{shared}-one");
        let second = format!("{shared}-two");
        let one = TestDb::with(pool.clone(), |builder| builder.name(&first)).await;
        let two = TestDb::with(pool.clone(), |builder| builder.name(&second)).await;
        let (channel_one, channel_two) =
            (pgqueue::__test_support::done_channel(&first), pgqueue::__test_support::done_channel(&second));
        for (name, channel) in [(&first, &channel_one), (&second, &channel_two)] {
            assert!(
                channel.len() <= 63,
                "channel for an {}-byte name is {} bytes: {channel}",
                name.len(),
                channel.len()
            );
        }
        assert_ne!(channel_one, channel_two, "queues sharing a 46-byte prefix collided on one channel");

        let two_byte = format!("x{}", "\u{e9}".repeat(80));
        let two_byte_channel = pgqueue::__test_support::done_channel(&two_byte);
        assert!(two_byte_channel.len() <= 63, "channel is {} bytes: {two_byte_channel}", two_byte_channel.len());
        let three = TestDb::with(pool.clone(), |builder| builder.name(&two_byte)).await;

        for (db, channel) in [
            (&one, &channel_one),
            (&two, &channel_two),
            (&three, &two_byte_channel),
        ] {
            let mut listener = crate::listen(&pool, channel).await;
            let id = db.queue.enqueue_raw(new_job("probe", |_| {})).await.unwrap().unwrap();
            sqlx::query("UPDATE pgqueue.jobs SET awaited = true WHERE id = $1").bind(id).execute(&pool).await.unwrap();
            let claimed = db.queue.dequeue(1, uuid::Uuid::now_v7()).await.unwrap();
            db.queue.finish(&claimed[0], JobStatus::Complete, Some(json!(1)), None).await.unwrap();
            let notification = crate::expect_notification(&mut listener, &format!("a completion on {channel:?}")).await;
            assert!(notification.payload().contains(&id.to_string()), "{}", notification.payload());
            assert_eq!(db.queue.fetch_job(id).await.unwrap().unwrap().status, JobStatus::Complete);
        }
    }

    // 4. Unicode payloads (astral, combining, bidi, CJK, escapes) round-trip byte-for-byte.
    {
        let db = TestDb::with(pool.clone(), |builder| builder.name("unicode_roundtrip")).await;
        let payload = json!({
            "astral": "\u{1F469}\u{200D}\u{1F4BB}",
            "combining": "e\u{0301}\u{0327}",
            "bidi": "\u{202E}txet\u{202C}",
            "cjk": "\u{6F22}\u{5B57}",
            "escapes": "quote\" backslash\\ slash/ tab\t newline\n",
            "keys are values too": { "\u{1F600}": "\u{1F600}" },
        });
        let id = db
            .queue
            .enqueue_raw(new_job("unicode", |job| {
                job.payload = payload.clone();
                job.meta = payload.clone();
            }))
            .await
            .unwrap()
            .unwrap();
        let claimed = db.queue.dequeue(1, uuid::Uuid::now_v7()).await.unwrap();
        assert_eq!(claimed[0].payload, payload, "payload changed on the way out");
        db.queue.finish(&claimed[0], JobStatus::Complete, Some(payload.clone()), None).await.unwrap();
        let row = db.queue.fetch_job(id).await.unwrap().expect("row");
        assert_eq!(row.payload, payload, "payload changed in storage");
        assert_eq!(row.meta, payload, "meta changed in storage");
        assert_eq!(row.result, Some(payload), "result changed in storage");
    }
}

// ---------------------------------------------------------------------------
// Randomized round-trips
// ---------------------------------------------------------------------------

/// xorshift64*, so the shapes below are random but the run is reproducible from
/// the seed printed in any failure. A dependency-free PRNG keeps this a test
/// helper rather than a new crate in the tree.
struct Rng(u64);

impl Rng {
    fn next(&mut self) -> u64 {
        self.0 ^= self.0 >> 12;
        self.0 ^= self.0 << 25;
        self.0 ^= self.0 >> 27;
        self.0.wrapping_mul(0x2545_F491_4F6C_DD1D)
    }

    fn below(&mut self, bound: u64) -> u64 {
        self.next() % bound
    }
}

/// A random JSON value. `depth` bounds nesting well under the writers' depth
/// guard so this exercises encoding, not the guard.
fn random_json(rng: &mut Rng, depth: u32) -> Value {
    match rng.below(if depth == 0 { 5 } else { 7 }) {
        0 => Value::Null,
        1 => json!(rng.below(2) == 1),
        // Both integer and fractional numbers: `serde_json` stores them
        // differently and `jsonb` normalizes numerics.
        2 => json!(rng.next() as i64 / 1_000),
        3 => json!((rng.below(1_000_000) as f64) / 1_024.0),
        4 => Value::String(random_string(rng)),
        5 => Value::Array((0..rng.below(4)).map(|_| random_json(rng, depth - 1)).collect()),
        _ => Value::Object((0..rng.below(4)).map(|_| (random_string(rng), random_json(rng, depth - 1))).collect()),
    }
}

/// Draws from an alphabet of characters that are awkward for one layer or
/// another: JSON escapes, SQL quoting, and multibyte UTF-8.
fn random_string(rng: &mut Rng) -> String {
    const ALPHABET: &[char] = &[
        'a',
        'Z',
        '0',
        ' ',
        '"',
        '\'',
        '\\',
        '/',
        '\n',
        '\t',
        '%',
        '_',
        '$',
        '{',
        '}',
        '\u{00E9}',
        '\u{6F22}',
        '\u{1F600}',
        '\u{200D}',
        '\u{202E}',
    ];
    (0..rng.below(12)).map(|_| ALPHABET[rng.below(ALPHABET.len() as u64) as usize]).collect()
}

/// Randomly shaped JSON payloads/results/meta, random error strings (with and
/// without NUL bytes), and oversized error truncation.
#[sqlx::test(migrations = "./migrations")]
async fn test_random_json_errors_and_truncation_round_trips(pool: PgPool) {
    // 1. 200 deterministic random JSON shapes round-trip through enqueue, dequeue, finish, and fetch.
    {
        const SEED: u64 = 0x5EED_1234_ABCD_0001;
        const CASES: usize = 200;
        let db = TestDb::with(pool.clone(), |builder| builder.name("random_json")).await;
        let mut rng = Rng(SEED);
        let cases: Vec<(usize, Value, Value, Value)> = (0..CASES)
            .map(|case| {
                let payload = random_json(&mut rng, 3);
                let meta = match random_json(&mut rng, 2) {
                    Value::Object(map) => Value::Object(map),
                    other => json!({ "value": other }),
                };
                let result = random_json(&mut rng, 3);
                (case, payload, meta, result)
            })
            .collect();

        // Pipeline across workers on one pool so all 200 shapes run without serial RTT overhead.
        let mut expected = std::collections::HashMap::with_capacity(CASES);
        let gate = Arc::new(tokio::sync::Semaphore::new(8));
        let mut enqueues = tokio::task::JoinSet::new();
        for (case, payload, meta, result) in cases {
            let queue = db.queue.clone();
            let gate = Arc::clone(&gate);
            enqueues.spawn(async move {
                let _permit = gate.acquire().await.unwrap();
                let id = queue
                    .enqueue_raw(new_job("random", |job| {
                        job.payload = payload.clone();
                        job.meta = meta.clone();
                    }))
                    .await
                    .unwrap_or_else(|error| panic!("seed {SEED:#x} case {case}: enqueue: {error}"))
                    .unwrap();
                (id, case, payload, meta, result)
            });
        }
        while let Some(item) = enqueues.join_next().await {
            let (id, case, payload, meta, result) = item.unwrap();
            expected.insert(id, (case, payload, meta, result));
        }

        let claimed = db.queue.dequeue(CASES as i64, uuid::Uuid::now_v7()).await.unwrap();
        assert_eq!(claimed.len(), CASES);
        let mut finishes = tokio::task::JoinSet::new();
        for row in claimed {
            let (case, payload, meta, result) = expected.remove(&row.id).unwrap();
            assert_eq!(row.payload, payload, "seed {SEED:#x} case {case}: payload changed on dequeue");
            let queue = db.queue.clone();
            let gate = Arc::clone(&gate);
            finishes.spawn(async move {
                let _permit = gate.acquire().await.unwrap();
                queue.finish(&row, JobStatus::Complete, Some(result.clone()), None).await.unwrap();
                let stored = queue.fetch_job(row.id).await.unwrap().expect("row");
                assert_eq!(stored.payload, payload, "seed {SEED:#x} case {case}: payload changed in storage");
                assert_eq!(stored.meta, meta, "seed {SEED:#x} case {case}: meta changed in storage");
                assert_eq!(stored.result, Some(result), "seed {SEED:#x} case {case}: result changed in storage");
            });
        }
        while let Some(outcome) = finishes.join_next().await {
            outcome.unwrap();
        }
    }

    // 2. 60 deterministic random error strings (every 5th containing NUL) are stored or refused cleanly.
    {
        const SEED: u64 = 0x5EED_1234_ABCD_0002;
        const CASES: usize = 60;
        let db = TestDb::with(pool.clone(), |builder| builder.name("random_error")).await;
        let mut rng = Rng(SEED);
        let messages: Vec<(usize, String)> = (0..CASES)
            .map(|case| {
                let mut message = random_string(&mut rng);
                if case % 5 == 0 {
                    let at = rng.below(message.chars().count() as u64 + 1) as usize;
                    let index = message.char_indices().nth(at).map_or(message.len(), |(index, _)| index);
                    message.insert(index, '\0');
                }
                (case, message)
            })
            .collect();

        let gate = Arc::new(tokio::sync::Semaphore::new(8));
        let mut enqueues = tokio::task::JoinSet::new();
        for _ in 0..CASES {
            let queue = db.queue.clone();
            let gate = Arc::clone(&gate);
            enqueues.spawn(async move {
                let _permit = gate.acquire().await.unwrap();
                queue.enqueue_raw(new_job("random-error", |_| {})).await.unwrap().unwrap()
            });
        }
        while let Some(result) = enqueues.join_next().await {
            result.unwrap();
        }
        let claimed = db.queue.dequeue(CASES as i64, uuid::Uuid::now_v7()).await.unwrap();
        assert_eq!(claimed.len(), CASES);

        let mut checks = tokio::task::JoinSet::new();
        for (row, (case, message)) in claimed.into_iter().zip(messages) {
            let queue = db.queue.clone();
            let gate = Arc::clone(&gate);
            checks.spawn(async move {
                let _permit = gate.acquire().await.unwrap();
                let finished = queue.finish(&row, JobStatus::Failed, None, Some(&message)).await;
                let stored = queue.fetch_job(row.id).await.unwrap().expect("row");
                if message.contains('\0') {
                    assert!(
                        matches!(&finished, Err(Error::Config(reason)) if reason == "job error must not contain NUL"),
                        "seed {SEED:#x} case {case}: {finished:?}"
                    );
                    assert_eq!(
                        stored.status,
                        JobStatus::Running,
                        "seed {SEED:#x} case {case}: a refused finish moved the row"
                    );
                } else {
                    finished.unwrap_or_else(|error| panic!("seed {SEED:#x} case {case}: finish: {error}"));
                    assert_eq!(
                        stored.error.as_deref(),
                        Some(message.as_str()),
                        "seed {SEED:#x} case {case}: error text changed in storage"
                    );
                }
            });
        }
        while let Some(result) = checks.join_next().await {
            result.unwrap();
        }
    }

    // 3. Oversized error strings are truncated on a char boundary before storage.
    {
        let db = TestDb::with(pool, |builder| builder.name("oversized_error")).await;
        let id = db.queue.enqueue_raw(new_job("oversized-error", |_| {})).await.unwrap().unwrap();
        let message = "é".repeat(600_000);

        assert!(db.queue.abort_job(id, &message).await.unwrap());
        let stored = db.queue.fetch_job(id).await.unwrap().expect("aborted job").error.expect("stored error");

        assert!(stored.len() <= 1_048_576);
        assert!(stored.len() >= 1_048_573);
        assert!(stored.ends_with("… [truncated]"));
    }
}

// ---------------------------------------------------------------------------
// Connection accounting
// ---------------------------------------------------------------------------

/// A single-connection pool serializes without deadlocking, and a two-connection
/// pool serves far more full lifecycles than it has connections without leaking
/// backends.
#[sqlx::test(migrations = "./migrations")]
async fn test_pooled_connection_accounting_and_single_connection_serialization(pool: PgPool) {
    // 1. No operation needs two connections at once.
    {
        let db = TestDb::with(crate::pool_with_max(&pool, 1).await, |builder| builder.name("single_conn")).await;
        let work = async {
            let id = db.queue.enqueue_raw(new_job("single", |_| {})).await.unwrap().unwrap();
            let claimed = db.queue.dequeue(1, uuid::Uuid::now_v7()).await.unwrap();
            db.queue.finish(&claimed[0], JobStatus::Complete, Some(json!(1)), None).await.unwrap();
            db.queue.counts().await.unwrap();
            list_workers(&db.queue).await;
            db.queue.fetch_job(id).await.unwrap().expect("row");
            db.queue.jobs_page(pgqueue::JobFilter::default()).await.unwrap();
        };
        tokio::time::timeout(Duration::from_secs(30), work)
            .await
            .expect("an operation deadlocked on a single-connection pool");
    }

    // 2. Pooled connections are returned across many lifecycles without backend growth.
    {
        let db = TestDb::with(crate::pool_with_max(&pool, 2).await, |builder| builder.name("two_conn")).await;
        let backends = || async {
            sqlx::query_scalar::<_, i64>(
                "SELECT count(*) FROM pg_stat_activity
                 WHERE datname = current_database() AND pid <> pg_backend_pid()",
            )
            .fetch_one(&pool)
            .await
            .unwrap()
        };

        for _ in 0..4 {
            db.queue.counts().await.unwrap();
        }
        let baseline = backends().await;

        // 40 full lifecycles (200 borrows) through a 2-connection pool.
        for round in 0..40 {
            let id = db
                .queue
                .enqueue_raw(new_job("cycle", |_| {}))
                .await
                .unwrap_or_else(|error| panic!("round {round}: enqueue: {error}"))
                .unwrap();
            let claimed = db.queue.dequeue(1, uuid::Uuid::now_v7()).await.unwrap();
            db.queue.finish(&claimed[0], JobStatus::Complete, Some(json!(round)), None).await.unwrap();
            db.queue.fetch_job(id).await.unwrap().expect("row");
            db.queue.counts().await.unwrap();
        }

        let after = backends().await;
        assert!(after <= baseline + 1, "backend count grew from {baseline} to {after} across 40 lifecycles");
    }
}

// ---------------------------------------------------------------------------
// Fault injection
// ---------------------------------------------------------------------------

/// A pooled connection killed out from under the queue must not corrupt state:
/// the operation either fails cleanly or succeeds on a fresh connection, and
/// the queue keeps working afterwards. `pg_terminate_backend` is the closest
/// thing to a failover this suite can stage.
#[sqlx::test(migrations = "./migrations")]
async fn test_the_queue_recovers_when_its_backends_are_terminated(pool: PgPool) {
    let db = TestDb::new(pool.clone()).await;
    let mut committed = HashSet::new();

    for round in 0..6 {
        // Kill everything this database has open, mid-stream.
        sqlx::query(
            "SELECT pg_terminate_backend(pid) FROM pg_stat_activity
             WHERE datname = current_database() AND pid <> pg_backend_pid()",
        )
        .execute(&pool)
        .await
        .ok();

        // The enqueue either fails (the connection was killed under it) or
        // commits. Both are acceptable; silently losing a committed row is not.
        if let Ok(result) = db.queue.enqueue_raw(new_job("survivor", |_| {})).await {
            committed.insert(result.job_id());
        }
        // And the queue must be usable again immediately afterwards.
        let id = wait_until_enqueued(&db.queue, round).await;
        committed.insert(id);
    }

    for id in &committed {
        assert!(
            db.queue.fetch_job(*id).await.unwrap().is_some(),
            "job {id} reported as enqueued but is not in the table"
        );
    }
    let stored = sqlx::query_scalar::<_, i64>("SELECT count(*) FROM pgqueue.jobs").fetch_one(&pool).await.unwrap();
    assert_eq!(stored, committed.len() as i64, "the table holds rows the queue never reported enqueuing");
}

/// Retries an enqueue until the pool has replaced its terminated connections.
/// Bounded, so a queue that never recovers fails here instead of hanging.
async fn wait_until_enqueued(queue: &Queue, round: usize) -> uuid::Uuid {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
    loop {
        match queue.enqueue_raw(new_job("recovered", |_| {})).await {
            Ok(result) => return result.job_id(),
            Err(error) => {
                assert!(
                    tokio::time::Instant::now() < deadline,
                    "round {round}: queue never became usable again after its backends \
                     were terminated: {error}"
                );
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        }
    }
}

// ---------------------------------------------------------------------------
// Schema bounds, recovery clocks, and insert-skipping trigger
// ---------------------------------------------------------------------------

/// Attempt counter check constraints, max_attempts ceiling guards, active-row
/// clock constraints, and handling of a BEFORE INSERT trigger returning NULL.
#[sqlx::test(migrations = "./migrations")]
async fn test_schema_bounds_recovery_clocks_and_insert_trigger(pool: PgPool) {
    // 1. Attempt counter bounds refuse rows that would poison the claim.
    {
        let db = TestDb::with(pool.clone(), |builder| builder.name("attempt_bounds")).await;
        for (label, status, attempts, max_attempts) in [
            ("attempts at i32::MAX", "queued", 2147483647i32, 2147483647i32),
            ("max_attempts at i32::MAX", "queued", 0, 2147483647),
            ("negative attempts", "queued", -1, 1),
            ("zero max_attempts", "queued", 0, 0),
            ("attempts past max_attempts", "complete", 5, 3),
            ("queued with no attempt left", "queued", 3, 3),
        ] {
            let error = sqlx::query(
                "INSERT INTO pgqueue.jobs (queue, name, status, attempts, max_attempts)
                 VALUES ($1, 'poison', $2, $3, $4)",
            )
            .bind(db.queue.name())
            .bind(status)
            .bind(attempts)
            .bind(max_attempts)
            .execute(db.queue.pool())
            .await
            .expect_err(label);
            let code = match &error {
                sqlx::Error::Database(database_error) => database_error.code().map(|code| code.to_string()),
                other => panic!("{label}: expected a check violation, got {other}"),
            };
            assert_eq!(code.as_deref(), Some("23514"), "{label}: {error}");
        }

        db.queue.write_worker_info(uuid::Uuid::nil(), json!({}), None, Duration::from_secs(30)).await.unwrap();
        sqlx::query(
            "INSERT INTO pgqueue.jobs (queue, name, status, attempts, max_attempts)
             VALUES ($1, 'boundary', 'queued', 2147483645, 2147483646)",
        )
        .bind(db.queue.name())
        .execute(db.queue.pool())
        .await
        .unwrap();
        let batch = pgqueue::__test_support::dequeue_worker(&db.queue, 1, uuid::Uuid::nil()).await.unwrap();
        assert_eq!(batch.len(), 1, "the boundary row must be claimable");
        assert_eq!(batch[0].attempts, 2147483646);
        assert!(!db.queue.retry(&batch[0], "failed: boom").await.unwrap(), "no attempts remain at the cap");
        assert!(db.queue.finish(&batch[0], JobStatus::Failed, None, Some("failed: boom")).await.unwrap());
    }

    // 2. Attempt refunds and manual retries stop at the max_attempts ceiling.
    {
        let db = TestDb::with(pool.clone(), |builder| builder.name("attempt_ceiling")).await;
        let worker_id = uuid::Uuid::now_v7();
        db.queue.write_worker_info(worker_id, json!({}), None, Duration::from_secs(30)).await.unwrap();

        let running = sqlx::query_scalar::<_, uuid::Uuid>(
            "INSERT INTO pgqueue.jobs (queue, name, status, attempts, max_attempts, worker_id, started_at, touched_at)
             VALUES ($1, 'ceiling_running', 'running', 2147483646, 2147483646, $2, now(), now())
             RETURNING id",
        )
        .bind(db.queue.name())
        .bind(worker_id)
        .fetch_one(db.queue.pool())
        .await
        .unwrap();
        let row = db.queue.fetch_job(running).await.unwrap().expect("running row is retained");
        assert!(!db.queue.requeue_shutdown(&row, "cancelled").await.unwrap(), "nothing can be refunded at the ceiling");
        let unchanged = db.queue.fetch_job(running).await.unwrap().expect("running row is retained");
        assert_eq!(unchanged.status, JobStatus::Running, "a refused refund leaves the row alone");

        let failed = sqlx::query_scalar::<_, uuid::Uuid>(
            "INSERT INTO pgqueue.jobs (queue, name, status, attempts, max_attempts, completed_at)
             VALUES ($1, 'ceiling_failed', 'failed', 2147483646, 2147483646, now())
             RETURNING id",
        )
        .bind(db.queue.name())
        .fetch_one(db.queue.pool())
        .await
        .unwrap();
        assert_eq!(db.queue.retry_job_occurrence(failed, "manual retry").await.unwrap(), None);
        let source = db.queue.fetch_job(failed).await.unwrap().expect("failed row is retained");
        assert_eq!(source.retried_at, None, "a refused retry must not consume the row's one retry");
    }

    // 3. Active rows must carry started_at so recovery can read the clock.
    {
        let db = TestDb::with(pool.clone(), |builder| builder.name("active_clock")).await;
        for status in ["running", "aborting"] {
            let error = sqlx::query(
                "INSERT INTO pgqueue.jobs (queue, name, status, attempts, max_attempts, worker_id)
                 VALUES ($1, 'stranded', $2, 1, 3, gen_random_uuid())",
            )
            .bind(db.queue.name())
            .bind(status)
            .execute(&pool)
            .await
            .expect_err("an active row with no started_at must be refused");
            let database_error = error.as_database_error().expect("a constraint violation");
            assert_eq!(database_error.code().as_deref(), Some("23514"), "{error}");
            assert_eq!(
                database_error.constraint(),
                Some("jobs_active_started_at_check"),
                "refused by the wrong constraint: {error}"
            );
        }

        sqlx::query(
            "INSERT INTO pgqueue.jobs
                 (queue, name, dedupe_key, status, attempts, max_attempts, worker_id, started_at, touched_at)
             VALUES ($1, 'stranded', 'stranded-key', 'running', 1, 3, gen_random_uuid(),
                     now() - interval '1 hour', now() - interval '1 hour')",
        )
        .bind(db.queue.name())
        .execute(&pool)
        .await
        .expect("an active row carrying its clocks is accepted");

        let mut sweeper = db.queue.sweeper();
        let marked = sweeper.sweep().await.expect("sweep");
        assert_eq!(marked.cancelling.len(), 1, "the recoverable row must be marked: {marked:?}");
    }

    // 4. Last: a BEFORE INSERT trigger returning NULL returns Error::Config rather than panicking.
    {
        let db = TestDb::with(pool.clone(), |builder| builder.name("skip_trigger")).await;
        sqlx::raw_sql(
            "CREATE FUNCTION pgqueue.skip_insert() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RETURN NULL; END $$;
             CREATE TRIGGER skip_insert BEFORE INSERT ON pgqueue.jobs
                 FOR EACH ROW EXECUTE FUNCTION pgqueue.skip_insert();",
        )
        .execute(&pool)
        .await
        .unwrap();
        let is_skipped = |error: &Error| matches!(error, Error::Config(message) if message.contains("trigger"));

        let error = db.queue.enqueue_raw(new_job("skipped", |_| {})).await.map(|result| result.job_id()).unwrap_err();
        assert!(is_skipped(&error), "{error}");

        let mut transaction = pool.begin().await.unwrap();
        let error = db
            .queue
            .enqueue_raw_in(&mut transaction, new_job("skipped", |_| {}))
            .await
            .map(|result| result.job_id())
            .unwrap_err();
        assert!(is_skipped(&error), "{error}");
        transaction.rollback().await.unwrap();

        let stored = sqlx::query_scalar::<_, i64>("SELECT count(*) FROM pgqueue.jobs WHERE queue = 'skip_trigger'")
            .fetch_one(&pool)
            .await
            .unwrap();
        assert_eq!(stored, 0);
    }
}

// ---------------------------------------------------------------------------
// Indeterminate dequeue commits
// ---------------------------------------------------------------------------

async fn has_waiting_advisory_lock(pool: &PgPool) -> bool {
    sqlx::query_scalar::<_, bool>(
        "SELECT EXISTS (
             SELECT 1 FROM pg_locks
             WHERE locktype = 'advisory'
               AND database = (SELECT oid FROM pg_database WHERE datname = current_database())
               AND NOT granted
         )",
    )
    .fetch_one(pool)
    .await
    .unwrap()
}

/// Synchronous unacknowledged-claim resolution semantics, fencing, ordering,
/// lock behavior, and batch rollback.
#[sqlx::test(migrations = "./migrations")]
async fn test_unacknowledged_claim_resolution_semantics_and_ordering(pool: PgPool) {
    // 1. Committed vs uncommitted claims: refund committed, leave uncommitted untouched, keep intake open.
    {
        let db = TestDb::with(pool.clone(), |builder| builder.name("unacked_basic")).await;
        let worker_id = uuid::Uuid::now_v7();
        db.queue.write_worker_info(worker_id, json!({}), None, Duration::from_secs(30)).await.unwrap();

        let committed = db
            .queue
            .enqueue_raw(crate::with_config("unacked_committed", |config| config.max_attempts = 3))
            .await
            .unwrap()
            .job_id();
        let uncommitted = db.queue.enqueue_raw(new_job("unacked_pending", |_| {})).await.unwrap().job_id();

        let claimed = pgqueue::__test_support::dequeue_worker(&db.queue, 1, worker_id).await.unwrap();
        assert_eq!(claimed.len(), 1);
        let claimed = &claimed[0];
        assert_eq!(claimed.attempts, 1);

        let resolved = pgqueue::__test_support::requeue_unacknowledged_claims(
            &db.queue,
            worker_id,
            &[
                (claimed.id, claimed.attempts, claimed.started_at),
                (uncommitted, 1, None),
            ],
        )
        .await
        .unwrap();
        assert_eq!(resolved, 1, "only the committed claim matches a row");
        assert_eq!(db.queue.stats().retried, 0, "an attempt that never ran is refunded, not retried");
        assert_eq!(db.queue.stats().aborted, 0);

        let requeued = db.queue.fetch_job(committed).await.unwrap().expect("committed row is retained");
        assert_eq!(requeued.status, JobStatus::Queued);
        assert_eq!(requeued.attempts, 1, "the spent counter stays, so the old claim's writes remain fenced out");
        assert_eq!(requeued.max_attempts, 4, "the attempt that never ran is refunded");
        assert_eq!(requeued.worker_id, None);
        assert_eq!(requeued.error.as_deref(), Some("dequeue commit was not acknowledged"));
        assert_eq!(requeued.scheduled_at, claimed.scheduled_at, "an attempt that never ran earns no retry delay");

        let untouched = db.queue.fetch_job(uncommitted).await.unwrap().expect("uncommitted row is retained");
        assert_eq!(untouched.status, JobStatus::Queued);
        assert_eq!(untouched.attempts, 0);
        assert_eq!(untouched.error, None);

        let accepting = sqlx::query_scalar::<_, bool>("SELECT accepting FROM pgqueue.workers WHERE id = $1")
            .bind(worker_id)
            .fetch_one(db.queue.pool())
            .await
            .unwrap();
        assert!(accepting, "resolving unacknowledged claims must not close a live worker's intake");
        let reclaimed = pgqueue::__test_support::dequeue_worker(&db.queue, 1, worker_id).await.unwrap();
        assert_eq!(reclaimed.len(), 1);
        assert_eq!(reclaimed[0].id, committed);
        assert_eq!(reclaimed[0].attempts, 2);
    }

    // 2. Reclaims a sweeper-marked row and clears the sweeper marker pair.
    {
        let db = TestDb::with(pool.clone(), |builder| builder.name("unacked_swept")).await;
        let worker_id = uuid::Uuid::now_v7();
        db.queue.write_worker_info(worker_id, json!({}), None, Duration::from_secs(30)).await.unwrap();
        db.queue.enqueue_raw(crate::with_config("unacked_swept", |config| config.max_attempts = 2)).await.unwrap();
        let claimed = pgqueue::__test_support::dequeue_worker(&db.queue, 1, worker_id).await.unwrap();
        let claimed = &claimed[0];

        sqlx::query(
            r#"UPDATE pgqueue.jobs
               SET status = 'aborting', error = 'swept', result = '"pgqueue:swept"'::jsonb
               WHERE id = $1"#,
        )
        .bind(claimed.id)
        .execute(db.queue.pool())
        .await
        .unwrap();

        let resolved = pgqueue::__test_support::requeue_unacknowledged_claims(
            &db.queue,
            worker_id,
            &[(claimed.id, claimed.attempts, claimed.started_at)],
        )
        .await
        .unwrap();
        assert_eq!(resolved, 1);
        let requeued = db.queue.fetch_job(claimed.id).await.unwrap().expect("row is retained");
        assert_eq!(requeued.status, JobStatus::Queued);
        assert_eq!(requeued.attempts, 1);
        assert_eq!(requeued.max_attempts, 3);
        assert_eq!(requeued.result, None, "the sweeper's marker pair must not survive the requeue");
        assert_eq!(requeued.error.as_deref(), Some("dequeue commit was not acknowledged"));
    }

    // 3. Dropping an armed dequeue commit guard hands claims to the background resolver.
    {
        let db = TestDb::with(pool.clone(), |builder| builder.name("unacked_cancelled")).await;
        let worker_id = uuid::Uuid::now_v7();
        db.queue.write_worker_info(worker_id, json!({}), None, Duration::from_secs(30)).await.unwrap();
        let committed = db
            .queue
            .enqueue_raw(crate::with_config("unacked_cancelled", |config| config.max_attempts = 2))
            .await
            .unwrap()
            .job_id();
        let claimed = pgqueue::__test_support::dequeue_worker(&db.queue, 1, worker_id).await.unwrap();
        let claimed = &claimed[0];

        pgqueue::__test_support::drop_armed_dequeue_claim_guard(
            &db.queue,
            worker_id,
            &[(claimed.id, claimed.attempts, claimed.started_at)],
        );

        crate::wait_until(
            Duration::from_secs(10),
            Duration::from_millis(10),
            "the dropped guard never handed the claim back",
            || async {
                db.queue.fetch_job(committed).await.unwrap().is_some_and(|row| row.status == JobStatus::Queued)
            },
        )
        .await;
        let row = db.queue.fetch_job(committed).await.unwrap().expect("requeued row is retained");
        assert_eq!(row.attempts, 1);
        assert_eq!(row.max_attempts, 3, "the attempt that never ran is refunded");
        assert_eq!(row.worker_id, None);
        assert_eq!(row.error.as_deref(), Some("dequeue commit was not acknowledged"));
    }

    // 4. Unacknowledged claim at the attempt ceiling finishes aborted.
    {
        let db = TestDb::with(pool.clone(), |builder| builder.name("unacked_ceiling")).await;
        let worker_id = uuid::Uuid::now_v7();
        db.queue.write_worker_info(worker_id, json!({}), None, Duration::from_secs(30)).await.unwrap();
        let ceiling = sqlx::query_scalar::<_, uuid::Uuid>(
            "INSERT INTO pgqueue.jobs (queue, name, status, attempts, max_attempts, worker_id, started_at, touched_at)
             VALUES ($1, 'unacked_ceiling', 'running', 2147483646, 2147483646, $2, now(), now())
             RETURNING id",
        )
        .bind(db.queue.name())
        .bind(worker_id)
        .fetch_one(db.queue.pool())
        .await
        .unwrap();

        let resolved = pgqueue::__test_support::requeue_unacknowledged_claims(
            &db.queue,
            worker_id,
            &[(ceiling, 2147483646, None)],
        )
        .await
        .unwrap();

        assert_eq!(resolved, 0, "nothing was requeued; the ceiling row finished instead");
        let row = db.queue.fetch_job(ceiling).await.unwrap().expect("aborted row is retained");
        assert_eq!(row.status, JobStatus::Aborted);
        assert_eq!(row.error.as_deref(), Some("dequeue commit was not acknowledged"));
        assert_eq!(row.result, None);
        assert_eq!(db.queue.stats().aborted, 1);
        assert_eq!(db.queue.stats().retried, 0);
    }

    // 5. Resolution waits behind an in-flight claim transaction before reading.
    {
        let db = TestDb::with(pool.clone(), |builder| builder.name("unacked_ordered")).await;
        let worker_id = uuid::Uuid::now_v7();
        db.queue.write_worker_info(worker_id, json!({}), None, Duration::from_secs(30)).await.unwrap();
        let job_id = db
            .queue
            .enqueue_raw(crate::with_config("unacked_ordered", |config| config.max_attempts = 2))
            .await
            .unwrap()
            .job_id();

        let mut claim = db.queue.pool().begin().await.unwrap();
        let claimed = claim_in(&mut claim, &db, worker_id).await;
        assert_eq!(claimed.len(), 1);
        let claimed = (claimed[0].id, claimed[0].attempts, claimed[0].started_at);
        assert_eq!(claimed.0, job_id);

        let resolver_queue = db.queue.clone();
        let resolver = tokio::spawn(async move {
            pgqueue::__test_support::requeue_unacknowledged_claims(&resolver_queue, worker_id, &[claimed]).await
        });
        crate::wait_until(
            Duration::from_secs(5),
            Duration::from_millis(5),
            "resolution never queued behind the claim's advisory lock",
            || has_waiting_advisory_lock(&pool),
        )
        .await;
        assert!(!resolver.is_finished(), "resolution must be ordered behind the in-flight claim transaction");
        assert_eq!(
            db.queue.fetch_job(job_id).await.unwrap().unwrap().status,
            JobStatus::Queued,
            "nothing may be settled while the claim is unresolved"
        );

        claim.commit().await.unwrap();
        let requeued = tokio::time::timeout(Duration::from_secs(10), resolver).await.unwrap().unwrap().unwrap();
        assert_eq!(requeued, 1, "once the commit is visible the claim matches and is given back");
        let row = db.queue.fetch_job(job_id).await.unwrap().expect("requeued row is retained");
        assert_eq!(row.status, JobStatus::Queued);
        assert_eq!(row.attempts, 1);
        assert_eq!(row.max_attempts, 3, "the attempt that never ran is refunded");
    }

    // 6. Resolution uses started_at to leave a later claim of the same row alone.
    {
        let db = TestDb::with(pool.clone(), |builder| builder.name("unacked_reclaimed")).await;
        let worker_id = uuid::Uuid::now_v7();
        db.queue.write_worker_info(worker_id, json!({}), None, Duration::from_secs(30)).await.unwrap();
        let job_id = db
            .queue
            .enqueue_raw(crate::with_config("unacked_reclaimed", |config| config.max_attempts = 2))
            .await
            .unwrap()
            .job_id();

        let mut lost = db.queue.pool().begin().await.unwrap();
        let lost_claim = claim_in(&mut lost, &db, worker_id).await;
        lost.rollback().await.unwrap();
        assert_eq!(lost_claim.len(), 1);
        let lost_claim = &lost_claim[0];

        let live = pgqueue::__test_support::dequeue_worker(&db.queue, 1, worker_id).await.unwrap();
        assert_eq!(live.len(), 1);
        let live = &live[0];
        assert_eq!(
            (live.id, live.attempts, live.worker_id),
            (lost_claim.id, lost_claim.attempts, lost_claim.worker_id),
            "the two claims share every guard but their stamp"
        );
        assert_ne!(live.started_at, lost_claim.started_at);

        let resolved = pgqueue::__test_support::requeue_unacknowledged_claims(
            &db.queue,
            worker_id,
            &[(lost_claim.id, lost_claim.attempts, lost_claim.started_at)],
        )
        .await
        .unwrap();

        assert_eq!(resolved, 0, "a claim that never landed matches no row");
        let row = db.queue.fetch_job(job_id).await.unwrap().expect("row is retained");
        assert_eq!(row.status, JobStatus::Running, "the live claim was taken away or aborted");
        assert_eq!(row.worker_id, Some(worker_id));
        assert_eq!(row.started_at, live.started_at);
        assert_eq!(row.max_attempts, 2, "an attempt that is running was refunded");
        assert_eq!(row.error, None);
    }

    // 7. A claim takes nothing rather than wait for its resolution lock; other workers proceed.
    {
        let db = TestDb::with(pool.clone(), |builder| builder.name("unacked_nonblocking")).await;
        let worker_id = uuid::Uuid::now_v7();
        db.queue.write_worker_info(worker_id, json!({}), None, Duration::from_secs(30)).await.unwrap();
        let job_id = db.queue.enqueue_raw(new_job("unacked_resolving", |_| {})).await.unwrap().job_id();

        let mut resolver = db.queue.pool().begin().await.unwrap();
        sqlx::query("SELECT pg_advisory_xact_lock($1, hashtext($2))")
            .bind(pgqueue::__test_support::claim_resolution_lock_key(&db.database))
            .bind(worker_id.to_string())
            .execute(&mut *resolver)
            .await
            .unwrap();

        let claimed = tokio::time::timeout(
            Duration::from_secs(5),
            pgqueue::__test_support::dequeue_worker(&db.queue, 1, worker_id),
        )
        .await
        .expect("the claim waited for the resolution lock")
        .unwrap();
        assert!(claimed.is_empty(), "a claim ran while its worker's claims were being resolved");
        assert_eq!(db.queue.fetch_job(job_id).await.unwrap().unwrap().status, JobStatus::Queued);

        let other = uuid::Uuid::now_v7();
        db.queue.write_worker_info(other, json!({}), None, Duration::from_secs(30)).await.unwrap();
        let second = db.queue.enqueue_raw(new_job("unacked_resolving", |_| {})).await.unwrap().job_id();
        let claimed = pgqueue::__test_support::dequeue_worker(&db.queue, 1, other).await.unwrap();
        assert_eq!(claimed.iter().map(|job| job.id).collect::<Vec<_>>(), [job_id]);
        resolver.rollback().await.unwrap();
        let claimed = pgqueue::__test_support::dequeue_worker(&db.queue, 1, worker_id).await.unwrap();
        assert_eq!(claimed.iter().map(|job| job.id).collect::<Vec<_>>(), [second]);
    }

    // 8. Concurrent claims of one worker both take work via shared resolution lock + SKIP LOCKED.
    {
        let db = TestDb::with(pool.clone(), |builder| builder.name("unacked_concurrent")).await;
        let worker_id = uuid::Uuid::now_v7();
        db.queue.write_worker_info(worker_id, json!({}), None, Duration::from_secs(30)).await.unwrap();
        let first = db.queue.enqueue_raw(new_job("unacked_resolving", |_| {})).await.unwrap().job_id();
        let second = db.queue.enqueue_raw(new_job("unacked_resolving", |_| {})).await.unwrap().job_id();

        let mut in_flight = db.queue.pool().begin().await.unwrap();
        let held = claim_in(&mut in_flight, &db, worker_id).await;
        assert_eq!(held.iter().map(|job| job.id).collect::<Vec<_>>(), [first]);

        let claimed = tokio::time::timeout(
            Duration::from_secs(5),
            pgqueue::__test_support::dequeue_worker(&db.queue, 1, worker_id),
        )
        .await
        .expect("the claim waited for its own worker's claim to commit")
        .unwrap();
        assert_eq!(
            claimed.iter().map(|job| job.id).collect::<Vec<_>>(),
            [second],
            "the claim was refused while its own worker's claim was in flight"
        );
        in_flight.rollback().await.unwrap();
    }

    // 9. A resolver row-lock timeout rolls back the whole batch cleanly.
    {
        let db = TestDb::with(pool, |builder| builder.name("unacked_batch_rollback")).await;
        let worker_id = uuid::Uuid::now_v7();
        db.queue.write_worker_info(worker_id, json!({}), None, Duration::from_secs(30)).await.unwrap();
        for _ in 0..2 {
            db.queue
                .enqueue_raw(crate::with_config("unacked_batch_rollback", |config| config.max_attempts = 2))
                .await
                .unwrap();
        }
        let held = pgqueue::__test_support::dequeue_worker(&db.queue, 2, worker_id).await.unwrap();
        assert_eq!(held.len(), 2);
        let claims = held.iter().map(|row| (row.id, row.attempts, row.started_at)).collect::<Vec<_>>();
        let row_lock = hold_row_lock(db.queue.pool(), held[1].id).await;

        let error = tokio::time::timeout(
            Duration::from_secs(5),
            pgqueue::__test_support::requeue_unacknowledged_claims(&db.queue, worker_id, &claims),
        )
        .await
        .expect("the resolver waited indefinitely on a locked row")
        .unwrap_err();
        assert!(matches!(error, Error::Db(sqlx::Error::Database(error)) if error.code().as_deref() == Some("55P03")));
        for claim in &held {
            let row = db.queue.fetch_job(claim.id).await.unwrap().unwrap();
            assert_eq!(row.status, JobStatus::Running);
            assert_eq!(row.max_attempts, 2, "a failed pass granted a partial refund");
            assert_eq!(row.refunds, 0);
        }
        assert!(
            sqlx::query_scalar::<_, bool>("SELECT pg_try_advisory_xact_lock_shared($1, hashtext($2))")
                .bind(pgqueue::__test_support::claim_resolution_lock_key(&db.database))
                .bind(worker_id.to_string())
                .fetch_one(db.queue.pool())
                .await
                .unwrap(),
            "a failed pass kept the worker's exclusive resolution lock"
        );

        row_lock.rollback().await.unwrap();
        assert_eq!(
            pgqueue::__test_support::requeue_unacknowledged_claims(&db.queue, worker_id, &claims).await.unwrap(),
            2
        );
        for claim in &held {
            let row = db.queue.fetch_job(claim.id).await.unwrap().unwrap();
            assert_eq!(row.status, JobStatus::Queued);
            assert_eq!(row.max_attempts, 3, "a retry must refund each claim exactly once");
            assert_eq!(row.refunds, 1);
        }
    }
}

/// A background resolver blocked behind a stuck claim or a locked row still
/// leaves its worker claiming unrelated jobs, and settles once unblocked.
#[sqlx::test(migrations = "./migrations")]
async fn test_a_blocked_resolver_leaves_its_worker_claiming(pool: PgPool) {
    let stuck_case = async {
        let db = TestDb::with(pool.clone(), |builder| builder.name("resolver_stuck_claim")).await;
        let worker_id = uuid::Uuid::now_v7();
        db.queue.write_worker_info(worker_id, json!({}), None, Duration::from_secs(30)).await.unwrap();
        let stuck_id = db
            .queue
            .enqueue_raw(crate::with_config("unacked_stuck", |config| config.max_attempts = 2))
            .await
            .unwrap()
            .job_id();

        let mut stuck = db.queue.pool().begin().await.unwrap();
        let held = claim_in(&mut stuck, &db, worker_id).await;
        assert_eq!(held.iter().map(|job| job.id).collect::<Vec<_>>(), [stuck_id]);
        pgqueue::__test_support::drop_armed_dequeue_claim_guard(
            &db.queue,
            worker_id,
            &[(held[0].id, held[0].attempts, held[0].started_at)],
        );
        crate::wait_until(
            Duration::from_secs(5),
            Duration::from_millis(5),
            "detached resolver never attempted the advisory lock",
            || has_waiting_advisory_lock(&pool),
        )
        .await;

        let next = db.queue.enqueue_raw(new_job("unacked_stuck", |_| {})).await.unwrap().job_id();
        let claimed = crate::wait_for_some(
            Duration::from_secs(10),
            Duration::from_millis(10),
            "the worker stopped claiming while its resolver waited on a stuck claim",
            || async {
                let claimed = tokio::time::timeout(
                    Duration::from_secs(5),
                    pgqueue::__test_support::dequeue_worker(&db.queue, 1, worker_id),
                )
                .await
                .expect("the claim waited behind the resolver")
                .unwrap();
                (!claimed.is_empty()).then_some(claimed)
            },
        )
        .await;
        assert_eq!(claimed.iter().map(|job| job.id).collect::<Vec<_>>(), [next]);

        stuck.commit().await.unwrap();
        crate::wait_until(
            Duration::from_secs(15),
            Duration::from_millis(15),
            "the resolver never settled the claim once it committed",
            || async { db.queue.fetch_job(stuck_id).await.unwrap().is_some_and(|row| row.status == JobStatus::Queued) },
        )
        .await;
        let row = db.queue.fetch_job(stuck_id).await.unwrap().expect("requeued row is retained");
        assert_eq!(row.max_attempts, 3, "the attempt that never ran is refunded");
    };

    let locked_row_case = async {
        let db = TestDb::with(pool.clone(), |builder| builder.name("resolver_locked_row")).await;
        let worker_id = uuid::Uuid::now_v7();
        db.queue.write_worker_info(worker_id, json!({}), None, Duration::from_secs(30)).await.unwrap();
        let stuck_id = db
            .queue
            .enqueue_raw(crate::with_config("unacked_locked_row", |config| config.max_attempts = 2))
            .await
            .unwrap()
            .job_id();
        let held = pgqueue::__test_support::dequeue_worker(&db.queue, 1, worker_id).await.unwrap();
        assert_eq!(held.iter().map(|job| job.id).collect::<Vec<_>>(), [stuck_id]);

        let row_lock = hold_row_lock(db.queue.pool(), stuck_id).await;
        // Counted rather than caught in the act: past its first try, the resolver holds its lock for milliseconds.
        let mut stats = Stats::new(&db.database).await;
        let passes = stats.since_now("WITH owned AS MATERIALIZED%").await;
        pgqueue::__test_support::drop_armed_dequeue_claim_guard(
            &db.queue,
            worker_id,
            &[(held[0].id, held[0].attempts, held[0].started_at)],
        );
        stats.wait_for_calls(&passes, 1, "the resolver never passed over the locked row").await;

        let next = db.queue.enqueue_raw(new_job("unacked_locked_row", |_| {})).await.unwrap().job_id();
        let claimed = crate::wait_for_some(
            Duration::from_secs(5),
            Duration::from_millis(15),
            "the worker stopped claiming while its resolver waited on a locked row",
            || async {
                let claimed = pgqueue::__test_support::dequeue_worker(&db.queue, 1, worker_id).await.unwrap();
                (!claimed.is_empty()).then_some(claimed)
            },
        )
        .await;
        assert_eq!(claimed.iter().map(|job| job.id).collect::<Vec<_>>(), [next]);
        assert_eq!(db.queue.fetch_job(stuck_id).await.unwrap().unwrap().status, JobStatus::Running);

        row_lock.rollback().await.unwrap();
        crate::wait_until(
            Duration::from_secs(15),
            Duration::from_millis(15),
            "the resolver never settled the claim once its row lock was released",
            || async { db.queue.fetch_job(stuck_id).await.unwrap().is_some_and(|row| row.status == JobStatus::Queued) },
        )
        .await;
        let row = db.queue.fetch_job(stuck_id).await.unwrap().unwrap();
        assert_eq!(row.max_attempts, 3, "the attempt that never ran is refunded once");
        assert_eq!(row.refunds, 1);
    };

    tokio::join!(stuck_case, locked_row_case);
}

/// A background resolver refunds unlocked siblings while one is locked, and is
/// not starved by overlapping claims of its own worker.
#[sqlx::test(migrations = "./migrations")]
async fn test_background_resolver_handles_locked_siblings_and_overlapping_claims(pool: PgPool) {
    let sibling_locked = async {
        const NAME: &str = "resolver_sibling_locked";
        let db = TestDb::with(pool.clone(), |builder| builder.name(NAME)).await;
        // Shorter than the resolver's lock timeout, so that PostgreSQL reports a locked row with another SQLSTATE.
        // Applied in `after_connect` once setup finishes so replacement connections after a failed pass keep it too.
        let enforce_timeout = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let enforce = Arc::clone(&enforce_timeout);
        let resolver_pool = sqlx::postgres::PgPoolOptions::new()
            .max_connections(1)
            .after_connect(move |connection, _| {
                let enforce = Arc::clone(&enforce);
                Box::pin(async move {
                    if enforce.load(std::sync::atomic::Ordering::Acquire) {
                        sqlx::query("SET statement_timeout = '150ms'").execute(connection).await?;
                    }
                    Ok(())
                })
            })
            .connect_with(pool.connect_options().as_ref().clone())
            .await
            .unwrap();
        let resolver = TestDb::with(resolver_pool, |builder| builder.name(NAME)).await;
        enforce_timeout.store(true, std::sync::atomic::Ordering::Release);
        sqlx::query("SET statement_timeout = '150ms'").execute(resolver.queue.pool()).await.unwrap();
        let worker_id = uuid::Uuid::now_v7();
        db.queue.write_worker_info(worker_id, json!({}), None, Duration::from_secs(30)).await.unwrap();
        for _ in 0..2 {
            db.queue.enqueue_raw(crate::with_config("lost_ack", |config| config.timeout = None)).await.unwrap();
        }
        let held = pgqueue::__test_support::dequeue_worker(&db.queue, 2, worker_id).await.unwrap();
        let claims = held.iter().map(|row| (row.id, row.attempts, row.started_at)).collect::<Vec<_>>();
        let holder = hold_row_lock(&pool, held[0].id).await;
        pgqueue::__test_support::drop_armed_dequeue_claim_guard(&resolver.queue, worker_id, &claims);
        let wait_for_refund = async |id| {
            crate::wait_until(
                Duration::from_secs(5),
                Duration::from_millis(15),
                "claim was never refunded",
                || async {
                    let current = db.queue.fetch_job(id).await.unwrap().unwrap();
                    current.status == JobStatus::Queued && current.refunds == 1
                },
            )
            .await;
        };
        wait_for_refund(held[1].id).await;
        assert_eq!(db.queue.fetch_job(held[0].id).await.unwrap().unwrap().status, JobStatus::Running);
        holder.rollback().await.unwrap();
        wait_for_refund(held[0].id).await;
    };

    let overlapping_claims = async {
        let db = TestDb::with(pool.clone(), |builder| builder.name("resolver_overlapping")).await;
        let worker_id = uuid::Uuid::now_v7();
        db.queue.write_worker_info(worker_id, json!({}), None, Duration::from_secs(30)).await.unwrap();
        let job_id = db
            .queue
            .enqueue_raw(crate::with_config("unacked_overlapped", |config| config.max_attempts = 2))
            .await
            .unwrap()
            .job_id();

        let mut lost = db.queue.pool().begin().await.unwrap();
        let claimed = claim_in(&mut lost, &db, worker_id).await;
        lost.commit().await.unwrap();
        assert_eq!(claimed.iter().map(|job| job.id).collect::<Vec<_>>(), [job_id]);

        let stop = tokio_util::sync::CancellationToken::new();
        let (holding_tx, holding_rx) = tokio::sync::oneshot::channel();
        let relay = tokio::spawn({
            let relay_pool = crate::pool_with_max(&pool, 2).await;
            let key = pgqueue::__test_support::claim_resolution_lock_key(&db.database);
            let stop = stop.clone();
            async move {
                let mut holding = relay_pool.begin().await.unwrap();
                let held = try_claim_side_of_resolution_lock(&mut holding, key, worker_id).await;
                holding_tx.send(held).unwrap();
                while !stop.is_cancelled() {
                    let mut next = relay_pool.begin().await.unwrap();
                    try_claim_side_of_resolution_lock(&mut next, key, worker_id).await;
                    holding.commit().await.unwrap();
                    holding = next;
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
                holding.commit().await.unwrap();
            }
        });
        assert!(holding_rx.await.unwrap(), "nothing else holds the lock yet, so the first claim must take it");

        pgqueue::__test_support::drop_armed_dequeue_claim_guard(
            &db.queue,
            worker_id,
            &[(claimed[0].id, claimed[0].attempts, claimed[0].started_at)],
        );
        crate::wait_until(
            Duration::from_secs(15),
            Duration::from_millis(15),
            "the resolver was starved by the overlapping claims of its own worker",
            || async { db.queue.fetch_job(job_id).await.unwrap().is_some_and(|row| row.status == JobStatus::Queued) },
        )
        .await;
        stop.cancel();
        relay.await.unwrap();
        let row = db.queue.fetch_job(job_id).await.unwrap().expect("requeued row is retained");
        assert_eq!(row.max_attempts, 3, "the attempt that never ran is refunded");
        assert_eq!(row.worker_id, None);
    };

    tokio::join!(sibling_locked, overlapping_claims);
}

#[sqlx::test(migrations = "./migrations")]
async fn test_background_resolver_splits_claims_that_exceed_the_transaction_timeout(pool: PgPool) {
    let db = TestDb::new(pool.clone()).await;
    let worker = uuid::Uuid::now_v7();
    db.queue.write_worker_info(worker, json!({}), None, Duration::from_secs(60)).await.unwrap();
    for _ in 0..4 {
        db.queue.enqueue_raw(crate::with_config("lost_batch", |config| config.timeout = None)).await.unwrap();
    }
    let held = pgqueue::__test_support::dequeue_worker(&db.queue, 4, worker).await.unwrap();
    let claims = held.iter().map(|row| (row.id, row.attempts, row.started_at)).collect::<Vec<_>>();
    sqlx::raw_sql(
        "CREATE FUNCTION slow_refund() RETURNS trigger LANGUAGE plpgsql AS $$
         BEGIN PERFORM pg_sleep(0.1); RETURN NEW; END $$;
         CREATE TRIGGER slow_refund BEFORE UPDATE ON pgqueue.jobs
         FOR EACH ROW WHEN (NEW.refunds > OLD.refunds) EXECUTE FUNCTION slow_refund()",
    )
    .execute(&pool)
    .await
    .unwrap();
    let options = pool.connect_options().as_ref().clone().options([("transaction_timeout", "350ms")]);
    let recovery = TestDb::new(sqlx::postgres::PgPoolOptions::new().connect_with(options).await.unwrap()).await;
    pgqueue::__test_support::drop_armed_dequeue_claim_guard(&recovery.queue, worker, &claims);
    crate::wait_until(Duration::from_secs(30), Duration::from_millis(15), "recovery never made progress", || async {
        sqlx::query_scalar::<_, i64>("SELECT count(*) FROM pgqueue.jobs WHERE status = 'queued' AND refunds = 1")
            .fetch_one(&pool)
            .await
            .unwrap()
            == 4
    })
    .await;
}

/// Takes the claim side of `worker_id`'s resolution lock in `transaction` the way the claim does — shared, tried, and
/// refused without waiting while a resolver holds or awaits it — and reports whether it got it.
async fn try_claim_side_of_resolution_lock(
    transaction: &mut sqlx::PgTransaction<'_>,
    key: i32,
    worker_id: uuid::Uuid,
) -> bool {
    sqlx::query_scalar::<_, bool>("SELECT pg_try_advisory_xact_lock_shared($1, hashtext($2))")
        .bind(key)
        .bind(worker_id.to_string())
        .fetch_one(&mut **transaction)
        .await
        .unwrap()
}

// ---------------------------------------------------------------------------
// Sessions whose client is gone
// ---------------------------------------------------------------------------

#[pgqueue::job(name = "idle_bound_batched")]
async fn idle_bound_batched(_: String) -> anyhow::Result<()> {
    Ok(())
}

/// Asserts that every write recorded since the last read ran under the queue's own idle bound, and that there was one.
async fn assert_idle_bounded(pool: &PgPool, what: &str) {
    let seen = crate::idle_bounds_seen(pool).await;
    assert!(!seen.is_empty(), "{what} wrote nothing");
    assert!(
        seen.iter().all(|(_, setting)| setting == crate::QUEUE_TRANSACTION_IDLE_BOUND),
        "{what} ran in a transaction the server would keep idle for as long as TCP takes to notice a dead client: \
         {seen:?}"
    );
}

/// Every transaction the queue owns bounds `idle_in_transaction_session_timeout`,
/// leaves caller transactions untouched, restores the session's setting, and only
/// tightens what the session already has.
#[sqlx::test(migrations = "./migrations")]
async fn test_the_queues_idle_transaction_timeout_bounds(pool: PgPool) {
    crate::record_idle_bounds(&pool).await;

    // 1. Every queue-owned transaction bounds idle time; single-statement writes and caller txs stay unchanged.
    {
        let db = TestDb::new(crate::pool_with_max(&pool, 1).await).await;
        let worker_id = uuid::Uuid::now_v7();
        for heartbeat in [
            "a consumer's first heartbeat",
            "a consumer's later heartbeat",
        ] {
            db.queue.write_worker_info(worker_id, json!({}), None, Duration::from_secs(30)).await.unwrap();
            assert_idle_bounded(&pool, heartbeat).await;
        }

        let keyless = db.queue.enqueue_raw(new_job("idle_bound", |_| {})).await.unwrap().job_id();
        let seen = crate::idle_bounds_seen(&pool).await;
        assert!(
            seen.iter().all(|(_, setting)| setting == "0"),
            "a single statement is no transaction of the queue's own: {seen:?}"
        );

        db.queue.enqueue_raw(new_job("idle_bound", |job| job.dedupe_key = Some("idle:single".into()))).await.unwrap();
        let seen = crate::idle_bounds_seen(&pool).await;
        assert!(
            seen.iter().all(|(_, setting)| setting == "0"),
            "a single-statement keyed enqueue is no transaction of the queue's own: {seen:?}"
        );
        db.queue.enqueue_batch([idle_bound_batched::job("".into()).dedupe_key("idle:batch")]).await.unwrap();
        assert_idle_bounded(&pool, "a keyed batch").await;
        let large = (0..4)
            .map(|index| idle_bound_batched::job("x".repeat(1_000_000)).dedupe_key(format!("idle:large:{index}")));
        db.queue.enqueue_batch(large).await.unwrap();
        assert_eq!(crate::idle_bounds_seen(&pool).await, [("INSERT jobs".to_owned(), "45s".to_owned())]);

        let claimed = pgqueue::__test_support::dequeue_worker(&db.queue, 1, worker_id).await.unwrap();
        assert_eq!(claimed.iter().map(|job| job.id).collect::<Vec<_>>(), [keyless]);
        assert_idle_bounded(&pool, "a dequeue claim").await;
        let claims = [(claimed[0].id, claimed[0].attempts, claimed[0].started_at)];
        assert_eq!(
            pgqueue::__test_support::requeue_unacknowledged_claims(&db.queue, worker_id, &claims).await.unwrap(),
            1
        );
        assert_idle_bounded(&pool, "an unacknowledged-claim resolution").await;
        pgqueue::__test_support::write_worker_lease_within(
            &db.queue,
            worker_id,
            Duration::from_secs(30),
            Duration::from_secs(10),
        )
        .await
        .unwrap();
        assert_idle_bounded(&pool, "a lease write held to a deadline").await;

        assert!(db.queue.abort_job(keyless, "terminal").await.unwrap());
        assert_idle_bounded(&pool, "an abort").await;
        assert!(db.queue.retry_job(keyless, "again").await.unwrap());
        assert_idle_bounded(&pool, "a manual retry").await;

        let consumer = crate::leased_consumer(&db.queue, uuid::Uuid::now_v7()).await;
        let attempt = consumer.dequeue(1).await.unwrap().into_iter().next().expect("a queued job to claim");
        let dropped = attempt.job().id;
        crate::idle_bounds_seen(&pool).await;
        drop(attempt);
        crate::wait_until(
            Duration::from_secs(10),
            Duration::from_millis(10),
            "the dropped attempt was not recovered",
            || async { db.queue.fetch_job(dropped).await.unwrap().is_some_and(|row| row.status != JobStatus::Running) },
        )
        .await;
        assert_idle_bounded(&pool, "a dropped attempt's recovery").await;

        let mut caller = db.queue.pool().begin().await.unwrap();
        db.queue
            .enqueue_raw_in(&mut caller, new_job("idle_bound", |job| job.dedupe_key = Some("idle:caller".into())))
            .await
            .unwrap();
        caller.commit().await.unwrap();
        assert_eq!(
            crate::idle_bounds_seen(&pool).await,
            [("INSERT jobs".to_owned(), "0".to_owned())],
            "a caller's transaction must be left as its session has it"
        );
        let session = sqlx::query_scalar::<_, String>("SHOW idle_in_transaction_session_timeout")
            .fetch_one(db.queue.pool())
            .await
            .unwrap();
        assert_eq!(session, "0", "the session's own setting must be back once the queue's transactions end");
    }

    // 2. The bound only tightens what the session already has.
    for (session, within) in [
        ("20s", "20s"),
        ("1min", crate::QUEUE_TRANSACTION_IDLE_BOUND),
    ] {
        let options =
            pool.connect_options().as_ref().clone().options([("idle_in_transaction_session_timeout", session)]);
        let db =
            TestDb::new(sqlx::postgres::PgPoolOptions::new().max_connections(1).connect_with(options).await.unwrap())
                .await;
        db.queue
            .enqueue_batch([idle_bound_batched::job("".into()).dedupe_key(format!("idle:{session}"))])
            .await
            .unwrap();
        assert_eq!(
            crate::idle_bounds_seen(&pool).await,
            [("INSERT jobs".to_owned(), within.to_owned())],
            "a session set to {session}"
        );
        let after = sqlx::query_scalar::<_, String>("SHOW idle_in_transaction_session_timeout")
            .fetch_one(db.queue.pool())
            .await
            .unwrap();
        assert_eq!(after, session, "the session's own setting must be back once the queue's transaction ends");
    }
}

// ---------------------------------------------------------------------------
// Numeric fidelity and document size limits across `jsonb`
// ---------------------------------------------------------------------------

#[pgqueue::job]
async fn numeric_payload(_: Value) {}

/// Bit-exact float round trips, unrepresentable JSON number refusals, PostgreSQL
/// and f64 boundary validation, number-expansion size accounting, and oversized
/// document refusals across every unbounded JSONB writer.
#[sqlx::test(migrations = "./migrations")]
async fn test_json_numeric_fidelity_and_document_size_limits(pool: PgPool) {
    // 1. Float payloads and results round-trip bit-for-bit, and sentinel floats do not wedge claims.
    {
        let db = TestDb::with(pool.clone(), |builder| builder.name("float_roundtrip")).await;
        let probes: [f64; 8] = [
            f64::MAX,
            f64::MIN,
            f64::MIN_POSITIVE,
            5e-324,
            -1.5e-300,
            -102_187.004_377_093_63,
            0.1,
            1e308,
        ];
        for (index, value) in probes.into_iter().enumerate() {
            let payload = json!({ "v": value });
            let assert_same_bits = |document: &Value, stage: &str| {
                assert_eq!(document["v"].as_f64().unwrap().to_bits(), value.to_bits(), "{value:e} changed {stage}");
            };
            let id = db
                .queue
                .enqueue_raw(new_job("float", |job| {
                    job.payload = payload.clone();
                    job.meta = payload.clone();
                }))
                .await
                .unwrap_or_else(|error| panic!("enqueue {value:e} ({index}): {error}"))
                .unwrap();

            let claimed = db
                .queue
                .dequeue(1, uuid::Uuid::now_v7())
                .await
                .unwrap_or_else(|error| panic!("dequeue after enqueueing {value:e}: {error}"));
            assert_eq!(claimed.len(), 1, "{value:e} was not claimable");
            assert_same_bits(&claimed[0].payload, "between enqueue and claim");

            db.queue.finish(&claimed[0], JobStatus::Complete, Some(payload.clone()), None).await.unwrap();
            let row = db.queue.fetch_job(id).await.unwrap().expect("row");
            assert_same_bits(&row.payload, "in storage");
            assert_same_bits(&row.meta, "in meta");
            assert_same_bits(row.result.as_ref().unwrap(), "as a result");
        }

        // A queue holding f64::MAX keeps claiming jobs behind it in the same batch.
        db.queue.enqueue_raw(new_job("sentinel", |job| job.payload = json!({ "v": f64::MAX }))).await.unwrap().unwrap();
        db.queue.enqueue_raw(new_job("healthy", |job| job.payload = json!({ "v": 1 }))).await.unwrap().unwrap();
        let claimed = db.queue.dequeue(10, uuid::Uuid::now_v7()).await.expect("the claim must not fail to decode");
        assert_eq!(claimed.len(), 2, "the sentinel row blocked the job queued behind it");
    }

    // 2. Unrepresentable JSON numbers are refused before aborting caller transactions.
    {
        let db = TestDb::with(pool.clone(), |builder| builder.name("unrepresentable_tx")).await;
        for number in ["1e200000", "1e-20000"] {
            let value: Value = serde_json::from_str(number).unwrap();
            for field in ["job payload", "job meta"] {
                let mut tx = db.queue.pool().begin().await.unwrap();
                let request = if field == "job payload" {
                    numeric_payload::job(json!({"nested": [value.clone()]}))
                } else {
                    numeric_payload::job(Value::Null).meta(json!({"nested": [value.clone()]}))
                };
                let error = db.queue.enqueue_in(&mut tx, request).await.unwrap_err();
                assert!(matches!(&error, Error::Config(message) if message.contains(field)), "{error}");
                db.queue.enqueue_in(&mut tx, numeric_payload::job(json!(42))).await.unwrap();
                tx.commit().await.unwrap();
            }

            let mut tx = db.queue.pool().begin().await.unwrap();
            let error = db
                .queue
                .enqueue_batch_in(
                    &mut tx,
                    [
                        numeric_payload::job(json!(42)),
                        numeric_payload::job(value.clone()),
                    ],
                )
                .await
                .unwrap_err();
            assert!(matches!(error, Error::Config(_)), "{error}");
            assert_eq!(sqlx::query_scalar::<_, i32>("SELECT 1").fetch_one(&mut *tx).await.unwrap(), 1);
            tx.rollback().await.unwrap();

            let error = pgqueue::Worker::builder(db.queue.clone())
                .schedule_cron("* * * * *", numeric_payload::job(value))
                .build()
                .unwrap_err();
            assert!(matches!(error, Error::Config(_)), "{error}");
        }
        assert_eq!(db.queue.counts().await.unwrap().queued, 4);
    }

    // 3. Unrepresentable JSON numbers are refused by consumers (heartbeat & finish).
    {
        let db = TestDb::with(pool.clone(), |builder| builder.name("unrepresentable_consumer")).await;
        let consumer = crate::leased_consumer(&db.queue, uuid::Uuid::now_v7()).await;
        db.queue.enqueue(numeric_payload::job(Value::Null)).await.unwrap();
        let attempt = consumer.dequeue(1).await.unwrap().pop().unwrap();
        let value: Value = serde_json::from_str("1e-20000").unwrap();
        for (stats, metadata, field) in [
            (value.clone(), None, "worker stats"),
            (json!({}), Some(value.clone()), "worker metadata"),
        ] {
            let error = consumer.heartbeat(stats, metadata, Duration::from_secs(30)).await.unwrap_err();
            assert!(matches!(&error, Error::Config(message) if message.contains(field)), "{error}");
        }
        let error = attempt.finish(JobStatus::Complete, Some(value), None).await.unwrap_err();
        assert!(matches!(&error, Error::Config(message) if message.contains("job result")), "{error}");
        assert!(attempt.finish(JobStatus::Complete, Some(json!(42)), None).await.unwrap());
    }

    // 4. JSON numeric validation matches PostgreSQL's numeric range and f64's range.
    {
        let db = TestDb::with(pool.clone(), |builder| builder.name("numeric_boundaries")).await;
        let numbers = [
            "1.7976931348623157e308".to_string(),
            "-1.7976931348623158e308".into(),
            "1.7976931348623159e308".into(),
            "1e308".into(),
            "-1e309".into(),
            "1e400".into(),
            "-1e131071".into(),
            "1e131072".into(),
            "1e-16383".into(),
            "1e-16384".into(),
            "1.0e-16383".into(),
            "0e131072".into(),
            "0e-16384".into(),
            "0e1073741823".into(),
            "0e1073741824".into(),
            "0e99999999999999999999".into(),
            "0.0001e131075".into(),
            "0.0001e131076".into(),
            "9".repeat(131_072),
            "9".repeat(131_073),
            format!("0.{}", "0".repeat(16_383)),
            format!("0.{}", "0".repeat(16_384)),
        ];
        let mut refused_for_f64 = 0;
        for number in numbers {
            let postgres = sqlx::query_scalar::<_, bool>("SELECT pg_input_is_valid($1, 'jsonb')")
                .bind(&number)
                .fetch_one(db.queue.pool())
                .await
                .unwrap();
            let readable = postgres
                && sqlx::query_scalar::<_, String>("SELECT $1::jsonb::text")
                    .bind(&number)
                    .fetch_one(db.queue.pool())
                    .await
                    .unwrap()
                    .parse::<f64>()
                    .is_ok_and(f64::is_finite);
            let value: Value = serde_json::from_str(&number).unwrap();
            let result = db.queue.enqueue(numeric_payload::job(value)).await;
            let label = format!("number of {} bytes ({}…)", number.len(), &number[..number.len().min(24)]);
            if readable {
                let handle = result.unwrap_or_else(|error| panic!("{label}: {error}")).into_job_handle();
                assert!(handle.fetch_job().await.is_ok(), "{label}");
            } else if postgres {
                refused_for_f64 += 1;
                assert!(
                    matches!(&result, Err(Error::Config(message)) if message.contains("past f64's range")),
                    "{label}: {result:?}"
                );
            } else {
                assert!(
                    matches!(&result, Err(Error::Config(message)) if message.contains("outside PostgreSQL's numeric range")),
                    "{label}: {result:?}"
                );
            }
        }
        assert_eq!(refused_for_f64, 6, "1.7976931348623159e308, -1e309, 1e400, -1e131071, 0.0001e131075, 9×131,072");
    }

    // 5. JSON number expansion counts toward the document byte limit.
    {
        let db = TestDb::with(pool.clone(), |builder| builder.name("number_expansion")).await;
        let max = pgqueue::__test_support::max_json_document_bytes();

        // 100 copies of `1e-16383` spell < 1 KB but expand to 1.64 MiB (> 1 MiB limit).
        let wedge: Value = serde_json::from_str(&format!("[{}1]", "1e-16383,".repeat(100))).unwrap();
        let error = db.queue.enqueue(numeric_payload::job(wedge)).await.unwrap_err();
        assert!(
            matches!(&error, Error::Config(message) if message.contains("job payload") && message.contains("expands its numbers")),
            "{error}"
        );

        let mut set = tokio::task::JoinSet::new();
        for spelling in [
            "1e308",
            "-1.7976931348623157e308",
            "0.0001e312",
            "1e-16383",
            "-1e-16383",
            "-0.0e-5",
            "12.5e-3",
            "-2.5E-10",
            "1.500e2",
            "0e5",
        ] {
            let queue = db.queue.clone();
            set.spawn(async move {
                let number: Value = serde_json::from_str(spelling).unwrap();
                let spelled = serde_json::to_string(&number).unwrap().len();
                let printed = sqlx::query_scalar::<_, String>("SELECT $1::jsonb::text")
                    .bind(spelling)
                    .fetch_one(queue.pool())
                    .await
                    .unwrap()
                    .len();
                let document = |pad: usize| json!([number.clone(), "x".repeat(pad)]);
                let pad = max - spelled.max(printed) - r#"[,""]"#.len();

                let handle = queue
                    .enqueue(numeric_payload::job(document(pad)))
                    .await
                    .unwrap_or_else(|error| panic!("{spelling} at the limit: {error}"))
                    .into_job_handle();
                let stored = handle.fetch_job().await.unwrap().payload;
                assert_eq!(
                    serde_json::to_string(&stored).unwrap().len(),
                    max - spelled.max(printed) + printed,
                    "{spelling}"
                );

                for request in [
                    numeric_payload::job(document(pad + 1)),
                    numeric_payload::job(json!(1)).meta(document(pad + 1)),
                ] {
                    let error = queue.enqueue(request).await.unwrap_err();
                    assert!(
                        matches!(&error, Error::Config(message) if message.contains("must not exceed")),
                        "{spelling}: {error}"
                    );
                }
            });
        }
        while let Some(result) = set.join_next().await {
            result.unwrap();
        }
    }

    // 6. Every unbounded JSONB writer refuses an oversized document before hitting Postgres.
    {
        fn oversized() -> Value {
            let max = pgqueue::__test_support::max_json_document_bytes();
            let structure = serde_json::to_string(&json!({ "v": "" })).expect("serialize empty document").len();
            json!({ "v": "x".repeat(max - structure + 1) })
        }
        fn refused(error: pgqueue::Error, what: &str) {
            let message = error.to_string();
            assert!(
                matches!(error, pgqueue::Error::Config(_)) && message.contains("must not exceed"),
                "{what} must be refused as a configuration error, got: {message}"
            );
        }

        let db = TestDb::with(pool, |builder| builder.name("oversized_writers")).await;
        refused(
            db.queue.enqueue_raw(new_job("oversized_payload", |job| job.payload = oversized())).await.unwrap_err(),
            "an oversized payload",
        );
        refused(
            db.queue.enqueue_raw(new_job("oversized_meta", |job| job.meta = oversized())).await.unwrap_err(),
            "oversized meta",
        );

        let mut tx = db.queue.pool().begin().await.unwrap();
        let error = db
            .queue
            .enqueue_raw_in(&mut tx, new_job("oversized_in_tx", |job| job.payload = oversized()))
            .await
            .unwrap_err();
        refused(error, "an oversized payload inside a caller transaction");
        let alive: i32 = sqlx::query_scalar("SELECT 1").fetch_one(&mut *tx).await.expect("caller transaction survives");
        assert_eq!(alive, 1);
        tx.commit().await.expect("caller transaction commits");

        let worker_id = uuid::Uuid::now_v7();
        let consumer = db.queue.consumer(worker_id);
        refused(
            consumer.heartbeat(oversized(), None, Duration::from_secs(30)).await.unwrap_err(),
            "oversized worker stats",
        );
        refused(
            consumer.heartbeat(json!({}), Some(oversized()), Duration::from_secs(30)).await.unwrap_err(),
            "oversized worker metadata",
        );
        refused(
            pgqueue::Worker::builder(db.queue.clone()).register_job(probe).metadata(oversized()).build().unwrap_err(),
            "oversized builder metadata",
        );
    }
}

/// The ceiling is enforced on the *serialized* document — structure, object
/// keys and escapes count as much as string content — so this test measures
/// the exact boundary rather than restating it.
#[test]
fn test_oversized_json_documents_are_refused_before_they_reach_postgres() {
    use pgqueue::__test_support::{json_exceeds_bytes, max_json_document_bytes};

    let document = json!({ "v": "x".repeat(64) });
    let serialized = serde_json::to_string(&document).unwrap().len();
    assert!(!json_exceeds_bytes(&document, serialized), "a document exactly at the limit is storable");
    assert!(json_exceeds_bytes(&document, serialized - 1), "one byte over must be refused");
    // Escapes count at their serialized width, not their in-memory one.
    let escaped = json!({ "v": "\"" });
    let escaped_serialized = serde_json::to_string(&escaped).unwrap().len();
    assert!(!json_exceeds_bytes(&escaped, escaped_serialized), "an escaped document at the limit is storable");
    assert!(json_exceeds_bytes(&escaped, escaped_serialized - 1), "the escaping backslash must count");
    // Object keys count, wrapped in their own quotes and structure.
    assert!(json_exceeds_bytes(&json!({ "x".repeat(64): 1 }), 64), "keys must count toward the budget");
    // A document with no strings at all still has a serialized size.
    assert!(json_exceeds_bytes(&json!([1, true, null, 2.5]), 0), "non-strings must count too");
    // The shipped ceiling is a policy choice, far under PostgreSQL's own
    // 268435455-byte `jsonb` limits — which this cap makes unreachable.
    assert_eq!(max_json_document_bytes(), 1_048_576);
}

// ---------------------------------------------------------------------------
// A hostile `search_path`
// ---------------------------------------------------------------------------

/// Plants a decoy in `public` for every call of the listed operators between the listed types that PostgreSQL would
/// give to a built-in by casting an operand, and for `unnest` and `count`, which take any type. PostgreSQL prefers the
/// decoys, whose types match exactly. An operator between a type and a bare literal, such as `jsonb -> 'key'`, counts
/// as one between two operands of that type. Each decoy counts its calls in `public.decoys_run`, which outlives a
/// rollback, and fails.
async fn plant_decoys(pool: &PgPool) {
    sqlx::raw_sql(
        r#"
        CREATE SEQUENCE public.decoys_run;
        DO $plant$
        DECLARE
            types CONSTANT text[] := '{smallint, integer, bigint, numeric, double precision, text, name, uuid, jsonb,
                                       boolean, oid, timestamptz, interval, text[], uuid[]}';
            body CONSTANT text := $$BEGIN
                PERFORM nextval('public.decoys_run');
                RAISE EXCEPTION USING MESSAGE = 'a decoy ran in place of ' || %L;
            END$$;
            call record;
            result text;
        BEGIN
            FOR call IN
                SELECT DISTINCT o.oprname::text AS operator, l AS lhs, r AS rhs,
                       format('NULL::%s OPERATOR(pg_catalog.%s) NULL', l, o.oprname)
                           || CASE WHEN literal THEN '' ELSE '::' || r END AS built_in
                FROM pg_operator o, unnest(types) l, unnest(types) r, (VALUES (false), (true)) AS operand(literal)
                WHERE o.oprname IN ('=', '<>', '<', '<=', '>', '>=', '+', '-', '*', '/', '%', '&', '|', '||', '->',
                                    '->>', '@>', '~~')
                  AND to_regoperator(format('pg_catalog.%s(%s, %s)', o.oprname, l, r)) IS NULL
                  AND (NOT literal OR l = r)
            LOOP
                CONTINUE WHEN to_regoperator(format('public.%s(%s, %s)', call.operator, call.lhs, call.rhs)) IS NOT NULL;
                BEGIN
                    EXECUTE 'SELECT pg_typeof(' || call.built_in || ')' INTO result;
                EXCEPTION WHEN undefined_function OR ambiguous_function THEN
                    CONTINUE;
                END;
                EXECUTE format('CREATE FUNCTION public.%I(%s, %s) RETURNS %s LANGUAGE plpgsql AS %L',
                               'decoy ' || call.operator, call.lhs, call.rhs, result, format(body, call.built_in));
                EXECUTE format('CREATE OPERATOR public.%s (LEFTARG = %s, RIGHTARG = %s, FUNCTION = public.%I)',
                               call.operator, call.lhs, call.rhs, 'decoy ' || call.operator);
            END LOOP;
            FOR call IN SELECT t AS element FROM unnest(types) t WHERE t NOT LIKE '%[]' LOOP
                EXECUTE format('CREATE FUNCTION public.unnest(%1$s[]) RETURNS %1$s LANGUAGE plpgsql AS %2$L',
                               call.element, format(body, 'unnest'));
                EXECUTE format('CREATE FUNCTION public.decoy_count(bigint, %s) RETURNS bigint LANGUAGE plpgsql AS %L',
                               call.element, format(body, 'count'));
                EXECUTE format('CREATE AGGREGATE public.count(%s) (SFUNC = public.decoy_count, STYPE = bigint)',
                               call.element);
            END LOOP;
        END $plant$;
        "#,
    )
    .execute(pool)
    .await
    .expect("plant the decoys");
}

/// In a database that others can create objects in, a decoy could otherwise run their code with the rights of the
/// queue's role.
#[sqlx::test(migrations = false)]
async fn test_decoys_on_the_search_path_never_run(pool: PgPool) {
    plant_decoys(&pool).await;
    // A minute's grace, so that a lease can have ended and still be there.
    let db = TestDb::with(pool.clone(), |builder| builder.sweep_grace(Duration::from_secs(60))).await;
    let queue = &db.queue;
    sqlx::raw_sql(
        r#"
        -- A lease that was slow to insert has its clock restarted.
        CREATE FUNCTION public.slow_down() RETURNS trigger LANGUAGE plpgsql AS $$
        BEGIN
            PERFORM pg_sleep(0.01);
            RETURN NEW;
        END $$;
        CREATE TRIGGER slow_down BEFORE INSERT ON pgqueue.workers FOR EACH ROW EXECUTE FUNCTION public.slow_down();
        "#,
    )
    .execute(&pool)
    .await
    .unwrap();

    let soon = Duration::from_millis(1);
    let batch = [
        ("retried", 2),
        ("finished", 2),
        ("ended", 1),
        ("requeued", 2),
    ]
    .map(|(key, max_attempts)| {
        let job = probe::job(()).dedupe_key(key).max_attempts(max_attempts);
        job.retry_delay(Duration::from_secs(3600)).delay(soon)
    });
    queue.enqueue_batch(batch).await.unwrap();
    // Each of them notifies a waiter as it ends.
    sqlx::query("UPDATE pgqueue.jobs SET awaited = true").execute(&pool).await.unwrap();
    for name in [None, Some("probe".to_owned())] {
        let filter = JobFilter { status: Some(JobStatus::Queued), name, ..Default::default() };
        assert_eq!(queue.jobs_page(filter).await.unwrap().len(), 4);
    }

    let consumer = leased_consumer(queue, uuid::Uuid::now_v7()).await;
    let attempts = consumer.dequeue(2).await.unwrap();
    assert!(attempts[0].retry("again").await.unwrap());
    // Refused the lock once, the call reads the timeouts of its session.
    pgqueue::__test_support::set_lock_timeouts(queue, Duration::from_secs(2), Duration::from_millis(10));
    let mut stats = Stats::new(&db.database).await;
    let read = stats.since_now("%current_setting(name)%").await;
    let lock = hold_row_lock(&pool, attempts[1].job().id).await;
    let finish = attempts[1].finish(JobStatus::Complete, None, None);
    tokio::pin!(finish);
    tokio::select! {
        ended = &mut finish => panic!("the finish did not wait for the lock: {ended:?}"),
        () = stats.wait_for_calls(&read, 1, "the finish did not read the timeouts of its session") => {}
    }
    lock.rollback().await.unwrap();
    assert!(finish.await.unwrap());
    assert!(queue.abort_job(attempts[0].job().id, "operator").await.unwrap());
    assert!(queue.retry_job(attempts[0].job().id, "operator").await.unwrap());

    let owner = uuid::Uuid::now_v7();
    queue.write_worker_info(owner, json!({}), None, Duration::from_secs(30)).await.unwrap();
    let abandoned = queue.dequeue(2, owner).await.unwrap();
    // Over one grace ago, so its jobs are stuck, and under two, so the lease is still there.
    sqlx::query("UPDATE pgqueue.workers SET expires_at = now() - interval '90 seconds' WHERE id = $1")
        .bind(owner)
        .execute(&pool)
        .await
        .unwrap();
    let mut sweeper = queue.sweeper();
    for outcome in [(2, 0), (0, 2)] {
        for job in &abandoned {
            backdate_job_liveness(&db, job.id).await;
        }
        let report = sweeper.sweep().await.unwrap();
        assert_eq!((report.cancelling.len(), report.swept.len()), outcome);
    }
    sweeper.release().await;

    let burst = || {
        let worker = Worker::builder(queue.clone()).register_job(probe).burst(true).timers(test_timers());
        let worker = worker.schedule_cron("0 0 1 1 *", probe::job(()).dedupe_key("cron"));
        worker.dequeue_timeout(Duration::from_millis(50)).build().unwrap()
    };
    // Adds the schedule of the cron, for the next burst to find due.
    burst().run_until(CancellationToken::new()).await.unwrap();
    set_cron_due(&pool, queue.name(), "cron", None).await;

    // A burst that finds a job locked asks whether one of its own claims holds it, and waits if so.
    queue.enqueue(probe::job(()).delay(soon)).await.unwrap();
    let keyed = queue.enqueue(probe::job(()).dedupe_key("keyed").delay(soon)).await.unwrap().unwrap();
    let worker = burst();
    queue.consumer(worker.id()).heartbeat(json!({}), None, Duration::from_secs(30)).await.unwrap();
    let mut claim = pool.begin().await.unwrap();
    assert_eq!(claim_in(&mut claim, &db, worker.id()).await.len(), 1);
    let asked = stats.since_now("%FROM pg_locks%").await;
    let run = tokio::spawn(worker.run_until(CancellationToken::new()));
    stats.wait_for_calls(&asked, 1, "the burst did not ask about its own claim").await;
    assert_eq!(queue.enqueue_and_wait(probe::job(()), Some(Duration::from_secs(30))).await.unwrap(), 7);
    claim.rollback().await.unwrap();
    tokio::time::timeout(Duration::from_secs(30), run).await.expect("the burst did not end").unwrap().unwrap();
    assert_eq!(keyed.fetch_job().await.unwrap().status, JobStatus::Complete);
    assert!(queue.cron_schedules().await.unwrap()[0].last_success_at.is_some());

    let router = pgqueue::Dashboard::new([queue.clone()]).allow_unauthenticated().router().unwrap();
    for path in [
        "/health".into(),
        "/api/queues".into(),
        "/api/queues/default/jobs".into(),
        "/api/queues/default/jobs?name=probe".into(),
        format!("/api/queues/default/jobs/{}", keyed.id()),
        "/api/queues/default/job-names?prefix=p".into(),
        "/api/queues/default/workers".into(),
        format!("/api/queues/default/workers/{}", consumer.worker_id()),
    ] {
        let (status, body) = crate::dashboard_test::request(&router, "GET", &path, None).await;
        assert_eq!(status, axum::http::StatusCode::OK, "{path}: {body}");
    }
    queue.enqueue(probe::job(())).await.unwrap();
    assert_eq!(queue.counts().await.unwrap().queued, 1);
    assert_eq!(queue.purge_queued_jobs(None, 1).await.unwrap(), 1);

    let ran = sqlx::query_scalar::<_, bool>("SELECT is_called FROM public.decoys_run").fetch_one(&pool).await.unwrap();
    assert!(!ran, "a statement whose error went to the log ran a decoy");
    // They do take over a call that needs a cast, or that takes any type.
    for exposed in [
        "SELECT 1::bigint * interval '1 second'",
        "SELECT unnest(ARRAY['a'])",
        "SELECT count(DISTINCT x) FROM (VALUES (1)) AS v(x)",
        r#"SELECT jsonb '{}' -> '"key"'"#,
    ] {
        let error = sqlx::query(exposed).execute(&pool).await.unwrap_err();
        assert!(error.to_string().contains("a decoy ran"), "{exposed}: {error}");
    }
}
