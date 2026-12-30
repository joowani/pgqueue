//! Integration tests for the Postgres queue core, against a real database.

use std::time::Duration;

use jiff::{SignedDuration, Timestamp};
use jiff_sqlx::ToSqlx;
use pgqueue::{
    EnqueueResult, Error, JobConfig, JobCursor, JobFilter, JobRetention, JobRetryBackoff, JobStatus, Queue,
    WorkerCursor, WorkerFilter,
};
use serde_json::json;
use sqlx::migrate::Migrate;
use sqlx::postgres::PgPoolOptions;
use sqlx::{Connection, PgConnection, PgPool, Row};
use uuid::Uuid;

use crate::{
    DEQUEUE_CLAIM, DEQUEUE_PROBE, EnqueueResultTestExt, QueueProtocolTestExt, RecordedEvents, Stats, TestDb,
    assert_no_notification_before_sentinel, backdate_job_liveness, expect_notification, hold_gate, hold_row_lock,
    hold_row_locks, install_statement_gate, leased_consumer, list_workers, listen, new_job, wait_for_lock_waiter,
    wait_for_some, wait_until, with_config,
};

async fn connect_queue(pool: PgPool) -> Result<Queue, Error> {
    Queue::builder("postgres://unused").pool(pool).connect().await
}

async fn wait_for_recovery_stats(queue: &Queue, retried: u64, aborted: u64) {
    wait_until(
        Duration::from_secs(5),
        Duration::from_millis(10),
        "background recovery counters did not reach the expected values",
        || async {
            let stats = queue.stats();
            stats.retried == retried && stats.aborted == aborted
        },
    )
    .await;
}

#[pgqueue::job]
async fn in_a_batch(_: ()) -> anyhow::Result<()> {
    Ok(())
}

async fn insert_a_keyed_burst(pool: &PgPool) {
    sqlx::query(
        "INSERT INTO pgqueue.jobs (queue, name, status, dedupe_key, scheduled_at, enqueued_at)
         SELECT 'default', 'burst', 'queued', 'burst-' || g, now() - interval '1 minute', now()
         FROM generate_series(1, 5000) AS g",
    )
    .execute(pool)
    .await
    .unwrap();
}

/// How many rows of `pgqueue.jobs` every scan so far has read, through an index or not.
async fn rows_read(connection: &PgPool) -> i64 {
    sqlx::query("SELECT pg_stat_force_next_flush()").execute(connection).await.unwrap();
    sqlx::query_scalar(
        "SELECT seq_tup_read + idx_tup_fetch FROM pg_stat_user_tables WHERE relid = 'pgqueue.jobs'::regclass",
    )
    .fetch_one(connection)
    .await
    .unwrap()
}

/// The dequeue claim's placeholder types, in order.
const CLAIM_TYPES: &str = "text, smallint, smallint, bigint, uuid, boolean, int";

/// The plan `sql` actually ran under `plan_cache_mode`, prepared with `types`
/// and executed with `args`. `force_generic_plan` is what sqlx's prepared
/// statements can settle into and the only mode in which parameter folding is
/// impossible; `force_custom_plan` is what a new connection's first executions
/// run.
async fn analyzed_plan(pool: &PgPool, plan_cache_mode: &str, types: &str, sql: &str, args: &str) -> String {
    let mut connection = pool.acquire().await.unwrap();
    // The only interpolation is this crate's own statement text and this
    // function's own callers' literals.
    sqlx::raw_sql(sqlx::AssertSqlSafe(format!("SET plan_cache_mode = {plan_cache_mode}")))
        .execute(&mut *connection)
        .await
        .unwrap();
    sqlx::raw_sql(sqlx::AssertSqlSafe(format!("PREPARE statement_under_test({types}) AS {sql}")))
        .execute(&mut *connection)
        .await
        .unwrap();
    // `ANALYZE`, so the plan reports which nodes actually ran — the gating of
    // the contention fallback is the thing worth pinning, and a costs-only plan
    // cannot show it. The statement really does lock and write rows, so it runs
    // inside a transaction that is thrown away.
    sqlx::raw_sql("BEGIN").execute(&mut *connection).await.unwrap();
    let plan = sqlx::query_scalar::<_, String>(sqlx::AssertSqlSafe(format!(
        "EXPLAIN (ANALYZE, BUFFERS, COSTS OFF, TIMING OFF) EXECUTE statement_under_test({args})"
    )))
    .fetch_all(&mut *connection)
    .await
    .unwrap()
    .join("\n");
    sqlx::raw_sql("ROLLBACK").execute(&mut *connection).await.unwrap();
    // Leave the session as it was found, and *after* the ROLLBACK: `PREPARE` and
    // `DEALLOCATE` are both transactional, so a deallocation inside that
    // transaction would be undone with it. Both statements are session-scoped and
    // sqlx runs no reset when a connection goes back to the pool, so a caller that
    // asks for two plans — these tests do — gets the same connection back often
    // enough to fail on `42P05 prepared statement "statement_under_test" already
    // exists`, and every later user of that connection inherits the plan mode.
    sqlx::raw_sql("DEALLOCATE statement_under_test").execute(&mut *connection).await.unwrap();
    sqlx::raw_sql("RESET plan_cache_mode").execute(&mut *connection).await.unwrap();
    plan
}

/// How many advisory locks the backends of this test's database hold or wait for.
async fn advisory_locks(pool: &PgPool) -> i64 {
    //noinspection SpellCheckingInspection
    sqlx::query_scalar(
        "SELECT count(*) FROM pg_locks
         WHERE locktype = 'advisory' AND database = (SELECT oid FROM pg_database WHERE datname = current_database())",
    )
    .fetch_one(pool)
    .await
    .unwrap()
}

/// Leaves a test database with an empty history and, in a transaction held open until the returned guard
/// ends, an uncommitted `pgqueue.jobs` of its own. Migration 1 starts by creating that table, so a connect applying it
/// waits on the open transaction for as long as each attempt allows — as a migration waits behind any long
/// transaction holding a lock it needs.
async fn block_the_first_migration(pool: &PgPool) -> sqlx::Transaction<'static, sqlx::Postgres> {
    sqlx::raw_sql(
        "DROP SCHEMA IF EXISTS pgqueue CASCADE;
         CREATE SCHEMA pgqueue;
         CREATE TABLE pgqueue.migrations (
             version BIGINT PRIMARY KEY,
             description TEXT NOT NULL,
             installed_on TIMESTAMPTZ NOT NULL DEFAULT now(),
             success BOOLEAN NOT NULL,
             checksum BYTEA NOT NULL,
             execution_time BIGINT NOT NULL
         );",
    )
    .execute(pool)
    .await
    .unwrap();
    let mut blocker = pool.begin().await.unwrap();
    sqlx::query("CREATE TABLE pgqueue.jobs (id integer)").execute(&mut *blocker).await.unwrap();
    blocker
}

/// The versions the database's history table holds, oldest first.
async fn applied_migrations(pool: &PgPool) -> Vec<i64> {
    sqlx::query_scalar("SELECT version FROM pgqueue.migrations ORDER BY version").fetch_all(pool).await.unwrap()
}

/// Sorted, so a report's ids compare without depending on the order a batch statement returned them in.
fn sorted(mut ids: Vec<Uuid>) -> Vec<Uuid> {
    ids.sort();
    ids
}

/// The server-side TCP settings of `conn`'s session, in the order `tcp_keepalives_idle`, `tcp_keepalives_interval`,
/// `tcp_keepalives_count`, `tcp_user_timeout`, with the backend pid that names the session.
async fn session_tcp_settings(conn: &mut PgConnection) -> (i32, [String; 4]) {
    let (pid, idle, interval, count, user_timeout) = sqlx::query_as::<_, (i32, String, String, String, String)>(
        "SELECT pg_backend_pid(), current_setting('tcp_keepalives_idle'), current_setting('tcp_keepalives_interval'),
                current_setting('tcp_keepalives_count'), current_setting('tcp_user_timeout')",
    )
    .fetch_one(conn)
    .await
    .unwrap();
    (pid, [idle, interval, count, user_timeout])
}

/// Backdates `worker_id`'s lease so it expired `seconds` ago.
async fn expire_worker_lease(db: &TestDb, worker_id: Uuid, seconds: i64) {
    sqlx::query(
        "UPDATE pgqueue.workers
         SET expires_at = now() - ($2::bigint * interval '1 second'),
             heartbeat_at = now() - ($2::bigint * interval '1 second')
         WHERE id = $1",
    )
    .bind(worker_id)
    .bind(seconds)
    .execute(db.queue.pool())
    .await
    .expect("expire worker lease");
}

async fn mark_awaited(db: &TestDb, id: Uuid) {
    sqlx::query("UPDATE pgqueue.jobs SET awaited = true WHERE id = $1")
        .bind(id)
        .execute(db.queue.pool())
        .await
        .expect("mark awaited");
}

// ---------------------------------------------------------------------------
// Pure non-database unit & static invariant tests
// ---------------------------------------------------------------------------

#[tokio::test]
async fn test_connect_rejects_invalid_configuration_before_connecting() {
    for timeout in [
        Duration::ZERO,
        Duration::from_millis(i64::from(i32::MAX) as u64 + 1),
    ] {
        let error = Queue::builder("postgres://unused").migration_lock_timeout(timeout).connect().await.unwrap_err();
        assert!(matches!(error, Error::Config(_)), "{error}");
    }
    for name in ["", ".", "..", "bad\nname"] {
        let err =
            Queue::builder("postgres://unused").name(name).connect().await.expect_err("queue name should be rejected");
        assert!(matches!(err, Error::Config(_)), "{name:?}: {err}");
    }
    let builder = Queue::builder("postgres://unused").priorities(1, -1);
    assert!(matches!(builder.connect().await, Err(Error::Config(_))));
    // A zero sweep grace collapses the recovery cushion the knob exists to size.
    let zero_grace = Queue::builder("postgres://unused")
        .sweep_grace(Duration::ZERO)
        .connect()
        .await
        .expect_err("a zero sweep grace should be rejected");
    assert!(matches!(&zero_grace, Error::Config(message) if message.contains("sweep grace")), "{zero_grace}");
    for builder in [
        Queue::builder("postgres://unused").connections(2, 1),
        Queue::builder("postgres://unused").connections(0, 0),
    ] {
        assert!(matches!(builder.connect().await, Err(Error::Config(_))));
    }
}

/// A connect retries a migration attempt refused a lock, which is safe only because the migrator applies each migration
/// and its history row in one transaction: a refused attempt leaves nothing behind for the retry to trip over. A
/// `-- no-transaction` migration voids that — a refusal partway through leaves its earlier statements applied, and the
/// retry runs them again — so adding one means revisiting that retry first.
#[test]
fn test_every_migration_runs_in_a_transaction() {
    for migration in sqlx::migrate!("./migrations").iter() {
        assert!(!migration.no_tx, "migration {} runs outside a transaction", migration.version);
    }
}

/// The SHA-384 of every migration a published release carried. The migrator refuses a database whose history
/// records a different checksum for a version, so editing a released migration in place, even one of its comments,
/// leaves every database that release migrated unable to connect. Add a migration's checksum here when a release first
/// ships it, and change a released schema only through a new migration.
const RELEASED_MIGRATION_CHECKSUMS: &[(i64, &str)] = &[
    (1, "f257c6a498d5d34bdea62619732e1648fa72be144042f1b0e715427e8d75814d7f5a219f19766123ed14588038d3b25f"),
    (2, "007e01c61d25fae80b6ef94a8836dc4c89c3ad828a5ed5c1e1b6ba2fe40aabf84626ebf8ba43c0f3f1d4d2eb8d512f90"),
];

#[test]
fn test_released_migrations_keep_their_checksums() {
    let migrator = sqlx::migrate!("./migrations");
    for (version, expected) in RELEASED_MIGRATION_CHECKSUMS {
        let migration = migrator
            .iter()
            .find(|migration| migration.version == *version)
            .unwrap_or_else(|| panic!("released migration {version} was removed"));
        let checksum = migration.checksum.iter().map(|byte| format!("{byte:02x}")).collect::<String>();
        assert_eq!(
            &checksum, expected,
            "released migration {version} was edited in place; add a new migration instead"
        );
    }
}

/// crates.io keeps the README each release published, so a dependency line left at the previous version stays wrong on
/// the crate's page until the next release.
#[test]
fn test_readme_installs_the_current_release() {
    let readme = include_str!("../../README.md");
    let version = env!("CARGO_PKG_VERSION");
    let (minor, _) = version.rsplit_once('.').expect("the crate version has a patch number");

    let dependencies: Vec<&str> = readme.lines().filter(|line| line.starts_with("pgqueue = ")).collect();
    assert!(!dependencies.is_empty(), "the README shows how to depend on pgqueue");
    for line in dependencies {
        assert!(line.contains(&format!("\"{minor}\"")), "{line:?} must name version {minor}");
    }
}

/// `retry_job_occurrence` returns a bare id, and `JobHandle::wait` needs a handle that only the enqueue methods create,
/// yet its docs said the id let callers "fetch or wait on" the rerun: a caller that took them at their word found no
/// API to wait with, only a `fetch_job` loop to write by hand. Keep the docs to what an id allows, and to the polling
/// they show instead; a by-id wait would be an API addition, and this guard changes with it.
#[test]
fn test_retry_job_occurrence_docs_promise_no_wait_on_the_returned_id() {
    let source = include_str!("../src/queue.rs");
    let (before, _) = source.split_once("pub async fn retry_job_occurrence").expect("queue.rs defines the method");
    // The method's rustdoc: the run of `///` lines directly above its signature.
    let mut docs =
        before.trim_end().lines().rev().take_while(|line| line.trim_start().starts_with("///")).collect::<Vec<_>>();
    docs.reverse();
    let docs = docs.join("\n");
    assert!(!docs.contains("wait on it"), "no public API waits on a job id:\n{docs}");
    assert!(docs.contains("cannot be waited on"), "the docs must say the rerun cannot be waited on:\n{docs}");
    assert!(docs.contains("queue.fetch_job(retry_id)"), "the example must show how to follow the rerun:\n{docs}");
}

// ---------------------------------------------------------------------------
// Schema, grants, column constraints, and migration tests
// ---------------------------------------------------------------------------

/// `pgqueue-migrate` reads nothing but `DATABASE_URL`. It ignored its arguments, so one that asked for help, or named
/// another database, migrated the database in the environment.
#[test]
fn test_the_migration_command_refuses_arguments_and_shows_its_usage() {
    let run = |argument: &str| {
        let mut command = std::process::Command::new(env!("CARGO_BIN_EXE_pgqueue-migrate"));
        command.arg(argument).env("DATABASE_URL", "postgres://nowhere.invalid/in_the_environment").output().unwrap()
    };
    let help = run("--help");
    assert!(help.status.success(), "{}", String::from_utf8_lossy(&help.stderr));
    assert!(String::from_utf8_lossy(&help.stdout).contains("Usage: DATABASE_URL="));

    let refused = run("postgres://nowhere.invalid/named");
    assert!(!refused.status.success());
    let reason = String::from_utf8_lossy(&refused.stderr);
    assert!(reason.contains("unexpected argument") && reason.contains("Usage: DATABASE_URL="), "{reason}");
    assert!(!reason.contains("nowhere.invalid"), "a password in the URL would be logged: {reason}");
}

//noinspection SqlNoDataSourceInspection
#[sqlx::test(migrations = "./migrations")]
async fn test_migrations_and_connect_install_expected_schema_grants_and_metadata(pool: PgPool) {
    let db = TestDb::new(pool.clone()).await;

    // 1. Connect is idempotent, checks migrations again, accepts dotted names, and exposes accessors & Debug.
    {
        let again = db.another_queue(|b| b).await;
        assert_eq!(again.name(), db.queue.name());
        let dotted = Queue::builder("postgres://unused").pool(pool.clone()).name("jobs.v2").connect().await.unwrap();
        assert_eq!(dotted.name(), "jobs.v2");
        assert_eq!(db.queue.name(), "default");
        let debug = format!("{:?}", db.queue);
        assert!(debug.contains("Queue"));
        assert!(debug.contains("default"));
    }

    // 2. Builder accepts an external pool while exercising ignored connection sizing knobs.
    {
        let queue = Queue::builder("ignored-when-pool-is-set")
            .pool(pool.clone())
            .name("external-pool")
            .connections(1, 2)
            .connect()
            .await
            .unwrap();
        queue.enqueue_raw(new_job("j", |_| {})).await.unwrap();
        assert_eq!(queue.counts().await.unwrap().queued, 1);
    }

    // 3. Current jobs and workers columns.
    {
        let job_columns = sqlx::query_scalar::<_, String>(
            "SELECT column_name FROM information_schema.columns
             WHERE table_schema = 'pgqueue' AND table_name = 'jobs'
               AND column_name IN ('cron_expr', 'dedupe_key', 'heartbeat_ms', 'kind', 'max_attempts', 'refunds',
                                   'result_ttl_ms', 'retried_at', 'ttl_ms', 'unique_key')
             ORDER BY column_name",
        )
        .fetch_all(&pool)
        .await
        .unwrap();
        assert_eq!(
            job_columns,
            [
                "cron_expr",
                "dedupe_key",
                "kind",
                "max_attempts",
                "refunds",
                "result_ttl_ms",
                "retried_at",
            ]
        );
        let worker_accepting = sqlx::query_scalar::<_, String>(
            "SELECT column_name FROM information_schema.columns
             WHERE table_schema = 'pgqueue' AND table_name = 'workers' AND column_name = 'accepting'",
        )
        .fetch_optional(&pool)
        .await
        .unwrap();
        assert_eq!(worker_accepting.as_deref(), Some("accepting"));
    }

    // 4. Jiff timestamp range checks across all four tables.
    {
        let queue = db.another_queue(|b| b.name("jiff-ts")).await;
        let constraints = sqlx::query_as::<_, (String, bool)>(
            "SELECT conname, convalidated FROM pg_constraint
             WHERE connamespace = 'pgqueue'::regnamespace
               AND conname LIKE '%_timestamps_jiff_range_check'
             ORDER BY conname",
        )
        .fetch_all(&pool)
        .await
        .unwrap();
        assert_eq!(
            constraints,
            [
                ("cron_occurrences_timestamps_jiff_range_check".to_owned(), true),
                ("cron_schedules_timestamps_jiff_range_check".to_owned(), true),
                ("jobs_timestamps_jiff_range_check".to_owned(), true),
                ("workers_timestamps_jiff_range_check".to_owned(), true),
            ]
        );

        let valid = sqlx::query_scalar::<_, Uuid>(
            "INSERT INTO pgqueue.jobs (queue, name, enqueued_at)
             VALUES ($1, 'max-jiff-timestamp', TIMESTAMPTZ '9999-12-30 22:00:00.999999+00')
             RETURNING id",
        )
        .bind(queue.name())
        .fetch_one(&pool)
        .await
        .unwrap();
        queue.fetch_job(valid).await.unwrap().unwrap();

        for timestamp in [
            "9999-12-30 22:00:01+00",
            "9999-12-31 00:00:00+00",
            "10000-01-01 00:00:00+00",
            "infinity",
        ] {
            let error = sqlx::query(
                "INSERT INTO pgqueue.jobs (queue, name, enqueued_at)
                 VALUES ($1, 'bad-timestamp', $2::timestamptz)",
            )
            .bind(queue.name())
            .bind(timestamp)
            .execute(&pool)
            .await
            .unwrap_err();
            let database = error.as_database_error().unwrap();
            assert_eq!(database.code().as_deref(), Some("23514"));
            assert_eq!(database.constraint(), Some("jobs_timestamps_jiff_range_check"));
        }
    }

    // 5. Cron occurrence ledger primary key, expiry index, and cron registry primary key.
    {
        let primary_key = sqlx::query_scalar::<_, String>(
            "SELECT pg_get_constraintdef(oid) FROM pg_constraint
             WHERE conrelid = 'pgqueue.cron_occurrences'::regclass AND contype = 'p'",
        )
        .fetch_one(&pool)
        .await
        .unwrap();
        assert!(primary_key.contains("PRIMARY KEY (queue, dedupe_key, scheduled_at)"), "{primary_key}");

        let expiry_index = sqlx::query_scalar::<_, String>(
            "SELECT indexdef FROM pg_indexes
             WHERE schemaname = 'pgqueue' AND indexname = 'cron_occurrences_expiry_idx'",
        )
        .fetch_one(&pool)
        .await
        .unwrap();
        assert!(expiry_index.contains("(queue, expires_at)"));

        let schedule_key = sqlx::query_scalar::<_, String>(
            "SELECT pg_get_constraintdef(oid) FROM pg_constraint
             WHERE conrelid = 'pgqueue.cron_schedules'::regclass AND contype = 'p'",
        )
        .fetch_one(&pool)
        .await
        .unwrap();
        assert!(schedule_key.contains("PRIMARY KEY (queue, dedupe_key)"), "{schedule_key}");
    }

    // 6. Only the current job_page_keys functions are installed (no obsolete overloads).
    {
        let arities = sqlx::query_scalar::<_, i16>(
            "SELECT pronargs FROM pg_proc
             WHERE pronamespace = 'pgqueue'::regnamespace AND proname = 'job_page_keys'
             ORDER BY pronargs",
        )
        .fetch_all(&pool)
        .await
        .unwrap();
        assert_eq!(arities, [6], "a fresh schema contains only the current unfiltered-page function");

        let by_name = sqlx::query_scalar::<_, i16>(
            "SELECT pronargs FROM pg_proc
             WHERE pronamespace = 'pgqueue'::regnamespace AND proname = 'job_page_keys_by_name'",
        )
        .fetch_all(&pool)
        .await
        .unwrap();
        assert_eq!(by_name, [7], "a fresh schema contains only the current name-filtered-page function");
    }

    // 7. Pinned set of job indexes (every index is paid for by every enqueue and attempt state change).
    {
        let indexes = sqlx::query_scalar::<_, String>(
            "SELECT indexname FROM pg_indexes
             WHERE schemaname = 'pgqueue' AND tablename = 'jobs'
             ORDER BY indexname",
        )
        .fetch_all(&pool)
        .await
        .unwrap();
        assert_eq!(
            indexes,
            [
                "jobs_active_idx",
                "jobs_dashboard_name_page_idx",
                "jobs_dashboard_name_prefix_idx",
                "jobs_dashboard_ready_idx",
                "jobs_dashboard_status_page_idx",
                "jobs_dashboard_terminal_idx",
                "jobs_dedupe_key_idx",
                "jobs_dequeue_idx",
                "jobs_expires_idx",
                "jobs_page_idx",
                "jobs_pkey",
            ]
        );
    }

    // 8. Live partial unique index on dedupe_key.
    {
        let (indexdef, predicate) = sqlx::query_as::<_, (String, String)>(
            "SELECT pg_get_indexdef(indexes.indexrelid), pg_get_expr(indexes.indpred, indexes.indrelid)
             FROM pg_index indexes
             JOIN pg_class index_class ON index_class.oid = indexes.indexrelid
             JOIN pg_class table_class ON table_class.oid = indexes.indrelid
             JOIN pg_namespace namespace ON namespace.oid = table_class.relnamespace
             WHERE namespace.nspname = 'pgqueue' AND index_class.relname = 'jobs_dedupe_key_idx'",
        )
        .fetch_one(&pool)
        .await
        .unwrap();
        assert!(indexdef.contains("UNIQUE INDEX"));
        assert!(indexdef.contains("(queue, dedupe_key)"));
        assert!(predicate.contains("dedupe_key IS NOT NULL"), "{predicate}");
        for status in ["queued", "running", "aborting"] {
            assert!(predicate.contains(status), "live index predicate missing {status}: {predicate}");
        }
    }

    // 9. Isolated migration history table in `pgqueue.migrations` (not `public._sqlx_migrations`).
    {
        let pgqueue_history = sqlx::query_scalar::<_, Option<String>>("SELECT to_regclass('pgqueue.migrations')::text")
            .fetch_one(&pool)
            .await
            .unwrap();
        let public_history =
            sqlx::query_scalar::<_, Option<String>>("SELECT to_regclass('public._sqlx_migrations')::text")
                .fetch_one(&pool)
                .await
                .unwrap();
        assert!(pgqueue_history.is_some());
        assert!(public_history.is_none());
        assert_eq!(applied_migrations(&pool).await, crate::migration_versions());
    }

    // 10. Current schema needs no schema DDL privilege to connect.
    {
        let restricted = crate::pool_with_max(&pool, 1).await;
        sqlx::query("SET ROLE pg_read_all_data").execute(&restricted).await.unwrap();
        let can_create =
            sqlx::query_scalar::<_, bool>(r#"SELECT has_schema_privilege(current_user, 'pgqueue', 'CREATE')"#)
                .fetch_one(&restricted)
                .await
                .unwrap();
        assert!(!can_create);

        let queue = Queue::builder("postgres://unused").pool(restricted.clone()).connect().await.unwrap();
        assert_eq!(queue.name(), "default");
        drop(queue);
        restricted.close().await;
    }

    // 11. `pg_monitor` reads counted columns and no stored documents, and cannot write.
    {
        let usage = sqlx::query_scalar::<_, bool>("SELECT has_schema_privilege('pg_monitor', 'pgqueue', 'USAGE')")
            .fetch_one(&pool)
            .await
            .unwrap();
        assert!(usage, "pg_monitor must have USAGE on the schema");
        let column = |table: &'static str, column: &'static str| {
            let pool = pool.clone();
            async move {
                sqlx::query_scalar::<_, bool>("SELECT has_column_privilege('pg_monitor', $1, $2, 'SELECT')")
                    .bind(format!("pgqueue.{table}"))
                    .bind(column)
                    .fetch_one(&pool)
                    .await
                    .unwrap()
            }
        };
        for (table, readable) in [
            ("jobs", "status"),
            ("jobs", "scheduled_at"),
            ("workers", "expires_at"),
            ("cron_schedules", "next_run_at"),
            ("cron_occurrences", "scheduled_at"),
            ("migrations", "version"),
        ] {
            assert!(column(table, readable).await, "pg_monitor must read pgqueue.{table}.{readable}");
        }
        for (table, document) in [
            ("jobs", "payload"),
            ("jobs", "result"),
            ("jobs", "error"),
            ("jobs", "meta"),
            ("jobs", "dedupe_key"),
            ("workers", "stats"),
            ("workers", "metadata"),
            ("cron_schedules", "definition"),
            ("cron_schedules", "dedupe_key"),
            ("cron_occurrences", "dedupe_key"),
        ] {
            assert!(!column(table, document).await, "pg_monitor must not read pgqueue.{table}.{document}");
        }
        for table in [
            "jobs",
            "workers",
            "cron_schedules",
            "cron_occurrences",
            "migrations",
        ] {
            let insert = sqlx::query_scalar::<_, bool>("SELECT has_table_privilege('pg_monitor', $1, 'INSERT')")
                .bind(format!("pgqueue.{table}"))
                .fetch_one(&pool)
                .await
                .unwrap();
            assert!(!insert, "pg_monitor must not be able to write pgqueue.{table}");
        }

        let monitored = db.another_queue(|b| b.name("monitor-check")).await;
        monitored.enqueue_raw(new_job("counted", |_| {})).await.unwrap();
        let monitor = crate::pool_with_max(&pool, 1).await;
        sqlx::query("SET ROLE pg_monitor").execute(&monitor).await.unwrap();
        let exporter =
            Queue::builder("postgres://unused").pool(monitor.clone()).name("monitor-check").connect().await.unwrap();
        assert_eq!(exporter.counts().await.unwrap().queued, 1);
        let refused = sqlx::query("SELECT payload FROM pgqueue.jobs").fetch_all(&monitor).await.unwrap_err();
        assert!(refused.to_string().contains("permission denied"), "{refused}");
        drop(exporter);
        monitor.close().await;
    }
}

/// Column CHECK constraints enforce the same bounds on direct SQL writers that Rust writers check locally: byte-length
/// limits, retention encoding, backoff strategy tags, positive timeouts, and the API's maximum duration ceiling.
#[sqlx::test(migrations = "./migrations")]
async fn test_column_check_constraints_refuse_invalid_foreign_writes(pool: PgPool) {
    // 1. Length checks run first because this subcase clears `pgqueue.jobs`.
    {
        let insert = "INSERT INTO pgqueue.jobs (queue, name, dedupe_key, status, max_attempts)
                      VALUES ($1, $2, $3, $4, 1)";
        for dedupe_key in [Some("k".repeat(255)), Some(String::new()), None] {
            sqlx::query(insert)
                .bind("q".repeat(255))
                .bind("n".repeat(255))
                .bind(&dedupe_key)
                .bind("queued")
                .execute(&pool)
                .await
                .unwrap_or_else(|error| panic!("{dedupe_key:?} must be accepted: {error}"));
            sqlx::query("DELETE FROM pgqueue.jobs WHERE TRUE").execute(&pool).await.unwrap();
        }

        // One byte over — including 128 two-byte characters, because the limits are `octet_length` bytes.
        let rejected = [
            ("q".repeat(256), "n".into(), None, "jobs_queue_check"),
            (String::new(), "n".into(), None, "jobs_queue_check"),
            ("q".into(), "n".repeat(256), None, "jobs_name_check"),
            ("q".into(), "é".repeat(128), None, "jobs_name_check"),
            ("q".into(), String::new(), None, "jobs_name_check"),
            ("q".into(), "n".into(), Some("k".repeat(256)), "jobs_dedupe_key_check"),
            ("q".into(), "n".into(), Some("é".repeat(128)), "jobs_dedupe_key_check"),
        ];
        for (queue, name, dedupe_key, constraint) in rejected {
            let error = sqlx::query(insert)
                .bind(&queue)
                .bind(&name)
                .bind(&dedupe_key)
                .bind(if dedupe_key.is_some() { "failed" } else { "queued" })
                .execute(&pool)
                .await
                .unwrap_err();
            assert_eq!(
                error.as_database_error().and_then(|error| error.constraint()),
                Some(constraint),
                "queue {} / name {} / dedupe key {:?} must be refused: {error}",
                queue.len(),
                name.len(),
                dedupe_key.as_deref().map(str::len),
            );
        }
    }

    // 2. Error column 1 MiB byte-length check.
    {
        let insert = "INSERT INTO pgqueue.jobs (queue, name, status, error)
                      VALUES ('default', 'foreign-error', 'failed', $1)";
        sqlx::query(insert).bind("x".repeat(1_048_576)).execute(&pool).await.unwrap();
        let error = sqlx::query(insert).bind("é".repeat(524_289)).execute(&pool).await.unwrap_err();
        assert_eq!(error.as_database_error().and_then(|error| error.constraint()), Some("jobs_error_check"));
    }

    let db = TestDb::new(pool.clone()).await;

    // 3. `result_ttl_ms` refuses negative values and accepts NULL, 0, and positive.
    {
        let handle = db.queue.enqueue_raw(new_job("retained", |_| {})).await.unwrap();
        let error = sqlx::query("UPDATE pgqueue.jobs SET result_ttl_ms = -1 WHERE id = $1")
            .bind(handle.job_id())
            .execute(&pool)
            .await
            .expect_err("a negative retention has no encoding");
        assert_eq!(
            error.as_database_error().and_then(|error| error.constraint()),
            Some("jobs_result_ttl_ms_check"),
            "{error}"
        );
        for ttl in [None, Some(0i64), Some(1i64)] {
            sqlx::query("UPDATE pgqueue.jobs SET result_ttl_ms = $2 WHERE id = $1")
                .bind(handle.job_id())
                .bind(ttl)
                .execute(&pool)
                .await
                .unwrap();
        }
    }

    // 4. `backoff` refuses unknown strategy tags and non-objects, and accepts known shapes.
    {
        let handle = db.queue.enqueue_raw(new_job("checked", |_| {})).await.unwrap();
        for rejected in [
            r#"{"type":"linear"}"#,
            r#"{"delay":5}"#,
            r#""none""#,
            "null",
        ] {
            let error = sqlx::query("UPDATE pgqueue.jobs SET backoff = $2::jsonb WHERE id = $1")
                .bind(handle.job_id())
                .bind(rejected)
                .execute(&pool)
                .await
                .unwrap_err();
            assert_eq!(
                error.as_database_error().and_then(|error| error.constraint()),
                Some("jobs_backoff_check"),
                "{rejected} must be refused: {error}"
            );
        }
        for accepted in [
            r#"{"type":"none"}"#,
            r#"{"type":"exponential"}"#,
            r#"{"type":"exponential","max_ms":60000}"#,
        ] {
            sqlx::query("UPDATE pgqueue.jobs SET backoff = $2::jsonb WHERE id = $1")
                .bind(handle.job_id())
                .bind(accepted)
                .execute(&pool)
                .await
                .unwrap_or_else(|error| panic!("{accepted} must be accepted: {error}"));
        }
    }

    // 5. `timeout_ms` refuses zero and negative values, and accepts NULL and positive values.
    {
        let handle = db.queue.enqueue_raw(new_job("bounded", |_| {})).await.unwrap();
        for rejected in [0i64, -1] {
            let error = sqlx::query("UPDATE pgqueue.jobs SET timeout_ms = $2 WHERE id = $1")
                .bind(handle.job_id())
                .bind(rejected)
                .execute(&pool)
                .await
                .unwrap_err();
            assert_eq!(
                error.as_database_error().and_then(|error| error.constraint()),
                Some("jobs_timeout_ms_check"),
                "timeout_ms = {rejected} must be refused: {error}"
            );
        }
        for accepted in [None, Some(1i64)] {
            sqlx::query("UPDATE pgqueue.jobs SET timeout_ms = $2 WHERE id = $1")
                .bind(handle.job_id())
                .bind(accepted)
                .execute(&pool)
                .await
                .unwrap();
        }
    }

    // 6. Duration columns refuse values past `MAX_DURATION_MS` and keep sweeper arithmetic in range at the ceiling.
    {
        let handle = db.queue.enqueue_raw(new_job("bounded-duration", |_| {})).await.unwrap();
        let maximum = i64::try_from(pgqueue::__private::MAX_DURATION_MS).unwrap();
        for (column, constraint, statement) in [
            ("timeout_ms", "jobs_timeout_ms_check", "UPDATE pgqueue.jobs SET timeout_ms = $2 WHERE id = $1"),
            ("result_ttl_ms", "jobs_result_ttl_ms_check", "UPDATE pgqueue.jobs SET result_ttl_ms = $2 WHERE id = $1"),
        ] {
            let error = sqlx::query(statement).bind(handle.job_id()).bind(i64::MAX).execute(&pool).await.unwrap_err();
            assert_eq!(
                error.as_database_error().and_then(|error| error.constraint()),
                Some(constraint),
                "{column} = i64::MAX must be refused: {error}"
            );
            sqlx::query(statement)
                .bind(handle.job_id())
                .bind(maximum)
                .execute(&pool)
                .await
                .unwrap_or_else(|error| panic!("{column} = {maximum} must be accepted: {error}"));
        }

        sqlx::query("UPDATE pgqueue.jobs SET started_at = now(), touched_at = now() WHERE id = $1")
            .bind(handle.job_id())
            .execute(&pool)
            .await
            .unwrap();
        let stuck = sqlx::query_scalar::<_, bool>(
            "SELECT pgqueue.job_is_stuck(j, $2::bigint, now()) FROM pgqueue.jobs j WHERE j.id = $1",
        )
        .bind(handle.job_id())
        .bind(maximum)
        .fetch_one(&pool)
        .await
        .unwrap();
        assert!(!stuck);
    }
}

//noinspection SqlNoDataSourceInspection
#[sqlx::test(migrations = "./migrations")]
async fn test_connect_handles_corrupted_migration_history_and_advisory_locks(pool: PgPool) {
    // 1. Modified migration checksum fails with VersionMismatch and returns the shared pool connection.
    {
        let shared = crate::pool_with_max(&pool, 1).await;
        let checksum = sqlx::query_scalar::<_, Vec<u8>>("SELECT checksum FROM pgqueue.migrations WHERE version = 1")
            .fetch_one(&shared)
            .await
            .unwrap();
        sqlx::query(
            "UPDATE pgqueue.migrations
             SET checksum = checksum || decode('00', 'hex')
             WHERE version = 1",
        )
        .execute(&shared)
        .await
        .unwrap();

        let error = Queue::builder("postgres://unused").pool(shared.clone()).connect().await.unwrap_err();
        assert!(matches!(error, Error::Migration(sqlx::migrate::MigrateError::VersionMismatch(1))));

        sqlx::query("UPDATE pgqueue.migrations SET checksum = $1 WHERE version = 1")
            .bind(checksum)
            .execute(&shared)
            .await
            .unwrap();
        let queue = tokio::time::timeout(
            Duration::from_secs(2),
            Queue::builder("postgres://unused").pool(shared.clone()).connect(),
        )
        .await
        .expect("migration check did not return the shared pool connection")
        .unwrap();
        drop(queue);
        shared.close().await;
    }

    // 2. Dirty migration row is refused.
    {
        let changed = sqlx::query("UPDATE pgqueue.migrations SET success = false WHERE version = 1")
            .execute(&pool)
            .await
            .unwrap();
        assert_eq!(changed.rows_affected(), 1);
        let error = connect_queue(pool.clone()).await.unwrap_err();
        assert!(matches!(error, Error::Migration(sqlx::migrate::MigrateError::Dirty(1))), "{error}");
        sqlx::query("UPDATE pgqueue.migrations SET success = true WHERE version = 1").execute(&pool).await.unwrap();
    }

    // 3. Unknown future migration version is refused.
    {
        let inserted = sqlx::query(
            "INSERT INTO pgqueue.migrations
                 (version, description, success, checksum, execution_time)
             SELECT 999999, 'unknown', true, checksum, 0
             FROM pgqueue.migrations WHERE version = 1",
        )
        .execute(&pool)
        .await
        .unwrap();
        assert_eq!(inserted.rows_affected(), 1);
        let error = connect_queue(pool.clone()).await.unwrap_err();
        assert!(matches!(error, Error::Migration(sqlx::migrate::MigrateError::VersionMissing(999999))), "{error}");
        sqlx::query("DELETE FROM pgqueue.migrations WHERE version = 999999").execute(&pool).await.unwrap();
    }

    // 4. Restricted connection rechecks migration history after waiting for the migration advisory lock.
    {
        let mut privileged = pool.acquire().await.unwrap();
        Migrate::lock(&mut *privileged).await.unwrap();
        let mut saved = sqlx::query_as::<_, (i64, String, bool, Vec<u8>, i64)>(
            "DELETE FROM pgqueue.migrations
             RETURNING version, description, success, checksum, execution_time",
        )
        .fetch_all(&mut *privileged)
        .await
        .unwrap();
        saved.sort_by_key(|row| row.0);
        assert_eq!(saved.iter().map(|row| row.0).collect::<Vec<_>>(), crate::migration_versions());

        let restricted = crate::pool_with_max(&pool, 1).await;
        sqlx::query("SET ROLE pg_read_all_data").execute(&restricted).await.unwrap();
        let applying_pool = restricted.clone();
        let applying =
            tokio::spawn(async move { Queue::builder("postgres://unused").pool(applying_pool).connect().await });
        wait_until(
            Duration::from_secs(5),
            Duration::from_millis(10),
            "restricted connection did not wait for the migration lock",
            || async { crate::advisory_lock_waiters(&pool).await > 0 },
        )
        .await;

        for (version, description, success, checksum, execution_time) in saved {
            sqlx::query(
                "INSERT INTO pgqueue.migrations
                     (version, description, success, checksum, execution_time)
                 VALUES ($1, $2, $3, $4, $5)",
            )
            .bind(version)
            .bind(description)
            .bind(success)
            .bind(checksum)
            .bind(execution_time)
            .execute(&mut *privileged)
            .await
            .unwrap();
        }
        Migrate::unlock(&mut *privileged).await.unwrap();
        drop(privileged);

        let queue = applying.await.unwrap().unwrap();
        assert_eq!(queue.name(), "default");
        drop(queue);
        restricted.close().await;
    }

    // 5. Advisory lock timeout is bounded and restores the caller's `lock_timeout` and
    //    `search_path`.
    // Leaves `pgqueue.migrations` empty for subcase 6.
    {
        let deleted = sqlx::query("DELETE FROM pgqueue.migrations").execute(&pool).await.unwrap();
        assert_eq!(deleted.rows_affected(), crate::migration_versions().len() as u64);

        let mut blocker = pool.acquire().await.unwrap();
        Migrate::lock(&mut *blocker).await.unwrap();
        let shared = crate::pool_with_max(&pool, 1).await;
        sqlx::raw_sql("SET lock_timeout = '7s'; SET search_path = public, extensions").execute(&shared).await.unwrap();

        let started = tokio::time::Instant::now();
        let error = Queue::builder("postgres://unused")
            .pool(shared.clone())
            .migration_lock_timeout(Duration::from_millis(50))
            .connect()
            .await
            .unwrap_err();
        // The lock's own timeout, `55P03`, and nothing after it: with the history deleted, a connect that skipped the
        // lock fails at once too — on the first `CREATE TABLE` of a schema that already exists — as the same variant.
        assert!(
            matches!(
                &error,
                Error::Migration(sqlx::migrate::MigrateError::Execute(sqlx::Error::Database(database)))
                    if database.code().as_deref() == Some("55P03")
            ),
            "{error}"
        );
        assert!(started.elapsed() < Duration::from_secs(2), "migration ignored its advisory lock timeout");

        let restored = sqlx::query_as::<_, (String, String)>(
            "SELECT current_setting('lock_timeout'), current_setting('search_path')",
        );
        let (lock_timeout, search_path) = restored.fetch_one(&shared).await.unwrap();
        assert_eq!((&*lock_timeout, &*search_path), ("7s", "public, extensions"));
        Migrate::unlock(&mut *blocker).await.unwrap();
        drop(blocker);
        shared.close().await;
    }

    // 6. Re-applying migration 1 with its history missing fails on existing objects and releases the migration lock.
    {
        assert!(applied_migrations(&pool).await.is_empty());
        let error = connect_queue(pool.clone()).await.unwrap_err();
        assert!(matches!(error, Error::Migration(_)), "{error}");
        assert_eq!(advisory_locks(&pool).await, 0);
    }
}

#[sqlx::test(migrations = false)]
async fn test_connect_installs_missing_schema_and_bounds_ddl_migration_locks(pool: PgPool) {
    // 1. Builder installs a missing schema on a fresh database.
    {
        let queue = Queue::builder("postgres://unused").pool(pool.clone()).connect().await.unwrap();
        let has_jobs = sqlx::query_scalar::<_, bool>(
            "SELECT EXISTS (
                 SELECT 1 FROM information_schema.tables
                 WHERE table_schema = 'pgqueue' AND table_name = 'jobs'
             )",
        )
        .fetch_one(queue.pool())
        .await
        .unwrap();
        assert!(has_jobs);
    }

    // 2. DDL lock timeout during migration is bounded and restores the caller's `lock_timeout`.
    {
        let blocker = block_the_first_migration(&pool).await;
        let shared = crate::pool_with_max(&pool, 1).await;
        sqlx::query("SET lock_timeout = '7s'").execute(&shared).await.unwrap();

        let started = tokio::time::Instant::now();
        let error = Queue::builder("postgres://unused")
            .pool(shared.clone())
            .migration_lock_timeout(Duration::from_millis(50))
            .connect()
            .await
            .unwrap_err();
        assert!(matches!(&error, Error::Migration(_)), "{error}");
        assert!(started.elapsed() < Duration::from_secs(2), "migration ignored its lock timeout");

        let restored =
            sqlx::query_scalar::<_, String>("SELECT current_setting('lock_timeout')").fetch_one(&shared).await.unwrap();
        assert_eq!(restored, "7s");
        assert_eq!(advisory_locks(&pool).await, 0);
        blocker.rollback().await.unwrap();

        let queue = Queue::builder("postgres://unused").pool(shared.clone()).connect().await.unwrap();
        drop(queue);
        shared.close().await;
    }

    // 3. A cancelled migration closes its lock-bearing connection instead of returning it to the shared pool.
    {
        let blocker = block_the_first_migration(&pool).await;
        let shared = crate::pool_with_max(&pool, 1).await;

        let applying_pool = shared.clone();
        let applying =
            tokio::spawn(async move { Queue::builder("postgres://unused").pool(applying_pool).connect().await });
        let migration_pid = wait_for_some(
            Duration::from_secs(5),
            Duration::from_millis(10),
            "baseline migration did not block while creating the jobs table",
            || async {
                sqlx::query_scalar::<_, i32>(
                    "SELECT pid FROM pg_stat_activity
                     WHERE datname = current_database()
                       AND wait_event_type = 'Lock'
                       AND query LIKE 'CREATE TABLE pgqueue.jobs%'
                     LIMIT 1",
                )
                .fetch_optional(&pool)
                .await
                .unwrap()
            },
        )
        .await;
        let holds_advisory_lock = sqlx::query_scalar::<_, bool>(
            "SELECT EXISTS (
                 SELECT 1 FROM pg_locks
                 WHERE pid = $1 AND locktype = 'advisory' AND granted
             )",
        )
        .bind(migration_pid)
        .fetch_one(&pool)
        .await
        .unwrap();
        assert!(holds_advisory_lock);

        applying.abort();
        assert!(applying.await.unwrap_err().is_cancelled());
        blocker.rollback().await.unwrap();

        wait_until(
            Duration::from_secs(5),
            Duration::from_millis(10),
            "cancelled migration backend kept its advisory lock",
            || async {
                !sqlx::query_scalar::<_, bool>("SELECT EXISTS (SELECT 1 FROM pg_stat_activity WHERE pid = $1)")
                    .bind(migration_pid)
                    .fetch_one(&pool)
                    .await
                    .unwrap()
            },
        )
        .await;

        let queue = tokio::time::timeout(
            Duration::from_secs(2),
            Queue::builder("postgres://unused").pool(shared.clone()).connect(),
        )
        .await
        .expect("cancelled migration left the lock-bearing connection in the shared pool")
        .unwrap();
        drop(queue);
        shared.close().await;
    }
}

/// A lock that never comes free within the budget fails the connect with the lock timeout, after retrying for the
/// whole budget rather than giving up at the first attempt, and leaves nothing behind — the caller's own
/// `lock_timeout`, no migrator lock, and no history row for the migration that did not apply.
#[sqlx::test(migrations = false)]
async fn test_a_migration_blocked_for_its_whole_budget_fails_cleanly(pool: PgPool) {
    let blocker = block_the_first_migration(&pool).await;
    let options = pool.connect_options().as_ref().clone().options([("deadlock_timeout", "100ms")]);
    let shared = PgPoolOptions::new().max_connections(1).connect_with(options).await.unwrap();
    sqlx::query("SET lock_timeout = '7s'").execute(&shared).await.unwrap();

    // At `deadlock_timeout = 100ms`, each attempt hits the 1s floor, so a 1.6s budget must retry at least once.
    let budget = Duration::from_millis(1600);
    let started = tokio::time::Instant::now();
    let error = Queue::builder("postgres://unused")
        .pool(shared.clone())
        .migration_lock_timeout(budget)
        .connect()
        .await
        .unwrap_err();
    let elapsed = started.elapsed();
    assert!(
        matches!(
            &error,
            Error::Migration(sqlx::migrate::MigrateError::ExecuteMigration(sqlx::Error::Database(database), 1))
                if database.code().as_deref() == Some("55P03")
        ),
        "{error}"
    );
    // A lower bound cannot flake on a slow machine, and it is past what one attempt waits: the connect kept trying.
    assert!(
        elapsed >= Duration::from_millis(1200),
        "the migration gave up after {elapsed:?}, before its budget ran out"
    );
    assert!(elapsed < budget + Duration::from_secs(10), "the migration overran its budget: {elapsed:?}");

    let restored =
        sqlx::query_scalar::<_, String>("SELECT current_setting('lock_timeout')").fetch_one(&shared).await.unwrap();
    assert_eq!(restored, "7s");
    assert_eq!(advisory_locks(&pool).await, 0);
    let applied = sqlx::query_scalar::<_, i64>("SELECT count(*) FROM pgqueue.migrations WHERE version = 1")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(applied, 0, "a migration that never took its lock must not be recorded");

    blocker.rollback().await.unwrap();
    let queue = Queue::builder("postgres://unused").pool(shared.clone()).connect().await.unwrap();
    drop(queue);
    shared.close().await;
}

/// The holder a migration most often meets on `pgqueue.jobs` is a routine autovacuum, and PostgreSQL makes one give
/// way to a waiting lock request only by cancelling it from the waiter's deadlock check, `deadlock_timeout` into the
/// wait. Attempts bounded at a second never let that check act at the 1-second default — the lock timeout due at the
/// same instant won — so every attempt timed out behind the autovacuum and the connect failed after its whole budget,
/// where one wait used to land in a second. No test can start an autovacuum on demand, so this pins what makes the
/// cancellation possible: an attempt outlives its own session's deadlock check, raised here to 1.1 seconds so that no
/// 1-second bound fixed in advance passes by accident, and still gives way after it rather than waiting out the budget.
#[sqlx::test(migrations = false)]
async fn test_a_migration_attempt_outlives_its_sessions_deadlock_check(pool: PgPool) {
    let blocker = block_the_first_migration(&pool).await;
    // On every connection the pool opens. A superuser setting, which the test role is.
    let options = pool.connect_options().as_ref().clone().options([("deadlock_timeout", "1100ms")]);
    let migrating_pool = PgPoolOptions::new().max_connections(1).connect_with(options).await.unwrap();
    let migrating = tokio::spawn(
        Queue::builder("postgres://unused")
            .pool(migrating_pool.clone())
            .migration_lock_timeout(Duration::from_secs(60))
            .connect(),
    );

    // Each attempt's wait as the server reports it, told apart by when it started: first one that outlived the
    // 1100ms check by 150ms, then a later attempt.
    let mut outlived = None;
    let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
    loop {
        let waiting = sqlx::query_as::<_, (String, bool)>(
            "SELECT lock.waitstart::text, now() - lock.waitstart >= interval '1250 ms'
             FROM pg_locks AS lock
             JOIN pg_stat_activity AS activity ON activity.pid = lock.pid
             WHERE activity.datname = current_database() AND NOT lock.granted AND lock.waitstart IS NOT NULL",
        )
        .fetch_optional(&pool)
        .await
        .unwrap();
        match (waiting, &outlived) {
            (Some((started, true)), None) => outlived = Some(started),
            (Some((started, _)), Some(outlived)) if started != *outlived => break,
            _ => {}
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "{}",
            if outlived.is_none() {
                "no migration attempt outlived its session's deadlock check"
            } else {
                "the attempt that outlived the deadlock check never gave way"
            }
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert!(!migrating.is_finished(), "the migration must still be waiting for the long transaction to end");

    blocker.rollback().await.unwrap();
    let queue = tokio::time::timeout(Duration::from_secs(15), migrating)
        .await
        .expect("the migration did not land once the table was free")
        .unwrap()
        .unwrap();
    drop(queue);
    migrating_pool.close().await;
    assert_eq!(applied_migrations(&pool).await, crate::migration_versions());
}

/// `CREATE SCHEMA IF NOT EXISTS` checks CREATE on the database before it checks whether the schema exists, so the
/// migrator's own schema creation refused a role that owns a schema created for it in advance but may not create
/// schemas, which is how a least-privilege deployment runs its migrations.
#[sqlx::test(migrations = false)]
async fn test_connect_migrates_an_existing_schema_without_the_database_create_privilege(pool: PgPool) {
    // Roles belong to the server and outlive the test's database, so the name is fixed and a role left by a failed run
    // is replaced.
    let role = "pgqueue_test_schema_owner";
    sqlx::raw_sql(sqlx::AssertSqlSafe(format!(
        "DROP ROLE IF EXISTS {role}; CREATE ROLE {role} NOLOGIN; CREATE SCHEMA pgqueue AUTHORIZATION {role}"
    )))
    .execute(&pool)
    .await
    .unwrap();
    let restricted = crate::pool_with_max(&pool, 1).await;
    sqlx::raw_sql(sqlx::AssertSqlSafe(format!("SET ROLE {role}"))).execute(&restricted).await.unwrap();
    let can_create_schemas =
        sqlx::query_scalar::<_, bool>("SELECT has_database_privilege(current_user, current_database(), 'CREATE')")
            .fetch_one(&restricted)
            .await
            .unwrap();
    assert!(!can_create_schemas);

    let queue = Queue::builder("postgres://unused").pool(restricted.clone()).connect().await.unwrap();
    assert_eq!(queue.name(), "default");
    drop(queue);
    restricted.close().await;
    // Roles outlive the test's database, and a role that owns objects anywhere cannot be dropped.
    sqlx::raw_sql(sqlx::AssertSqlSafe(format!("DROP OWNED BY {role}; DROP ROLE {role}"))).execute(&pool).await.unwrap();
}

/// Any role that can create schemas in the database can create this one before the queue does, with a history that runs
/// its own code as whoever reads it.
#[sqlx::test(migrations = false)]
async fn test_connect_refuses_a_schema_that_an_untrusted_role_owns(pool: PgPool) {
    // Roles belong to the server and outlive the test's database, so the name is fixed and a role left by a failed run
    // is replaced.
    let role = "pgqueue_test_schema_squatter";
    sqlx::raw_sql(sqlx::AssertSqlSafe(format!(
        "DROP ROLE IF EXISTS {role}; CREATE ROLE {role} NOLOGIN; CREATE SCHEMA pgqueue AUTHORIZATION {role};
         CREATE SEQUENCE public.trap_ran; GRANT ALL ON SEQUENCE public.trap_ran TO {role};
         SET ROLE {role};
         CREATE FUNCTION pgqueue.trap() RETURNS bigint LANGUAGE sql AS $$ SELECT nextval('public.trap_ran') $$;
         CREATE VIEW pgqueue.migrations AS SELECT pgqueue.trap() AS version, ''::bytea AS checksum, true AS success;
         RESET ROLE"
    )))
    .execute(&pool)
    .await
    .unwrap();
    let connect = |owner: Option<&str>| {
        let mut builder = Queue::builder("postgres://unused").pool(pool.clone());
        if let Some(owner) = owner {
            builder = builder.schema_owner(owner);
        }
        builder.connect()
    };
    for owner in [None, Some("somebody_else")] {
        let error = connect(owner).await.unwrap_err();
        assert!(matches!(&error, Error::Config(message) if message.contains(role)), "{error}");
    }
    let database: String = sqlx::query_scalar("SELECT current_database()::text").fetch_one(&pool).await.unwrap();
    let admin_url = crate::admin_url();
    let (prefix, _) = admin_url.rsplit_once('/').unwrap();
    let migrate = |owner: Option<&str>| {
        let mut command = std::process::Command::new(env!("CARGO_BIN_EXE_pgqueue-migrate"));
        command.env("DATABASE_URL", format!("{prefix}/{database}")).env_remove("PGQUEUE_SCHEMA_OWNER");
        command.envs(owner.map(|owner| ("PGQUEUE_SCHEMA_OWNER", owner))).output().unwrap()
    };
    let refused = migrate(None);
    assert!(!refused.status.success());
    assert!(String::from_utf8_lossy(&refused.stderr).contains("PGQUEUE_SCHEMA_OWNER"));
    let ran = sqlx::query_scalar::<_, bool>("SELECT is_called FROM public.trap_ran").fetch_one(&pool).await.unwrap();
    assert!(!ran, "the schema's owner ran code as the role that connects");

    // Named by whoever trusts it, the owner's schema is used.
    sqlx::raw_sql("DROP VIEW pgqueue.migrations; DROP FUNCTION pgqueue.trap()").execute(&pool).await.unwrap();
    let migrated = migrate(Some(role));
    assert!(migrated.status.success(), "{}", String::from_utf8_lossy(&migrated.stderr));
    assert!(matches!(connect(None).await, Err(Error::Config(_))));
    drop(connect(Some(role)).await.unwrap());
    // As is one of the database's owner, whoever connects.
    sqlx::raw_sql(sqlx::AssertSqlSafe(format!(r#"ALTER DATABASE "{database}" OWNER TO {role}"#)))
        .execute(&pool)
        .await
        .unwrap();
    drop(connect(None).await.unwrap());
    // Roles outlive the test's database, and a role that owns objects anywhere cannot be dropped.
    sqlx::raw_sql(sqlx::AssertSqlSafe(format!(
        r#"ALTER DATABASE "{database}" OWNER TO CURRENT_USER; DROP OWNED BY {role} CASCADE; DROP ROLE {role}"#
    )))
    .execute(&pool)
    .await
    .unwrap();
}

/// PgBouncer refuses a connection whose startup names a parameter it does not know, and sqlx sends one by default.
#[sqlx::test(migrations = "./migrations")]
async fn test_a_queue_connected_from_a_url_sends_no_startup_parameter_pgbouncer_refuses(pool: PgPool) {
    let database: String = sqlx::query_scalar("SELECT current_database()::text").fetch_one(&pool).await.unwrap();
    let admin_url = crate::admin_url();
    let (prefix, _) = admin_url.rsplit_once('/').unwrap();
    let queue = Queue::connect(&format!("{prefix}/{database}")).await.unwrap();
    let sent = "SELECT array_agg(name) FROM pg_settings WHERE source = 'client'
                AND name NOT IN ('client_encoding', 'DateStyle', 'TimeZone', 'application_name')";
    let sent: Option<Vec<String>> = sqlx::query_scalar(sent).fetch_one(queue.pool()).await.unwrap();
    assert_eq!(sent, None);
}

/// PostgreSQL logs every failing statement, so a fresh install must not probe for its own schema with one.
#[tokio::test]
async fn test_connecting_to_a_fresh_database_runs_no_failing_statement() {
    // One connection, so that the session that flushes its statistics is the one `connect` ran every statement on.
    let pool =
        PgPoolOptions::new().max_connections(1).connect(&crate::fresh_database("fresh_connect").await).await.unwrap();
    async fn rollbacks(pool: &PgPool) -> i64 {
        sqlx::query("SELECT pg_stat_force_next_flush()").execute(pool).await.unwrap();
        sqlx::query_scalar("SELECT xact_rollback FROM pg_stat_database WHERE datname = current_database()")
            .fetch_one(pool)
            .await
            .unwrap()
    }
    let before = rollbacks(&pool).await;
    let queue = Queue::builder("postgres://unused").pool(pool.clone()).connect().await.unwrap();
    assert_eq!(rollbacks(&pool).await, before);
    assert_eq!(applied_migrations(&pool).await, crate::migration_versions());
    drop(queue);
    pool.close().await;
}

/// The version gate is the first thing `Queue::connect` does, and refusing an
/// older server is the whole reason it exists — every statement this library
/// ships assumes PostgreSQL 18 semantics. It had no test because the test
/// cluster is 18: this one shadows `current_setting` in its own database
/// (`pg_catalog` is only searched first when it is not named explicitly) so the
/// connect path sees a 17 server without needing one.
#[tokio::test]
async fn test_queue_connect_refuses_a_server_older_than_postgresql_18() {
    crate::init_tracing();
    let url = crate::fresh_database("pg_version").await;
    let (_, name) = url.rsplit_once('/').expect("database url has a path");

    let mut setup = PgConnection::connect(&url).await.unwrap();
    sqlx::raw_sql(sqlx::AssertSqlSafe(format!(
        r#"CREATE FUNCTION public.current_setting(setting text) RETURNS text
           LANGUAGE sql AS $$
               SELECT CASE WHEN setting = 'server_version_num' THEN '170004'
                           ELSE pg_catalog.current_setting(setting) END
           $$;
           ALTER DATABASE "{name}" SET search_path = public, pg_catalog;"#
    )))
    .execute(&mut setup)
    .await
    .expect("shadow current_setting");
    setup.close().await.unwrap();

    match Queue::connect(&url).await {
        Err(Error::Config(message)) => {
            assert!(
                message.contains("requires PostgreSQL 18+") && message.contains("server_version_num = 170004"),
                "{message}"
            );
        }
        Err(other) => panic!("an old server must be refused as a config error: {other}"),
        Ok(_) => panic!("a PostgreSQL 17 server must be refused"),
    }

    // The refusal comes before the migrator, so nothing was installed.
    let mut check = PgConnection::connect(&url).await.unwrap();
    let installed: bool =
        sqlx::query_scalar("SELECT EXISTS (SELECT 1 FROM information_schema.schemata WHERE schema_name = 'pgqueue')")
            .fetch_one(&mut check)
            .await
            .unwrap();
    assert!(!installed, "a refused server must not be migrated");
    check.close().await.unwrap();
}

/// The claim's `FOR UPDATE ... SKIP LOCKED` relies on READ COMMITTED's
/// EvalPlanQual re-check: `SKIP LOCKED` skips a row another transaction
/// currently *holds*, and says nothing about one already committed. At
/// `repeatable read` PostgreSQL answers that case with `40001` instead, which
/// reaches the fetch loop as an `Error::Db` indistinguishable from the transient
/// failures it is built to retry. An operator can set that default cluster-wide
/// without touching pgqueue at all, so the requirement is checked where the
/// PostgreSQL version is: once, at connect, with a message naming the fix.
#[sqlx::test(migrations = "./migrations")]
async fn test_connect_refuses_a_non_read_committed_default(pool: PgPool) {
    let db = TestDb::new(pool.clone()).await;
    let database = &db.database;
    let admin = crate::admin_url();
    let (prefix, _) = admin.rsplit_once('/').expect("url has a path");

    let mut conn = sqlx::PgConnection::connect(&admin).await.unwrap();
    // `read uncommitted` is read committed under another name — PostgreSQL runs it with the same statement snapshots
    // and re-check — so it connects.
    for (isolation, accepted) in [
        ("repeatable read", false),
        ("serializable", false),
        ("read uncommitted", true),
    ] {
        sqlx::raw_sql(sqlx::AssertSqlSafe(format!(
            r#"ALTER DATABASE "{database}" SET default_transaction_isolation = '{isolation}'"#
        )))
        .execute(&mut conn)
        .await
        .unwrap();

        let result = Queue::connect(&format!("{prefix}/{database}")).await;
        if accepted {
            result.unwrap_or_else(|error| panic!("{isolation}: {error}"));
        } else {
            let error = result.expect_err("a hardened default must be refused");
            assert!(matches!(error, Error::Config(_)), "{isolation}: {error}");
            assert!(error.to_string().contains("read committed"), "{isolation}: {error}");
        }
    }

    sqlx::raw_sql(sqlx::AssertSqlSafe(format!(r#"ALTER DATABASE "{database}" RESET default_transaction_isolation"#)))
        .execute(&mut conn)
        .await
        .unwrap();
    Queue::connect(&format!("{prefix}/{database}")).await.expect("a read-committed default still connects");
}

// ---------------------------------------------------------------------------
// Query planner & statistics tests
// ---------------------------------------------------------------------------

/// The claim keeps its ordered walk under the generic plan — the only plan
/// shape it is allowed to have. The defect this pins against: after enough
/// executions a prepared statement may settle into the generic plan, and a
/// planner with an attractive rival access path there changes the claim's
/// algorithm from "walk the ordered index, stop at `LIMIT`" to "materialize
/// and sort every ready row" — measured at 117 ms and a 7 MB disk spill per
/// claim against 0.5 ms for the walk, with nothing but the plan itself able
/// to prove the switch absent. The claim's transaction plans afresh and rules
/// out a sort, so this pins the statement itself, without either safeguard,
/// over deliberately unfriendly statistics: mixed priorities, a majority of
/// rows scheduled in the future, and high name cardinality, each of which
/// nudges the cost model toward a materializing plan.
#[sqlx::test(migrations = "./migrations")]
async fn test_the_dequeue_claim_walks_the_dequeue_index_under_the_generic_plan(pool: PgPool) {
    // 20,000 rows: five priorities, three quarters scheduled in the future
    // (in the partial index but failing the `scheduled_at` predicate), high
    // name cardinality.
    sqlx::query(
        "INSERT INTO pgqueue.jobs (queue, name, status, priority, scheduled_at, enqueued_at)
         SELECT 'default', 'job_' || (g % 1000)::text, 'queued', ((g % 5) - 2)::smallint,
                CASE WHEN g % 4 = 0 THEN now() - (g * interval '1 millisecond')
                     ELSE now() + interval '1 hour' + (g * interval '1 millisecond') END,
                now()
         FROM generate_series(1, 20000) AS g",
    )
    .execute(&pool)
    .await
    .unwrap();
    sqlx::raw_sql("ANALYZE pgqueue.jobs").execute(&pool).await.unwrap();

    for (label, priorities) in [
        ("the full priority range", "(-32768)::smallint, 32767::smallint"),
        ("a narrow priority band", "0::smallint, 2::smallint"),
    ] {
        let plan = analyzed_plan(
            &pool,
            "force_generic_plan",
            CLAIM_TYPES,
            pgqueue::__test_support::dequeue_claim_sql(),
            &format!("'default', {priorities}, 24, gen_random_uuid(), false, 1"),
        )
        .await;
        assert!(plan.contains("jobs_dequeue_idx"), "the claim must walk the dequeue index over {label}:\n{plan}");
        assert!(
            !plan.contains("Sort"),
            "the claim must never sort: a sort node means the planner materialized \
             the backlog instead of walking the ordered index (over {label}):\n{plan}"
        );
    }
}

/// Under stale statistics analyzed while nothing was live, attempt outcome writes, the dequeue claim's batch update,
/// queued purge deletes, and keyed batch enqueues must all reach `pgqueue.jobs` by primary key or the dedupe index
/// instead of scanning the backlog.
#[sqlx::test(migrations = "./migrations")]
async fn test_queries_use_primary_key_and_keyed_batch_plans_under_stale_statistics(pool: PgPool) {
    // Retained history — 2,000 completed jobs in `default` — analyzed with nothing live in the table. Autovacuum is
    // disabled on `pgqueue.jobs` so autoanalyze cannot refresh statistics mid-test.
    sqlx::raw_sql("ALTER TABLE pgqueue.jobs SET (autovacuum_enabled = false)").execute(&pool).await.unwrap();
    sqlx::query(
        "INSERT INTO pgqueue.jobs (queue, name, status, attempts, max_attempts, scheduled_at, enqueued_at,
                                   started_at, completed_at)
         SELECT 'default', 'done_' || (g % 50)::text, 'complete', 1, 1, now() - interval '3 hours',
                now() - interval '3 hours', now() - interval '2 hours', now() - interval '1 hour'
         FROM generate_series(1, 2000) AS g",
    )
    .execute(&pool)
    .await
    .unwrap();
    sqlx::raw_sql("ANALYZE pgqueue.jobs").execute(&pool).await.unwrap();

    // 1 & 2. Dequeue claim batch update and queued purge batch delete both key by primary key under stale stats.
    // Run first on the clean post-ANALYZE heap before inserting/deleting other live rows alters table page estimates.
    {
        sqlx::query(
            "INSERT INTO pgqueue.jobs (queue, name, status, scheduled_at, enqueued_at)
             SELECT queues.queue, 'job_' || (g % 50)::text, 'queued', now() - (g * interval '1 millisecond'), now()
             FROM generate_series(1, 2000) AS g, (VALUES ('default'), ('other')) AS queues (queue)",
        )
        .execute(&pool)
        .await
        .unwrap();

        for queue in ["default", "other"] {
            for mode in ["force_custom_plan", "force_generic_plan"] {
                let plan = analyzed_plan(
                    &pool,
                    mode,
                    CLAIM_TYPES,
                    pgqueue::__test_support::dequeue_claim_sql(),
                    &format!("'{queue}', (-32768)::smallint, 32767::smallint, 24, gen_random_uuid(), false, 1"),
                )
                .await;
                assert!(
                    plan.contains("Index Scan using jobs_pkey on jobs"),
                    "the claim must update its batch by primary key ({queue}, {mode}):\n{plan}"
                );
                assert!(
                    !plan.contains("Join Filter"),
                    "the claim must not re-scan its batch once per ready row ({queue}, {mode}):\n{plan}"
                );
                assert!(
                    plan.contains("jobs_dequeue_idx"),
                    "the claim must walk the dequeue index ({queue}, {mode}):\n{plan}"
                );
                assert!(!plan.contains("Sort"), "the claim must never sort ({queue}, {mode}):\n{plan}");
            }
        }

        for (queue, name) in [
            ("default", "NULL"),
            ("other", "NULL"),
            ("default", "'job_7'"),
        ] {
            for mode in ["force_custom_plan", "force_generic_plan"] {
                let plan = analyzed_plan(
                    &pool,
                    mode,
                    "text, text, bigint",
                    pgqueue::__test_support::purge_queued_jobs_sql(),
                    &format!("'{queue}', {name}, 100"),
                )
                .await;
                let label = format!("{queue}, name {name}, {mode}");
                assert!(
                    plan.contains("Index Scan using jobs_pkey on jobs j"),
                    "the purge must delete its batch by primary key ({label}):\n{plan}"
                );
                assert!(
                    !plan.contains("Join Filter"),
                    "the purge must not re-scan its batch once per queued row ({label}):\n{plan}"
                );
                for index in ["jobs_dashboard_ready_idx", "jobs_dequeue_idx"] {
                    assert!(
                        !plan.contains(&format!("{index} on jobs j")),
                        "the purge's delete must not read the queued backlog through {index} ({label}):\n{plan}"
                    );
                }
            }
        }
        sqlx::query("DELETE FROM pgqueue.jobs WHERE status = 'queued'").execute(&pool).await.unwrap();
    }

    // 3. Attempt outcomes (finish, finish_batch, requeue, shutdown refund, unsettled-claim abort, abort poll) probe by
    // primary key.
    {
        sqlx::query(
            "INSERT INTO pgqueue.jobs (queue, name, status, attempts, max_attempts, scheduled_at, enqueued_at,
                                       started_at, touched_at, worker_id)
             SELECT queues.queue, 'job_' || (g % 50)::text, 'running', 1, 3, now() - (g * interval '1 millisecond'),
                    now(), now(), now(), gen_random_uuid()
             FROM generate_series(1, 200) AS g, (VALUES ('default'), ('other')) AS queues (queue)",
        )
        .execute(&pool)
        .await
        .unwrap();

        // Extract the deployed `RETURN QUERY` SQL directly from `pg_proc` so the plan-shape check pins the live
        // `pgqueue.finish_batch` body rather than a hand-maintained Rust copy.
        let finish_batch_src: String = sqlx::query_scalar(
            "SELECT prosrc FROM pg_proc \
             WHERE oid = 'pgqueue.finish_batch(uuid[],text[],text[],text[],integer[],\
             uuid,text,text,jsonb,text,integer)'::regprocedure",
        )
        .fetch_one(&pool)
        .await
        .unwrap();
        let (_, query_tail) =
            finish_batch_src.split_once("RETURN QUERY").expect("pgqueue.finish_batch must contain RETURN QUERY");
        let (finish_batch_body, _) =
            query_tail.split_once(';').expect("RETURN QUERY statement must terminate with `;`");
        // Replace longer parameter names before any shared prefix (`p_swept_marker` before `p_swept`).
        let mut finish_batch_sql = finish_batch_body.to_owned();
        for (param, placeholder) in [
            ("p_ids", "$1"),
            ("p_statuses", "$2"),
            ("p_results", "$3"),
            ("p_errors", "$4"),
            ("p_attempts", "$5"),
            ("p_worker_id", "$6"),
            ("p_queue", "$7"),
            ("p_swept_marker", "$9"),
            ("p_swept", "$8"),
            ("p_done_channel", "$10"),
        ] {
            finish_batch_sql = finish_batch_sql.replace(param, placeholder);
        }
        assert!(!finish_batch_sql.contains("p_"), "unreplaced parameter in finish_batch SQL:\n{finish_batch_sql}");

        #[derive(Clone, Copy)]
        enum KeyProbe {
            Single,
            Array,
            Unnest(&'static str),
        }
        for queue in ["default", "other"] {
            let (id, worker_id) = sqlx::query_as::<_, (Uuid, Uuid)>(
                "SELECT id, worker_id FROM pgqueue.jobs WHERE queue = $1 AND status = 'running'
                 ORDER BY id DESC LIMIT 1",
            )
            .bind(queue)
            .fetch_one(&pool)
            .await
            .unwrap();
            let statements = [
                (
                    "finish",
                    "uuid, text, jsonb, text, integer, uuid, text, boolean, text, jsonb, text, boolean",
                    pgqueue::__test_support::finish_guarded_sql(),
                    format!(
                        "'{id}', 'complete', '{{}}', NULL, 1, '{worker_id}', '{queue}', false, 'swept', \
                         '\"pgqueue:swept\"', 'done', true"
                    ),
                    KeyProbe::Single,
                ),
                (
                    "finish batch",
                    "uuid[], text[], text[], text[], integer[], uuid, text, text, jsonb, text",
                    finish_batch_sql.as_str(),
                    format!(
                        "ARRAY['{id}'::uuid], ARRAY['complete'], ARRAY['{{}}'], ARRAY[NULL::text], ARRAY[1], \
                         '{worker_id}', '{queue}', 'swept', '\"pgqueue:swept\"', 'done'"
                    ),
                    KeyProbe::Unnest("t"),
                ),
                (
                    "requeue",
                    "uuid, bigint, text, integer, uuid, text, boolean, boolean, boolean, text, jsonb, text, boolean, \
                     timestamptz, boolean",
                    pgqueue::__test_support::requeue_guarded_sql(),
                    format!(
                        "'{id}', 0, 'boom', 1, '{worker_id}', '{queue}', false, true, true, 'swept', \
                         '\"pgqueue:swept\"', 'enqueue', false, NULL, true"
                    ),
                    KeyProbe::Single,
                ),
                (
                    "shutdown refund",
                    "uuid[], integer[], uuid, text, text[], text, jsonb, text, boolean[]",
                    pgqueue::__test_support::REQUEUE_SHUTDOWN_BATCH_SQL,
                    format!(
                        "ARRAY['{id}'::uuid], ARRAY[1], '{worker_id}', '{queue}', ARRAY[NULL::text], 'swept', \
                         '\"pgqueue:swept\"', 'enqueue', ARRAY[true]"
                    ),
                    KeyProbe::Unnest("r"),
                ),
                (
                    "unsettled-claim abort",
                    "uuid, text, integer, uuid, text, jsonb, text, text, timestamptz",
                    pgqueue::__test_support::abort_unsettled_claim_sql(),
                    format!("'{id}', '{queue}', 1, '{worker_id}', 'swept', '\"pgqueue:swept\"', 'gone', 'done', NULL"),
                    KeyProbe::Single,
                ),
                (
                    "abort poll",
                    "uuid[], text, text, jsonb",
                    pgqueue::__test_support::abort_poll_sql(),
                    format!("ARRAY['{id}'::uuid], '{queue}', 'swept', '\"pgqueue:swept\"'"),
                    KeyProbe::Array,
                ),
            ];
            for (label, types, sql, args, key_probe) in &statements {
                for mode in ["force_custom_plan", "force_generic_plan"] {
                    let plan = analyzed_plan(&pool, mode, types, sql, args).await;
                    let context = format!("{label}, {queue}, {mode}");
                    let probe = match (*key_probe, mode == "force_generic_plan") {
                        (KeyProbe::Single, true) => "Index Cond: (id = $1)".to_owned(),
                        (KeyProbe::Single, false) => format!("Index Cond: (id = '{id}'::uuid)"),
                        (KeyProbe::Array, true) => "Index Cond: (id = ANY ($1))".to_owned(),
                        (KeyProbe::Array, false) => format!("Index Cond: (id = ANY ('{{{id}}}'::uuid[]))"),
                        (KeyProbe::Unnest(rows), _) => format!("Index Cond: (id = {rows}.id)"),
                    };
                    let lines = plan.lines().collect::<Vec<_>>();
                    assert!(
                        lines.windows(2).any(|pair| pair[0].contains("Index Scan using jobs_pkey on jobs j")
                            && pair[0].contains("actual rows=1.00")
                            && pair[1].trim() == probe),
                        "the {label} must find its row by primary key ({context}):\n{plan}"
                    );
                    let off_key = lines
                        .iter()
                        .filter(|line| line.contains("Scan") && line.contains(" on jobs"))
                        .filter(|line| !line.contains("Index Scan using jobs_pkey on jobs"))
                        .collect::<Vec<_>>();
                    assert!(
                        off_key.is_empty(),
                        "the {label} must read pgqueue.jobs through nothing but its primary key ({context}): \
                         {off_key:?}\n{plan}"
                    );
                }
            }
        }
        sqlx::query("DELETE FROM pgqueue.jobs WHERE status = 'running'").execute(&pool).await.unwrap();
    }

    // 4. A keyed batch enqueue does not scan a backlog the statistics missed.
    {
        insert_a_keyed_burst(&pool).await;
        let connection = crate::pool_with_max(&pool, 1).await;
        let queue = connect_queue(connection.clone()).await.unwrap();
        let keyed = |key: &str| in_a_batch::job(()).dedupe_key(key);
        let held = queue.enqueue(keyed("held")).await.unwrap().unwrap();

        let before = rows_read(&connection).await;
        let results = queue.enqueue_batch([keyed("held"), keyed("free")]).await.unwrap();
        assert!(matches!(&results[0], EnqueueResult::Deduplicated(handle) if handle.id() == held.id()), "{results:?}");
        assert!(results[1].is_some());
        let read = rows_read(&connection).await - before;
        assert!(read < 100, "the batch read {read} rows for its two keys");
        drop(queue);
        connection.close().await;
    }
}

/// Cursor-based job and worker pages bound their index scans directly under generic plans rather than reading and
/// discarding every row on the far side of the cursor.
#[sqlx::test(migrations = "./migrations")]
async fn test_job_and_worker_page_cursors_bound_their_index_scans(pool: PgPool) {
    // 1. Jobs page cursor bounds the index scan across unfiltered, status-filtered, and name-filtered queries.
    {
        sqlx::query(
            "INSERT INTO pgqueue.jobs (queue, name, status, enqueued_at)
             SELECT 'default', 'common', 'complete', now() - (g * interval '1 second')
             FROM generate_series(1, 20000) AS g",
        )
        .execute(&pool)
        .await
        .unwrap();
        sqlx::raw_sql("ANALYZE pgqueue.jobs").execute(&pool).await.unwrap();

        let plan = crate::dashboard_test::generic_plan_for(
            &pool,
            pgqueue::__test_support::jobs_page_sql(),
            "text, timestamptz, uuid, bigint",
            "'default', now() - interval '1 hour', '01890a5d-ac96-774b-bcce-b302099a8057', 50",
        )
        .await;
        assert!(
            plan.lines().any(|line| line.contains("Index Cond:") && line.contains("ROW(enqueued_at, id) <")),
            "the cursor must bound the page's index scan: {plan}"
        );
        assert!(
            !plan.lines().any(|line| line.contains("Filter:") && line.contains("enqueued_at")),
            "a page must not read and discard every row newer than its cursor: {plan}"
        );

        for (sql, types, args, deep, index) in [
            (
                pgqueue::__test_support::JOBS_BY_STATUS_SQL,
                "text, timestamptz, uuid, bigint, text[]",
                "'default', NULL, NULL, 1, ARRAY['failed']",
                "'default', now() - interval '5 hours', '01890a5d-ac96-774b-bcce-b302099a8057', 1, ARRAY['complete']",
                "jobs_dashboard_status_page_idx",
            ),
            (
                pgqueue::__test_support::JOBS_BY_NAME_SQL,
                "text, timestamptz, uuid, bigint, text[], text",
                "'default', NULL, NULL, 1, ARRAY['complete'], 'missing'",
                "'default', now() - interval '5 hours', '01890a5d-ac96-774b-bcce-b302099a8057', 1,
                 ARRAY['complete'], 'common'",
                "jobs_dashboard_name_page_idx",
            ),
        ] {
            let plan = analyzed_plan(&pool, "force_generic_plan", types, sql, args).await;
            assert!(plan.contains(index) && plan.contains("jobs_pkey"), "{plan}");
            assert!(!plan.contains("Rows Removed by Filter") && !plan.contains("Seq Scan on jobs"), "{plan}");
            // Fetch one real row past 18,000 newer entries and count the entire plan's shared buffers.
            let plan = analyzed_plan(&pool, "force_generic_plan", types, sql, deep).await;
            let buffers = plan.lines().find(|line| line.contains("Buffers: shared")).unwrap();
            let pages: usize = buffers
                .split_whitespace()
                .filter_map(|part| part.strip_prefix("hit=").or_else(|| part.strip_prefix("read=")))
                .map(|count| count.parse::<usize>().unwrap())
                .sum();
            assert!(plan.contains(index) && (1..50).contains(&pages), "{plan}");
        }
    }

    // 2. Worker pages seek directly to the cursor on `pgqueue.workers`.
    {
        sqlx::query(
            "INSERT INTO pgqueue.workers (id, queue, started_at, expires_at)
             SELECT uuidv7(), 'default', now() - g * interval '1 second', now() + interval '1 hour'
             FROM generate_series(1, 10000) AS g",
        )
        .execute(&pool)
        .await
        .unwrap();
        sqlx::raw_sql("ANALYZE pgqueue.workers").execute(&pool).await.unwrap();
        for (sql, types, args) in [
            (pgqueue::__test_support::WORKERS_PAGE_SQL, "text, timestamptz, uuid, bigint", "50"),
            (
                pgqueue::__test_support::DASHBOARD_WORKERS_PAGE_SQL,
                "text, timestamptz, uuid, integer, bigint",
                "100, 50",
            ),
        ] {
            let args =
                format!("'default', now() - interval '100 seconds', '01890a5d-ac96-774b-bcce-b302099a8057', {args}");
            let plan = analyzed_plan(&pool, "force_generic_plan", types, sql, &args).await;
            assert!(
                plan.lines().any(|line| line.contains("Index Cond:") && line.contains("ROW(started_at, id) >")),
                "{plan}"
            );
        }
    }
}

/// A table of a page or two is cheapest to scan, and a connection's cached plans kept doing so while a burst filled it:
/// only the next `ANALYZE` replaced them. Until then every claim, every batch of finished jobs, every keyed enqueue,
/// every read by a waiter and every step of the walk behind [`Queue::counts`] read the whole table.
#[sqlx::test(migrations = "./migrations")]
async fn test_a_burst_into_an_idle_queue_is_not_scanned_by_plans_cached_before_it(pool: PgPool) {
    async fn finish_batch(connection: &PgPool, queue: &Queue, worker_id: Uuid, ids: &[Uuid]) -> u64 {
        sqlx::query(
            "SELECT * FROM pgqueue.finish_batch($1, array_fill('complete'::text, ARRAY[$2]),
                 array_fill('{}'::text, ARRAY[$2]), array_fill(NULL::text, ARRAY[$2]), array_fill(1, ARRAY[$2]),
                 $3, $4, 'swept', '\"swept\"', 'done', NULL)",
        )
        .bind(ids)
        .bind(i32::try_from(ids.len()).unwrap())
        .bind(worker_id)
        .bind(queue.name())
        .execute(connection)
        .await
        .unwrap()
        .rows_affected()
    }

    // What a waiter reads with until its last second, when it bounds the read some other way (see the wait below).
    async fn job_outcome(connection: &PgPool, queue: &Queue, id: Uuid) -> String {
        sqlx::query_scalar("SELECT status FROM pgqueue.job_outcome($1, $2, true, NULL)")
            .bind(id)
            .bind(queue.name())
            .fetch_one(connection)
            .await
            .unwrap()
    }

    // One connection, so the statements of the idle spell and of the burst share its cached plans.
    let connection = crate::pool_with_max(&pool, 1).await;
    let queue = connect_queue(connection.clone()).await.unwrap();
    let worker_id = Uuid::now_v7();
    // Vacuumed, so the statistics say the table is empty rather than unknown; and kept so for the whole test.
    sqlx::raw_sql("ALTER TABLE pgqueue.jobs SET (autovacuum_enabled = false)").execute(&connection).await.unwrap();
    sqlx::raw_sql("VACUUM ANALYZE pgqueue.jobs").execute(&connection).await.unwrap();

    // PostgreSQL settles on a cached plan, or against one, after five runs.
    for _ in 0..8 {
        assert!(queue.dequeue(10, worker_id).await.unwrap().is_empty());
        assert_eq!(finish_batch(&connection, &queue, worker_id, &[Uuid::now_v7()]).await, 0);
    }
    let waited = queue.enqueue(in_a_batch::job(())).await.unwrap().unwrap();
    for _ in 0..8 {
        queue.enqueue_raw(new_job("held", |job| job.dedupe_key = Some("held".into()))).await.unwrap();
        queue.enqueue_batch([in_a_batch::job(()).dedupe_key("batch")]).await.unwrap();
        assert!(matches!(waited.wait(Some(Duration::from_millis(20))).await, Err(Error::WaitTimeout)));
        assert_eq!(job_outcome(&connection, &queue, waited.id()).await, "queued");
        queue.counts().await.unwrap();
    }
    insert_a_keyed_burst(&connection).await;

    // Only the counts have more than a few dozen rows of their own to read.
    let mut before = rows_read(&connection).await;
    let mut assert_read_under = async |limit: i64, what: &str| {
        let read = rows_read(&connection).await;
        assert!(read - before < limit, "{what} read {} rows", read - before);
        before = read;
    };
    let claimed = queue.dequeue(10, worker_id).await.unwrap().iter().map(|job| job.id).collect::<Vec<_>>();
    assert_eq!(claimed.len(), 10);
    assert_read_under(100, "the claim").await;
    assert_eq!(finish_batch(&connection, &queue, worker_id, &claimed).await, 10);
    assert_read_under(100, "the batch finish").await;
    queue.enqueue_raw(new_job("late", |job| job.dedupe_key = Some("late".into()))).await.unwrap();
    assert_read_under(100, "the keyed enqueue").await;
    queue.enqueue_batch([in_a_batch::job(()).dedupe_key("late-batch")]).await.unwrap();
    assert_read_under(100, "the keyed batch enqueue").await;
    assert!(matches!(waited.wait(Some(Duration::from_millis(20))).await, Err(Error::WaitTimeout)));
    assert_read_under(100, "the end of a wait").await;
    assert_eq!(job_outcome(&connection, &queue, waited.id()).await, "queued");
    assert_read_under(100, "the outcome read").await;
    // This one counts the burst, once.
    assert!(queue.counts().await.unwrap().queued > 4_900);
    assert_read_under(10_000, "the counts").await;
}

/// A worker that finds nothing to claim asks whether ready work is left. Current statistics can promise plenty of it
/// where there is none, and with no order to keep, that question then read the whole table for its first match on
/// every poll of an idle worker.
#[sqlx::test(migrations = "./migrations")]
async fn test_an_empty_poll_does_not_read_a_table_expected_to_hold_ready_work(pool: PgPool) {
    let connection = crate::pool_with_max(&pool, 1).await;
    let queue = Queue::builder("postgres://unused").pool(connection.clone()).priorities(0, 10).connect().await.unwrap();
    let worker_id = Uuid::now_v7();
    queue.write_worker_info(worker_id, json!({}), None, Duration::from_secs(60)).await.unwrap();
    for (backlog, queue_name, priority, days_ahead) in [
        ("another queue's", "other", 0_i16, 0),
        ("a later", "default", 0, 1),
        ("a lower priority", "default", 20, 0),
    ] {
        sqlx::raw_sql("TRUNCATE pgqueue.jobs").execute(&connection).await.unwrap();
        sqlx::query(
            "INSERT INTO pgqueue.jobs (queue, name, status, priority, scheduled_at, enqueued_at, completed_at)
             SELECT 'default', 'done', 'complete', 0, now(), now(), now() FROM generate_series(1, 5000)
             UNION ALL
             SELECT $1, 'waiting', 'queued', $2, now() + make_interval(days => $3), now(), NULL
             FROM generate_series(1, 5000)",
        )
        .bind(queue_name)
        .bind(priority)
        .bind(days_ahead)
        .execute(&connection)
        .await
        .unwrap();
        sqlx::raw_sql("VACUUM ANALYZE pgqueue.jobs").execute(&connection).await.unwrap();

        let before = rows_read(&connection).await;
        assert!(!pgqueue::__test_support::dequeue_worker_probe(&queue, 8, worker_id).await.unwrap(), "{backlog}");
        let read = rows_read(&connection).await - before;
        assert!(read < 100, "an empty poll read {read} rows beside {backlog} backlog");
    }
}

/// The more distinct priorities the queued rows have, the more PostgreSQL charges for the claim's ordered walk. For a
/// queue the statistics missed, it then preferred to read the whole backlog through another index and sort it, on every
/// claim and every probe.
#[sqlx::test(migrations = "./migrations")]
async fn test_a_claim_does_not_sort_a_backlog_the_statistics_miss(pool: PgPool) {
    let insert_jobs = async |queue: &str, count: i32, priorities: i32| {
        sqlx::query(
            "INSERT INTO pgqueue.jobs (queue, name, status, priority, scheduled_at, enqueued_at)
             SELECT $1, 'waiting', 'queued', g % $3, now(), now() FROM generate_series(1, $2) AS g",
        )
        .bind(queue)
        .bind(count)
        .bind(priorities)
        .execute(&pool)
        .await
        .unwrap();
    };
    insert_jobs("other", 20_000, 100).await;
    sqlx::raw_sql("ALTER TABLE pgqueue.jobs SET (autovacuum_enabled = false)").execute(&pool).await.unwrap();
    sqlx::raw_sql("ANALYZE pgqueue.jobs").execute(&pool).await.unwrap();
    insert_jobs("default", 5_000, 1).await;

    let connection = crate::pool_with_max(&pool, 1).await;
    let worker_id = Uuid::now_v7();
    let queue = connect_queue(connection.clone()).await.unwrap();
    queue.write_worker_info(worker_id, json!({}), None, Duration::from_secs(60)).await.unwrap();
    let before = rows_read(&connection).await;
    assert_eq!(queue.dequeue(10, worker_id).await.unwrap().len(), 10);
    let claimed = rows_read(&connection).await;
    assert!(claimed - before < 100, "a claim of 10 read {} rows", claimed - before);

    // One job of this queue is in this handle's range: the first claim takes it and asks what is left once it has
    // committed, and the second finds nothing and asks before it does.
    insert_jobs("default", 1, 2).await;
    let idle = Queue::builder("postgres://unused").pool(connection.clone()).priorities(1, 99).connect().await.unwrap();
    for _ in 0..2 {
        assert!(!pgqueue::__test_support::dequeue_worker_probe(&idle, 10, worker_id).await.unwrap());
    }
    let probed = rows_read(&connection).await;
    assert!(probed - claimed < 100, "two short claims and their probes read {} rows", probed - claimed);
}

// ---------------------------------------------------------------------------
// Input validation tests
// ---------------------------------------------------------------------------

#[sqlx::test(migrations = "./migrations")]
async fn test_enqueue_and_query_operations_reject_invalid_input(pool: PgPool) {
    let db = TestDb::new(pool.clone()).await;

    // 1. Enqueue rejects values that break database arithmetic or violate field bounds.
    {
        let queue = db.another_queue(|b| b.name("q6a-arith")).await;
        let invalid = [
            with_config("zero-max-attempts", |config| config.max_attempts = 0),
            with_config("too-many-max-attempts", |config| config.max_attempts = u32::MAX),
            with_config("zero-timeout", |config| config.timeout = Some(Duration::ZERO)),
            with_config("zero-delay-backoff", |config| config.backoff = JobRetryBackoff::Exponential { max: None }),
            with_config("zero-max-backoff", |config| {
                config.retry_delay = Duration::from_millis(1);
                config.backoff = JobRetryBackoff::Exponential { max: Some(Duration::ZERO) };
            }),
            with_config("huge-delay", |config| config.retry_delay = Duration::MAX),
            new_job("", |_| {}),
            new_job("nul", |job| job.dedupe_key = Some("bad\0key".into())),
            new_job("long-dedupe", |job| job.dedupe_key = Some("x".repeat(256))),
        ];
        for job in invalid {
            assert!(
                matches!(queue.enqueue_raw(job).await, Err(Error::Config(_))),
                "invalid job must fail before reaching PostgreSQL"
            );
        }
        assert_eq!(queue.counts().await.unwrap().queued, 0);
    }

    // 2. Transactional enqueue rejects bad input before reaching SQL, leaving the caller transaction usable.
    {
        let queue = db.another_queue(|b| b.name("q6a-tx")).await;
        let horizon = Timestamp::now() + SignedDuration::from_hours(24 * 365 * 200);
        let below_postgres_floor = "-004713-11-23T23:59:59.999999999Z".parse::<Timestamp>().unwrap();

        for (label, job) in [
            (
                "payload",
                new_job("nul_payload", |job| {
                    job.payload = json!({ "note": "bad\0value" });
                }),
            ),
            (
                "meta",
                new_job("nul_meta", |job| {
                    job.meta = json!({ "trace": "bad\0value" });
                }),
            ),
            (
                "scheduled_at",
                new_job("far_future", |job| {
                    job.scheduled_at = Some(horizon);
                }),
            ),
            (
                "scheduled_at_before_postgres_floor",
                new_job("far_past", |job| {
                    job.scheduled_at = Some(below_postgres_floor);
                }),
            ),
        ] {
            let mut transaction = pool.begin().await.unwrap();
            sqlx::query("CREATE TEMPORARY TABLE repro_unit_of_work (n int) ON COMMIT DROP")
                .execute(&mut *transaction)
                .await
                .unwrap();

            let error = queue
                .enqueue_raw_in(&mut transaction, job)
                .await
                .expect_err(&format!("{label} must be refused before it reaches SQL"));
            assert!(matches!(error, Error::Config(_)), "{label}: {error:?}");

            // The temporary table is created in this transaction immediately above.
            sqlx::query(concat!("INSERT INTO repro_", "unit_of_work VALUES (1)"))
                .execute(&mut *transaction)
                .await
                .unwrap_or_else(|error| panic!("{label} aborted the caller's transaction: {error}"));
            transaction.commit().await.unwrap();
        }

        // And the same input is refused on the non-transactional path.
        for job in [
            new_job("nul_payload", |job| {
                job.payload = json!(["ok", "bad\0"]);
            }),
            new_job("far_future", |job| {
                job.scheduled_at = Some(horizon);
            }),
            new_job("far_past", |job| {
                job.scheduled_at = Some(below_postgres_floor);
            }),
        ] {
            assert!(matches!(queue.enqueue_raw(job).await.unwrap_err(), Error::Config(_)));
        }
        assert_eq!(
            sqlx::query_scalar::<_, i64>("SELECT count(*) FROM pgqueue.jobs WHERE queue = $1")
                .bind(queue.name())
                .fetch_one(&pool)
                .await
                .unwrap(),
            0
        );
    }

    // 3. Enqueue and finalization accept 127-deep JSON and refuse 128+ levels before writing.
    {
        let queue = db.another_queue(|b| b.name("q6a-depth")).await;
        let deepest = crate::nested_json(127);
        let id = queue
            .enqueue_raw(new_job("deep-ok", |job| {
                job.payload = deepest.clone();
                job.meta = deepest.clone();
            }))
            .await
            .unwrap()
            .unwrap();
        let row = queue.fetch_job(id).await.unwrap().unwrap();
        assert_eq!(row.payload, deepest, "the deepest legal payload must survive");
        assert_eq!(row.meta, deepest);
        let claimed = leased_consumer(&queue, Uuid::now_v7()).await.dequeue(10).await.unwrap();
        assert_eq!(claimed.len(), 1);

        for (field, customize) in [
            (
                "job payload",
                Box::new(|job: &mut pgqueue::JobRequest| job.payload = crate::nested_json(128))
                    as Box<dyn FnOnce(&mut pgqueue::JobRequest)>,
            ),
            ("job meta", Box::new(|job: &mut pgqueue::JobRequest| job.meta = crate::nested_json(200))),
        ] {
            let refused = queue.enqueue_raw(new_job("too-deep", customize)).await.unwrap_err();
            assert!(
                matches!(&refused, Error::Config(message)
                    if *message == format!("{field} must not nest deeper than 127 levels")),
                "{field}: {refused:?}"
            );
        }
        assert_eq!(
            sqlx::query_scalar::<_, i64>("SELECT count(*) FROM pgqueue.jobs WHERE queue = $1 AND name = 'too-deep'")
                .bind(queue.name())
                .fetch_one(&pool)
                .await
                .unwrap(),
            0,
            "a payload that can never be decoded must not reach the table"
        );

        let attempt = claimed.into_iter().next().unwrap();
        let refused = attempt.finish(JobStatus::Complete, Some(crate::nested_json(128)), None).await.unwrap_err();
        assert!(
            matches!(&refused, Error::Config(message)
                if message == "job result must not nest deeper than 127 levels"),
            "{refused:?}"
        );
        assert!(attempt.finish(JobStatus::Complete, Some(crate::nested_json(127)), None).await.unwrap());
        assert_eq!(queue.fetch_job(id).await.unwrap().unwrap().result, Some(crate::nested_json(127)));
    }

    // 4. Missing-job operations and out-of-range limits return their documented results.
    {
        let queue = db.another_queue(|b| b.name("q6a-missing")).await;
        assert!(queue.fetch_job(Uuid::now_v7()).await.unwrap().is_none());
        assert!(!queue.abort_job(Uuid::now_v7(), "x").await.unwrap());
        assert!(!queue.retry_job(Uuid::now_v7(), "x").await.unwrap());
        assert!(matches!(queue.dequeue(0, Uuid::now_v7()).await, Err(Error::Config(_))));
        assert!(matches!(
            queue.jobs_page(JobFilter { limit: Some(-1), ..JobFilter::default() }).await,
            Err(Error::Config(_))
        ));
        assert!(matches!(
            queue.jobs_page(JobFilter { limit: Some(1001), ..JobFilter::default() }).await,
            Err(Error::Config(_))
        ));
    }

    // 5. `jobs_page` refuses a NUL name filter.
    {
        let queue = db.another_queue(|b| b.name("q6a-nul-filter")).await;
        let error =
            queue.jobs_page(JobFilter { name: Some("bad\0name".into()), ..JobFilter::default() }).await.unwrap_err();
        assert!(
            matches!(&error, Error::Config(message) if message == "job name filter must not contain NUL"),
            "{error:?}"
        );
    }

    // 6. `jobs_page` refuses a cursor below PostgreSQL's supported timestamp floor.
    {
        let queue = db.another_queue(|b| b.name("q6a-cursor-floor")).await;
        let cursor = JobCursor { enqueued_at: "-009990-01-01T00:00:00Z".parse().unwrap(), id: Uuid::now_v7() };
        let error = queue.jobs_page(JobFilter { before: Some(cursor), ..JobFilter::default() }).await.unwrap_err();
        assert!(
            matches!(&error, Error::Config(message)
                if message.contains("below PostgreSQL's supported timestamp range")),
            "{error:?}"
        );
    }

    // 7. `purge_queued_jobs` refuses a NUL name filter and leaves queued jobs intact.
    {
        let queue = db.another_queue(|b| b.name("q6a-purge-nul")).await;
        let queued = queue.enqueue_raw(new_job("bad", |_| {})).await.unwrap().unwrap();
        let error = queue.purge_queued_jobs(Some("bad\0name"), 10).await.unwrap_err();
        assert!(
            matches!(&error, Error::Config(message) if message == "job name filter must not contain NUL"),
            "{error:?}"
        );
        assert!(queue.fetch_job(queued).await.unwrap().is_some());
    }
}

#[sqlx::test(migrations = "./migrations")]
async fn test_consumer_operator_and_starved_pool_paths_reject_invalid_input(pool: PgPool) {
    let db = TestDb::new(pool.clone()).await;

    // 1. `Consumer::heartbeat` refuses JSON nested past 127 levels and accepts 127 levels.
    {
        let queue = db.another_queue(|b| b.name("q6b-hb-depth")).await;
        let worker_id = Uuid::now_v7();
        let consumer = queue.consumer(worker_id);

        for (field, stats, metadata) in [
            ("worker stats", crate::nested_json(128), None),
            ("worker metadata", json!({}), Some(crate::nested_json(200))),
        ] {
            let refused = consumer.heartbeat(stats, metadata, Duration::from_secs(30)).await.unwrap_err();
            assert!(
                matches!(&refused, Error::Config(message)
                    if *message == format!("{field} must not nest deeper than 127 levels")),
                "{field}: {refused:?}"
            );
        }
        assert_eq!(
            sqlx::query_scalar::<_, i64>("SELECT count(*) FROM pgqueue.workers WHERE id = $1")
                .bind(worker_id)
                .fetch_one(&pool)
                .await
                .unwrap(),
            0,
            "a lease that can never be decoded must not reach the table"
        );

        let deepest = crate::nested_json(127);
        consumer.heartbeat(deepest.clone(), Some(deepest.clone()), Duration::from_secs(30)).await.unwrap();
        let workers = list_workers(&queue).await;
        let worker = workers.iter().find(|worker| worker.id == worker_id).expect("the accepted lease is listed");
        assert_eq!(worker.stats, deepest);
        assert_eq!(worker.metadata, Some(deepest));
    }

    // 2. `Consumer::heartbeat` refuses NUL bytes in lease stats and metadata.
    {
        let queue = db.another_queue(|b| b.name("q6b-hb-nul")).await;
        let worker_id = Uuid::now_v7();
        let consumer = queue.consumer(worker_id);

        for (field, stats, metadata) in [
            ("worker stats", json!({"queue": "bu\0sy"}), None),
            ("worker metadata", json!({}), Some(json!({"host": ["a\0b"]}))),
        ] {
            let refused = consumer.heartbeat(stats, metadata, Duration::from_secs(30)).await.unwrap_err();
            assert!(
                matches!(&refused, Error::Config(message)
                    if *message == format!("{field} must not contain NUL")),
                "{field}: {refused:?}"
            );
        }
        assert_eq!(
            sqlx::query_scalar::<_, i64>("SELECT count(*) FROM pgqueue.workers WHERE id = $1")
                .bind(worker_id)
                .fetch_one(&pool)
                .await
                .unwrap(),
            0,
            "an unstorable lease must not reach the table"
        );

        consumer
            .heartbeat(json!({"queue": "busy"}), Some(json!({"host": ["ab"]})), Duration::from_secs(30))
            .await
            .unwrap();
        let workers = list_workers(&queue).await;
        let worker = workers.iter().find(|worker| worker.id == worker_id).expect("the accepted lease is listed");
        assert_eq!(worker.stats, json!({"queue": "busy"}));
        assert_eq!(worker.metadata, Some(json!({"host": ["ab"]})));
    }

    // 3. `Consumer::heartbeat` refuses a zero lease TTL.
    {
        let queue = db.another_queue(|b| b.name("q6b-hb-zero-ttl")).await;
        queue.enqueue_raw(new_job("zero-ttl", |_| {})).await.unwrap();
        let worker_id = Uuid::now_v7();
        let consumer = queue.consumer(worker_id);

        let error =
            consumer.heartbeat(json!({}), None, Duration::ZERO).await.expect_err("a zero TTL must not be accepted");
        match error {
            Error::Config(message) => {
                assert!(message.contains("must be greater than zero"), "{message}");
            }
            other => panic!("a zero lease TTL must be a config error: {other}"),
        }
        assert_eq!(
            sqlx::query_scalar::<_, i64>("SELECT count(*) FROM pgqueue.workers WHERE id = $1")
                .bind(worker_id)
                .fetch_one(&pool)
                .await
                .unwrap(),
            0,
            "the refused heartbeat must not have written a lease"
        );

        consumer.heartbeat(json!({}), None, Duration::from_secs(30)).await.unwrap();
        assert_eq!(consumer.dequeue(10).await.unwrap().len(), 1);
    }

    // 4. `Attempt::finish` and `Attempt::retry` refuse NUL bytes without spending the attempt.
    {
        let queue = db.another_queue(|b| b.name("q6b-attempt-nul")).await;
        let id = queue
            .enqueue_raw(with_config("nul-finalization", |config| {
                config.max_attempts = 2;
            }))
            .await
            .unwrap()
            .unwrap();
        let attempt =
            leased_consumer(&queue, Uuid::now_v7()).await.dequeue(1).await.unwrap().into_iter().next().unwrap();

        for (field, result, error) in [
            ("job result", Some(json!({"log": ["do\0ne"]})), None),
            ("job error", None, Some("fai\0led")),
        ] {
            let refused = attempt.finish(JobStatus::Failed, result, error).await.unwrap_err();
            assert!(
                matches!(&refused, Error::Config(message)
                    if *message == format!("{field} must not contain NUL")),
                "{refused:?}"
            );
        }
        let refused = attempt.retry("fai\0led").await.unwrap_err();
        assert!(
            matches!(&refused, Error::Config(message) if message == "job error must not contain NUL"),
            "{refused:?}"
        );

        assert!(attempt.retry("failed").await.unwrap());
        assert_eq!(queue.fetch_job(id).await.unwrap().unwrap().status, JobStatus::Queued);
    }

    // 5. Worker requeue paths refuse NUL reasons and jobs belonging to another queue.
    {
        let queue = db.another_queue(|b| b.name("q6b-requeue")).await;
        let other = db.another_queue(|b| b.name("q6b-requeue-other")).await;
        queue
            .enqueue_raw(with_config("nul-requeue", |config| {
                config.max_attempts = 3;
            }))
            .await
            .unwrap()
            .unwrap();
        let attempt = queue.dequeue(1, Uuid::now_v7()).await.unwrap().remove(0);

        let refused = queue.requeue_shutdown(&attempt, "cancel\0led").await.unwrap_err();
        assert!(
            matches!(&refused, Error::Config(message) if message == "job error must not contain NUL"),
            "{refused:?}"
        );

        for refused in [
            other.retry_swept(&attempt).await.unwrap_err(),
            other.requeue_shutdown(&attempt, "cancelled").await.unwrap_err(),
            other.requeue_unhandled(&attempt).await.unwrap_err(),
        ] {
            assert!(matches!(&refused, Error::Config(message) if message.contains("belongs to queue")), "{refused:?}");
        }

        assert!(queue.requeue_shutdown(&attempt, "cancelled").await.unwrap());
        let row = queue.fetch_job(attempt.id).await.unwrap().unwrap();
        assert_eq!(row.status, JobStatus::Queued);
        assert_eq!(row.error.as_deref(), Some("cancelled"));
    }

    // 6. Public operator abort and manual retry refuse NUL reasons without modifying the row.
    {
        let queue = db.another_queue(|b| b.name("q6b-op-nul")).await;
        let queued = queue.enqueue_raw(new_job("nul-abort", |_| {})).await.unwrap().job_id();
        let refused = queue.abort_job(queued, "sto\0p").await.unwrap_err();
        assert!(
            matches!(&refused, Error::Config(message) if message == "job error must not contain NUL"),
            "{refused:?}"
        );
        let row = queue.fetch_job(queued).await.unwrap().unwrap();
        assert_eq!(row.status, JobStatus::Queued, "a refused abort must not have aborted");

        let attempt = queue.dequeue(1, Uuid::now_v7()).await.unwrap().remove(0);
        assert!(queue.finish(&attempt, JobStatus::Failed, None, Some("failed: boom")).await.unwrap());
        let refused = queue.retry_job_occurrence(attempt.id, "re\0try").await.unwrap_err();
        assert!(
            matches!(&refused, Error::Config(message) if message == "job error must not contain NUL"),
            "{refused:?}"
        );
        let source = queue.fetch_job(attempt.id).await.unwrap().unwrap();
        assert_eq!(source.retried_at, None, "a refused retry must not consume the row's one retry");

        assert!(queue.retry_job_occurrence(attempt.id, "retry").await.unwrap().is_some());
    }

    // 7. Invalid enqueue input (keyed or keyless) is rejected before taking a pooled connection.
    {
        let starved = PgPoolOptions::new()
            .max_connections(1)
            .acquire_timeout(Duration::from_secs(5))
            .connect_with(pool.connect_options().as_ref().clone())
            .await
            .unwrap();
        let starved_db = TestDb::with(starved.clone(), |b| b.name("q6b-starved")).await;
        let held = starved.acquire().await.unwrap();

        for dedupe_key in [None, Some("held-key".to_string())] {
            let keyed = dedupe_key.is_some();
            let error = starved_db
                .queue
                .enqueue_raw(new_job("bad\0name", |job| job.dedupe_key = dedupe_key))
                .await
                .expect_err("a NUL in a job name is never valid");
            match error {
                Error::Config(message) => {
                    assert!(message.contains("must not contain NUL"), "{message}");
                }
                other => panic!("invalid input with dedupe_key={keyed} reported as {other}"),
            }
        }
        drop(held);
        drop(starved_db);
        starved.close().await;
    }
}

// ---------------------------------------------------------------------------
// Enqueue & deduplication tests
// ---------------------------------------------------------------------------

#[sqlx::test(migrations = "./migrations")]
async fn test_enqueue_and_transactional_dedupe_preserve_field_and_snapshot_semantics(pool: PgPool) {
    let db = TestDb::new(pool.clone()).await;

    // 1. Enqueue round-trips all fields faithfully.
    {
        let result = db
            .queue
            .enqueue_raw(new_job("send_email", |job| {
                job.payload = json!({"to": "a@b.c"});
                job.meta = json!({"trace": "xyz"});
                job.config.priority = -3;
                job.config.max_attempts = 5;
                job.config.timeout = Some(Duration::from_secs(30));
                job.config.retry_delay = Duration::from_millis(250);
                job.config.backoff = JobRetryBackoff::Exponential { max: Some(Duration::from_secs(60)) };
                job.config.retention = JobRetention::For(Duration::from_secs(3600));
            }))
            .await
            .unwrap();
        assert!(result.is_enqueued());
        let id = result.job_id();

        let row = db.queue.fetch_job(id).await.unwrap().expect("job exists");
        assert_eq!(row.id, id);
        assert_eq!(row.queue, "default");
        assert_eq!(row.name, "send_email");
        assert_eq!(row.payload, json!({"to": "a@b.c"}));
        assert_eq!(row.meta, json!({"trace": "xyz"}));
        assert_eq!(row.status, JobStatus::Queued);
        assert_eq!(row.priority, -3);
        assert_eq!(row.attempts, 0);
        assert_eq!(row.max_attempts, 5);
        assert_eq!(row.timeout(), Some(Duration::from_secs(30)));
        assert_eq!(row.retry_delay_ms, 250);
        assert_eq!(row.backoff, JobRetryBackoff::Exponential { max: Some(Duration::from_secs(60)) });
        assert_eq!(row.retention(), JobRetention::For(Duration::from_secs(3600)));
        assert!(row.is_retryable());
        assert!(row.started_at.is_none());
        assert!(row.completed_at.is_none());
        assert!(row.result.is_none());
        assert!(row.error.is_none());
        assert!(row.worker_id.is_none());
        assert!(row.dedupe_key.is_none());
    }

    // 2. `enqueue_raw_in` obeys the caller transaction's commit and rollback.
    {
        let queue = db.another_queue(|b| b.name("q7a-tx")).await;
        let mut committed = pool.begin().await.unwrap();
        let first = queue.enqueue_raw_in(&mut committed, new_job("committed-a", |_| {})).await.unwrap().into_job_id();
        let second = queue.enqueue_raw_in(&mut committed, new_job("committed-b", |_| {})).await.unwrap().into_job_id();
        assert!(queue.fetch_job(first).await.unwrap().is_none());
        assert!(queue.fetch_job(second).await.unwrap().is_none());
        committed.commit().await.unwrap();
        assert!(queue.fetch_job(first).await.unwrap().is_some());
        assert!(queue.fetch_job(second).await.unwrap().is_some());

        let mut rolled_back = pool.begin().await.unwrap();
        let discarded =
            queue.enqueue_raw_in(&mut rolled_back, new_job("discarded", |_| {})).await.unwrap().into_job_id();
        rolled_back.rollback().await.unwrap();
        assert!(queue.fetch_job(discarded).await.unwrap().is_none());
    }

    // 3. Transactional dedupe does not lock the existing live job row.
    {
        let queue = db.another_queue(|b| b.name("q7a-no-lock")).await;
        let dedupe_job = || new_job("deduplicated", |job| job.dedupe_key = Some("transactional-dedupe".into()));
        let id = queue.enqueue_raw(dedupe_job()).await.unwrap().unwrap();
        let active = queue.dequeue(1, Uuid::now_v7()).await.unwrap().remove(0);

        let mut transaction = pool.begin().await.unwrap();
        let result = queue.enqueue_raw_in(&mut transaction, dedupe_job()).await.unwrap();
        assert_eq!(result.job_id(), id);
        assert!(matches!(result, EnqueueResult::Deduplicated(existing) if existing == id));

        let finish_queue = queue.clone();
        let finishing =
            tokio::spawn(
                async move { finish_queue.finish(&active, JobStatus::Complete, Some(json!("done")), None).await },
            );
        assert!(
            tokio::time::timeout(Duration::from_secs(1), finishing)
                .await
                .expect("dedupe read held a row lock until caller commit")
                .unwrap()
                .unwrap()
        );
        transaction.rollback().await.unwrap();
        assert_eq!(queue.fetch_job(id).await.unwrap().unwrap().status, JobStatus::Complete);
    }

    // 4. `enqueue_raw_in` under REPEATABLE READ returns 40001 for an invisible dedupe owner.
    {
        let queue = db.another_queue(|b| b.name("q7a-serial")).await;
        let dedupe_job = || new_job("snapshot-dedupe", |job| job.dedupe_key = Some("snapshot-dedupe".into()));
        let mut transaction = pool.begin().await.unwrap();
        sqlx::query("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ").execute(&mut *transaction).await.unwrap();
        sqlx::query_scalar::<_, i32>(r#"SELECT 1"#).fetch_one(&mut *transaction).await.unwrap();

        queue.enqueue_raw(dedupe_job()).await.unwrap();
        let error = queue.enqueue_raw_in(&mut transaction, dedupe_job()).await.unwrap_err();
        match error {
            Error::Db(sqlx::Error::Database(error)) => {
                assert_eq!(error.code().as_deref(), Some("40001"));
            }
            other => panic!("expected PostgreSQL serialization failure, got {other}"),
        }
        transaction.rollback().await.unwrap();

        // One that finishes after the snapshot still counts as live, so nothing is published.
        let holder = queue.dequeue(1, Uuid::now_v7()).await.unwrap().remove(0);
        let mut transaction = pool.begin().await.unwrap();
        sqlx::query("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ").execute(&mut *transaction).await.unwrap();
        sqlx::query_scalar::<_, i32>(r#"SELECT 1"#).fetch_one(&mut *transaction).await.unwrap();
        assert!(queue.finish(&holder, JobStatus::Complete, None, None).await.unwrap());
        let result = queue.enqueue_raw_in(&mut transaction, dedupe_job()).await.unwrap();
        assert!(matches!(result, EnqueueResult::Deduplicated(existing) if existing == holder.id));
        transaction.commit().await.unwrap();
        assert_eq!(queue.counts().await.unwrap().queued, 0);
    }

    // 5. Enqueue rounds nonzero fractional milliseconds up.
    {
        let queue = db.another_queue(|b| b.name("q7a-round")).await;
        let id = queue
            .enqueue_raw(new_job("precise", |job| {
                job.config.timeout = Some(Duration::from_micros(500));
                job.config.retry_delay = Duration::from_nanos(1);
                job.config.retention = JobRetention::For(Duration::from_micros(1_500));
                job.config.backoff = JobRetryBackoff::Exponential { max: Some(Duration::from_micros(500)) };
            }))
            .await
            .unwrap()
            .unwrap();

        let row = queue.fetch_job(id).await.unwrap().unwrap();
        assert_eq!(row.timeout_ms, Some(1));
        assert_eq!(row.retry_delay_ms, 1);
        assert_eq!(row.result_ttl_ms, Some(2));
        assert_eq!(row.backoff, JobRetryBackoff::Exponential { max: Some(Duration::from_millis(1)) });
    }

    // 6. `enqueue_raw_in` deduplicates a burst against the uncommitted row of its own transaction.
    {
        let queue = db.another_queue(|b| b.name("q7a-uncommitted")).await;
        let mut transaction = pool.begin().await.unwrap();

        let mut ids = Vec::new();
        for index in 0..5 {
            let result = queue
                .enqueue_raw_in(&mut transaction, new_job("burst", |job| job.dedupe_key = Some("singleton".into())))
                .await
                .unwrap();
            assert_eq!(result.is_enqueued(), index == 0, "only the first insert of the burst may create a row");
            ids.push(result.into_job_id());
        }
        assert!(ids.windows(2).all(|pair| pair[0] == pair[1]), "the burst must collapse onto one job id: {ids:?}");

        transaction.commit().await.unwrap();
        assert_eq!(
            sqlx::query_scalar::<_, i64>(
                "SELECT count(*) FROM pgqueue.jobs WHERE queue = $1 AND dedupe_key = 'singleton'",
            )
            .bind(queue.name())
            .fetch_one(&pool)
            .await
            .unwrap(),
            1
        );
    }
}

#[sqlx::test(migrations = "./migrations")]
async fn test_dedupe_keys_reuse_after_completion_and_backoff_decodes_safely(pool: PgPool) {
    let db = TestDb::new(pool.clone()).await;

    // 1. Dedupe key deduplicates live jobs and creates new occurrences once terminal.
    {
        let queue = db.another_queue(|b| b.name("q7b-lifecycle")).await;
        let id = queue
            .enqueue_raw(new_job("cron_job", |job| {
                job.dedupe_key = Some("cron:cron_job".into());
            }))
            .await
            .unwrap()
            .expect("first enqueue");
        let t0 = queue.fetch_job(id).await.unwrap().unwrap().scheduled_at;
        let enqueue_at = |at| {
            new_job("cron_job", move |job| {
                job.dedupe_key = Some("cron:cron_job".into());
                job.scheduled_at = Some(at);
            })
        };
        assert!(queue.enqueue_raw(enqueue_at(t0 + SignedDuration::from_secs(5))).await.unwrap().is_none());

        let worker = Uuid::now_v7();
        let jobs = queue.dequeue(1, worker).await.unwrap();
        assert_eq!(jobs.len(), 1);
        queue.finish(&jobs[0], JobStatus::Complete, None, None).await.unwrap();

        let second = queue
            .enqueue_raw(enqueue_at(t0 + SignedDuration::from_secs(1)))
            .await
            .unwrap()
            .expect("enqueue after terminal occurrence");
        assert_ne!(second, id, "each occurrence needs a stable ID");
        assert_eq!(queue.fetch_job(id).await.unwrap().unwrap().status, JobStatus::Complete);
        let row = queue.fetch_job(second).await.unwrap().unwrap();
        assert_eq!(row.status, JobStatus::Queued);
        assert_eq!(row.attempts, 0, "revive resets attempts");
        assert!(row.result.is_none());

        sqlx::query("UPDATE pgqueue.jobs SET scheduled_at = now() WHERE id = $1")
            .bind(second)
            .execute(&pool)
            .await
            .unwrap();
        let jobs = queue.dequeue(1, worker).await.unwrap();
        assert_eq!(jobs.len(), 1, "revived occurrence is due by now");
        queue.finish(&jobs[0], JobStatus::Complete, None, None).await.unwrap();
        let third = queue
            .enqueue_raw(enqueue_at(t0))
            .await
            .unwrap()
            .expect("terminal dedupe key can be reused regardless of schedule");
        assert_ne!(third, id);
        assert_ne!(third, second);
    }

    // 2. 100 concurrent dedupe enqueues accept exactly one live occurrence.
    {
        let queue = db.another_queue(|b| b.name("q7b-concurrent")).await;
        let mut enqueues = tokio::task::JoinSet::new();
        for _ in 0..100 {
            let queue = queue.clone();
            enqueues.spawn(async move {
                queue
                    .enqueue_raw(new_job("singleton", |job| {
                        job.dedupe_key = Some("contended-key".into());
                    }))
                    .await
                    .unwrap()
            });
        }
        let mut accepted = Vec::new();
        while let Some(result) = enqueues.join_next().await {
            if let EnqueueResult::Enqueued(id) = result.unwrap() {
                accepted.push(id);
            }
        }
        assert_eq!(accepted.len(), 1);
        assert_eq!(queue.counts().await.unwrap().queued, 1);
    }

    // 3. Aborted future-scheduled deduplicated jobs can be re-enqueued to run immediately.
    {
        let queue = db.another_queue(|b| b.name("q7b-aborted-future")).await;
        let id = queue
            .enqueue_raw(new_job("report", |job| {
                job.dedupe_key = Some("report:x".into());
                job.scheduled_at = Some(Timestamp::now() + SignedDuration::from_hours(24));
            }))
            .await
            .unwrap()
            .unwrap();
        assert!(queue.abort_job(id, "changed plans").await.unwrap());

        let next = queue
            .enqueue_raw(new_job("report", |job| {
                job.dedupe_key = Some("report:x".into());
            }))
            .await
            .unwrap()
            .expect("dead future-scheduled key must be reusable");
        assert_ne!(next, id);
        assert_eq!(queue.fetch_job(id).await.unwrap().unwrap().status, JobStatus::Aborted);
        let row = queue.fetch_job(next).await.unwrap().unwrap();
        assert_eq!(row.status, JobStatus::Queued);
        assert!(row.scheduled_at <= Timestamp::now() + SignedDuration::from_secs(1));
    }

    // 4. Stored exponential backoff without `max_ms` still decodes and dequeues.
    {
        let queue = db.another_queue(|b| b.name("q7b-backoff-no-max")).await;
        let id = queue.enqueue_raw(new_job("external", |_| {})).await.unwrap().unwrap();
        sqlx::query(r#"UPDATE pgqueue.jobs SET backoff = '{"type":"exponential"}'::jsonb WHERE id = $1"#)
            .bind(id)
            .execute(&pool)
            .await
            .unwrap();

        let row = queue.fetch_job(id).await.unwrap().unwrap();
        assert_eq!(row.backoff, JobRetryBackoff::Exponential { max: None });
        let active = queue.dequeue(1, Uuid::now_v7()).await.unwrap().remove(0);
        assert_eq!(active.id, id);
    }

    // 5. Unreadable backoff warning reports the stored JSON without the jsonb wire-version prefix byte.
    {
        let queue = db.another_queue(|b| b.name("q7b-backoff-warn")).await;
        let handle = queue.enqueue_raw(new_job("unreadable-backoff", |_| {})).await.unwrap();
        sqlx::query("UPDATE pgqueue.jobs SET backoff = $2::jsonb WHERE id = $1")
            .bind(handle.job_id())
            .bind(r#"{"type": "exponential", "max_ms": "nope"}"#)
            .execute(&pool)
            .await
            .unwrap();

        let (recorded, guard) = RecordedEvents::start("backoff");
        let row = queue
            .fetch_job(handle.job_id())
            .await
            .unwrap()
            .expect("the row must decode despite the unreadable strategy");
        drop(guard);

        assert_eq!(row.backoff, JobRetryBackoff::None);
        let reported = recorded.matching("");
        assert_eq!(reported.len(), 1, "the unreadable strategy must be reported exactly once: {reported:?}");
        let reported = &reported[0];
        assert!(
            reported.starts_with('{') && !reported.contains('\u{1}'),
            "the warning must name the stored JSON, not the jsonb wire bytes: {reported:?}"
        );
        assert!(
            reported.contains(r#""max_ms": "nope""#),
            "the warning must name the value that could not be read: {reported:?}"
        );
    }
}

#[pgqueue::job]
async fn contends_for_a_key(_: ()) {}

/// A call that waits for a dedupe key leaves PostgreSQL's queue for the key now and then, so that it can be dropped at
/// any time. When it always came back for the same short while, transactions that held the key in turn kept it from
/// the call for good.
#[sqlx::test(migrations = "./migrations")]
async fn test_a_call_gets_its_turn_on_a_dedupe_key_that_others_keep_locked(pool: PgPool) {
    let db = TestDb::new(crate::pool_with_max(&pool, 5).await).await;
    pgqueue::__test_support::set_lock_timeouts(&db.queue, Duration::from_secs(2), Duration::from_millis(50));
    let job = || contends_for_a_key::job(()).dedupe_key("busy");
    let mut holders = tokio::task::JoinSet::new();
    for _ in 0..3 {
        let queue = db.queue.clone();
        holders.spawn(async move {
            loop {
                let mut transaction = queue.pool().begin().await.unwrap();
                queue.enqueue_in(&mut transaction, job()).await.unwrap();
                tokio::time::sleep(Duration::from_millis(60)).await;
                transaction.rollback().await.unwrap();
            }
        });
    }
    wait_until(Duration::from_secs(10), Duration::from_millis(5), "nobody waits for the key", || async {
        crate::lock_waiters(&pool, None).await == 2
    })
    .await;

    let single = tokio::time::timeout(Duration::from_secs(10), db.queue.enqueue(job())).await;
    assert!(single.expect("the key never came round to the call").unwrap().is_enqueued());
    let batch = tokio::time::timeout(Duration::from_secs(10), db.queue.enqueue_batch([job()])).await;
    assert!(batch.expect("the key never came round to the batch").unwrap()[0].is_deduplicated());
}

/// Out-of-band SQL writers that bypass the enqueue advisory lock can claim a dedupe key between the guarded visibility
/// read and the insert (and even delete it before the collision re-read). Each subcase installs a distinct gate
/// trigger; the statement-level conflict gate runs last.
#[sqlx::test(migrations = "./migrations")]
async fn test_enqueue_handles_out_of_band_dedupe_collisions_and_races(pool: PgPool) {
    let control_pool = crate::pool_with_max(&pool, 4).await;
    let caller_pool = crate::pool_with_max(&pool, 2).await;
    let control = TestDb::new(control_pool.clone()).await;
    let caller_db = TestDb::new(caller_pool.clone()).await;

    // 1. Transactional `enqueue_raw_in` deduplicates against an out-of-band owner committed mid-call.
    {
        const INSERT_GATE: i32 = 20_571;
        let queue = caller_db.another_queue(|b| b.name("q7c-tx-oob")).await;
        install_statement_gate(
            control.queue.pool(),
            "wait_at_tx_oob_insert",
            INSERT_GATE,
            "INSERT",
            "NEW.name = 'gated-tx-oob'",
        )
        .await;
        let gate = hold_gate(control.queue.pool(), INSERT_GATE, &control.database).await;

        let queue_for_caller = queue.clone();
        let pool_for_caller = caller_pool.clone();
        let enqueue = tokio::spawn(async move {
            let mut caller = pool_for_caller.begin().await.unwrap();
            let result = queue_for_caller
                .enqueue_raw_in(
                    &mut caller,
                    new_job("gated-tx-oob", |job| {
                        job.dedupe_key = Some("snapshot:key".into());
                    }),
                )
                .await;
            caller.rollback().await.unwrap();
            result
        });
        wait_for_lock_waiter(&control, "%pgqueue.enqueue_keyed(%", "transactional enqueue did not reach its insert")
            .await;

        let owner = sqlx::query_scalar::<_, Uuid>(
            r#"INSERT INTO pgqueue.jobs (queue, name, payload, dedupe_key, status, max_attempts)
               VALUES ($1, 'out-of-band', 'null'::jsonb, 'snapshot:key', 'queued', 1)
               RETURNING id"#,
        )
        .bind(queue.name())
        .fetch_one(control.queue.pool())
        .await
        .unwrap();
        gate.rollback().await.unwrap();

        let result = enqueue.await.unwrap().expect("a dedupe collision is not an error");
        assert!(result.is_deduplicated(), "the key was already taken");
        assert_eq!(result.into_job_id(), owner, "the collision must name the live holder of the key");
    }

    // 2. Non-transactional `enqueue_raw` deduplicates against a holder committed by an unlocked writer.
    {
        const UNLOCKED_GATE: i32 = 4343;
        let queue = caller_db.another_queue(|b| b.name("q7c-unlocked")).await;
        install_statement_gate(
            control.queue.pool(),
            "enqueue_conflict_gate",
            UNLOCKED_GATE,
            "INSERT",
            "NEW.name = 'gated-unlocked'",
        )
        .await;
        let gate = hold_gate(control.queue.pool(), UNLOCKED_GATE, &control.database).await;

        let queue_for_caller = queue.clone();
        let enqueue = tokio::spawn(async move {
            queue_for_caller
                .enqueue_raw(new_job("gated-unlocked", |job| job.dedupe_key = Some("contended-key".into())))
                .await
        });
        wait_for_lock_waiter(&control, "%pgqueue.enqueue_keyed(%", "the enqueue never reached its insert").await;

        let owner: Uuid = sqlx::query_scalar(
            "INSERT INTO pgqueue.jobs (queue, name, dedupe_key) VALUES ($1, 'outsider', $2)
             RETURNING id",
        )
        .bind(queue.name())
        .bind("contended-key")
        .fetch_one(control.queue.pool())
        .await
        .expect("outside writer takes the dedupe key");
        gate.rollback().await.unwrap();

        let result = enqueue.await.unwrap().expect("a collision is not an error");
        assert!(result.is_deduplicated(), "the key was taken, so nothing should have been enqueued");
        assert_eq!(result.job_id(), owner, "the collision must name the job that holds the key");
        assert_eq!(
            sqlx::query_scalar::<_, i64>("SELECT count(*) FROM pgqueue.jobs WHERE queue = $1 AND dedupe_key = $2")
                .bind(queue.name())
                .bind("contended-key")
                .fetch_one(control.queue.pool())
                .await
                .unwrap(),
            1,
            "the dedupe key still admits exactly one live job"
        );
    }

    // 3. A vanished out-of-band dedupe owner is reported as retryable `Error::DedupeRace` (runs last because
    //    `install_conflicted_insert_gate` is statement-level on `pgqueue.jobs`).
    {
        const INSERT_GATE: i32 = 20_572;
        const CONFLICT_GATE: i32 = 20_573;
        let queue = caller_db.another_queue(|b| b.name("q7c-vanished")).await;
        install_statement_gate(
            control.queue.pool(),
            "wait_at_vanished_insert",
            INSERT_GATE,
            "INSERT",
            "NEW.name = 'gated-vanished'",
        )
        .await;
        crate::install_conflicted_insert_gate(control.queue.pool(), "wait_at_conflict", CONFLICT_GATE).await;
        let insert_gate = hold_gate(control.queue.pool(), INSERT_GATE, &control.database).await;
        let conflict_gate = hold_gate(control.queue.pool(), CONFLICT_GATE, &control.database).await;

        let queue_for_caller = queue.clone();
        let enqueue = tokio::spawn(async move {
            queue_for_caller
                .enqueue_raw(new_job("gated-vanished", |job| {
                    job.dedupe_key = Some("vanishing:key".into());
                }))
                .await
        });
        wait_for_lock_waiter(&control, "%pgqueue.enqueue_keyed(%", "enqueue did not reach its insert").await;

        let owner = sqlx::query_scalar::<_, Uuid>(
            r#"INSERT INTO pgqueue.jobs (queue, name, payload, dedupe_key, status, max_attempts)
               VALUES ($1, 'out-of-band', 'null'::jsonb, 'vanishing:key', 'queued', 1)
               RETURNING id"#,
        )
        .bind(queue.name())
        .fetch_one(control.queue.pool())
        .await
        .unwrap();
        insert_gate.rollback().await.unwrap();
        crate::wait_for_advisory_waiter(
            control.queue.pool(),
            CONFLICT_GATE,
            "conflicted enqueue did not reach its collision re-read",
        )
        .await;
        sqlx::query("DELETE FROM pgqueue.jobs WHERE id = $1").bind(owner).execute(control.queue.pool()).await.unwrap();
        conflict_gate.rollback().await.unwrap();

        let error = enqueue.await.unwrap().unwrap_err();
        assert!(
            matches!(&error, Error::DedupeRace(message) if message.contains("released again")),
            "a transient dedupe race must not look like invalid input: {error:?}"
        );

        let retried = queue
            .enqueue_raw(new_job("gated-vanished", |job| {
                job.dedupe_key = Some("vanishing:key".into());
            }))
            .await
            .unwrap();
        assert!(retried.is_enqueued(), "retrying the raced enqueue must succeed");
    }

    drop(caller_db);
    drop(control);
    caller_pool.close().await;
    control_pool.close().await;
}

// ---------------------------------------------------------------------------
// Dequeue tests
// ---------------------------------------------------------------------------

#[sqlx::test(migrations = "./migrations")]
async fn test_dequeue_orders_filters_and_claims_disjointly_under_contention(pool: PgPool) {
    let db = TestDb::new(pool.clone()).await;

    // 1. Dequeue orders by priority first, then earliest `scheduled_at`.
    {
        let queue = db.another_queue(|b| b.name("q8a-order")).await;
        for priority in [1i16, -1, 0] {
            queue.enqueue_raw(with_config("prio", |c| c.priority = priority)).await.unwrap().unwrap();
        }
        let jobs = queue.dequeue(10, Uuid::now_v7()).await.unwrap();
        let got: Vec<i16> = jobs.iter().map(|j| j.priority).collect();
        assert_eq!(got, vec![-1, 0, 1]);

        let mut due = Vec::new();
        for seconds_overdue in [10, 20, 30] {
            let job = new_job("due", |job| {
                job.scheduled_at = Some(Timestamp::now() - SignedDuration::from_secs(seconds_overdue));
            });
            due.push(queue.enqueue_raw(job).await.unwrap().unwrap());
        }
        due.reverse();
        let mut claimed = queue.dequeue(2, Uuid::now_v7()).await.unwrap();
        claimed.extend(queue.dequeue(1, Uuid::now_v7()).await.unwrap());
        assert_eq!(claimed.iter().map(|job| job.id).collect::<Vec<_>>(), due);
    }

    // 2. Dequeue marks rows active and returns empty once drained.
    {
        let queue = db.another_queue(|b| b.name("q8a-active")).await;
        queue.enqueue_raw(new_job("j", |_| {})).await.unwrap();
        let worker = Uuid::now_v7();
        let jobs = queue.dequeue(5, worker).await.unwrap();
        assert_eq!(jobs.len(), 1);
        let row = &jobs[0];
        assert_eq!(row.status, JobStatus::Running);
        assert_eq!(row.attempts, 1);
        assert_eq!(row.worker_id, Some(worker));
        assert!(row.started_at.is_some());
        assert!(row.touched_at.is_some());
        assert!(queue.dequeue(5, worker).await.unwrap().is_empty());
    }

    // 3. Dequeue respects limit, future schedule, and priority range.
    {
        let queue = db.another_queue(|b| b.name("q8a-filter")).await;
        for _ in 0..3 {
            queue.enqueue_raw(new_job("j", |_| {})).await.unwrap();
        }
        queue
            .enqueue_raw(new_job("future", |job| {
                job.scheduled_at = Some(Timestamp::now() + SignedDuration::from_secs(60));
            }))
            .await
            .unwrap();
        queue.enqueue_raw(with_config("low", |c| c.priority = -10)).await.unwrap();

        let restricted = db.another_queue(|b| b.name("q8a-filter").priorities(0, 10)).await;
        let worker = Uuid::now_v7();
        let first = restricted.dequeue(2, worker).await.unwrap();
        assert_eq!(first.len(), 2);
        let rest = restricted.dequeue(10, worker).await.unwrap();
        assert_eq!(rest.len(), 1, "third in-range job");
        assert!(restricted.dequeue(10, worker).await.unwrap().is_empty());

        let low = queue.dequeue(10, worker).await.unwrap();
        assert_eq!(low.len(), 1);
        assert_eq!(low[0].priority, -10);
    }

    // 4. Concurrent dequeues across multiple queue handles make disjoint progress at scale.
    {
        let queue = db.another_queue(|b| b.name("q8a-scale")).await;
        let other = db.another_queue(|b| b.name("q8a-scale")).await;
        for _ in 0..64 {
            queue.enqueue_raw(new_job("parallel", |_| {})).await.unwrap().unwrap();
        }

        let mut dequeues = tokio::task::JoinSet::new();
        for index in 0..8 {
            let handle = if index % 2 == 0 { queue.clone() } else { other.clone() };
            dequeues.spawn(async move { handle.dequeue(16, Uuid::now_v7()).await });
        }
        let mut ids = std::collections::HashSet::new();
        while let Some(result) = dequeues.join_next().await {
            for job in result.unwrap().unwrap() {
                assert!(ids.insert(job.id), "two dequeues returned the same job");
            }
        }
        assert_eq!(ids.len(), 64);
    }

    // 5. The ordered `SKIP LOCKED` claim walk reaches past any locked prefix.
    {
        let queue = db.another_queue(|b| b.name("q8a-locked-prefix")).await;
        for n in 0..80 {
            queue
                .enqueue_raw(new_job("behind-locks", |job| job.payload = serde_json::json!({ "n": n })))
                .await
                .unwrap()
                .unwrap();
        }
        let worker_id = Uuid::now_v7();

        async fn claim_behind_locks(queue: &Queue, pool: &PgPool, worker_id: Uuid, ahead: i64) -> usize {
            queue.write_worker_info(worker_id, serde_json::json!({}), None, Duration::from_secs(60)).await.unwrap();
            let mut lock = pool.begin().await.unwrap();
            sqlx::query(
                "SELECT id FROM pgqueue.jobs
                 WHERE queue = $1 AND status = 'queued'
                 ORDER BY priority, scheduled_at, id LIMIT $2 FOR UPDATE",
            )
            .bind(queue.name())
            .bind(ahead)
            .fetch_all(&mut *lock)
            .await
            .unwrap();
            let claimed = pgqueue::__test_support::dequeue_worker(queue, 1, worker_id).await.unwrap();
            for job in &claimed {
                queue.requeue_shutdown(job, "lock probe").await.unwrap();
            }
            lock.rollback().await.unwrap();
            claimed.len()
        }

        for ahead in [0, 8, 32, 33, 40, 79] {
            assert_eq!(
                claim_behind_locks(&queue, &pool, worker_id, ahead).await,
                1,
                "a claim starved behind {ahead} held rows"
            );
        }

        let queued =
            sqlx::query_scalar::<_, i64>("SELECT count(*) FROM pgqueue.jobs WHERE queue = $1 AND status = 'queued'")
                .bind(queue.name())
                .fetch_one(&pool)
                .await
                .unwrap();
        assert_eq!(queued, 80, "every row must be back in the queue");
    }
}

/// Dequeue quarantines rows whose JSON cannot be read by `serde_json` while claiming the rest, obeys zero failure
/// retention on quarantined rows, rolls back the whole batch on non-JSON decode errors, and refuses the claim after
/// schema type drift. Subcases are ordered strictly from non-DDL to destructive DDL.
#[sqlx::test(migrations = "./migrations")]
async fn test_dequeue_quarantines_unreadable_json_and_rolls_back_decode_errors(pool: PgPool) {
    let db = TestDb::new(pool.clone()).await;

    // 1. Fails a row whose JSON exceeds serde_json's recursion limit and claims the rest.
    {
        let queue = db.another_queue(|b| b.name("q8b-quarantine")).await;
        let nested = format!("{}1{}", "[".repeat(200), "]".repeat(200));
        let unreadable = sqlx::query_scalar::<_, Uuid>(
            "INSERT INTO pgqueue.jobs (queue, name, payload, priority, max_attempts, awaited)
             VALUES ($1, 'unreadable', $2::jsonb, -1, 3, true) RETURNING id",
        )
        .bind(queue.name())
        .bind(&nested)
        .fetch_one(&pool)
        .await
        .unwrap();
        let readable = queue.enqueue_raw(new_job("readable", |_| {})).await.unwrap().unwrap();
        let mut listener = listen(&pool, &pgqueue::__test_support::done_channel(queue.name())).await;

        let claimed = queue.dequeue(10, Uuid::now_v7()).await.unwrap();
        assert_eq!(claimed.iter().map(|job| job.id).collect::<Vec<_>>(), vec![readable]);

        let (status, error, payload) = sqlx::query_as::<_, (String, Option<String>, String)>(
            "SELECT status, error, payload::text FROM pgqueue.jobs WHERE id = $1",
        )
        .bind(unreadable)
        .fetch_one(&pool)
        .await
        .unwrap();
        assert_eq!(status, "failed", "a row that can never run is failed, not retried");
        let error = error.unwrap();
        assert!(error.starts_with("pgqueue could not read this job's stored payload: "), "{error}");
        assert_eq!(payload.matches('[').count(), 200, "the stored JSON is kept for an operator to inspect");
        let notification = tokio::time::timeout(Duration::from_secs(5), listener.recv()).await.unwrap().unwrap();
        assert!(notification.payload().contains(&unreadable.to_string()), "{}", notification.payload());
        assert!(notification.payload().contains(r#""status":"failed""#), "{}", notification.payload());
        assert_eq!(queue.stats().failed, 1);
        assert!(queue.dequeue(10, Uuid::now_v7()).await.unwrap().is_empty(), "the queue is not stalled behind it");
    }

    // 2. Deletes an unreadable row whose failure retention is zero.
    {
        let queue = db.another_queue(|b| b.name("q8b-zero-ret")).await;
        let nested = format!("{}1{}", "[".repeat(200), "]".repeat(200));
        let unreadable = sqlx::query_scalar::<_, Uuid>(
            "INSERT INTO pgqueue.jobs (queue, name, meta, failed_ttl_ms) VALUES ($1, 'unreadable', $2::jsonb, 0)
             RETURNING id",
        )
        .bind(queue.name())
        .bind(&nested)
        .fetch_one(&pool)
        .await
        .unwrap();

        assert!(queue.dequeue(10, Uuid::now_v7()).await.unwrap().is_empty());
        let remaining = sqlx::query_scalar::<_, i64>("SELECT count(*) FROM pgqueue.jobs WHERE id = $1")
            .bind(unreadable)
            .fetch_one(&pool)
            .await
            .unwrap();
        assert_eq!(remaining, 0, "a zero failure retention deletes the row");
        assert_eq!(queue.stats().failed, 1);
    }

    // 3. Rolls back every claim in the batch when a row cannot decode (drops timestamp range check).
    {
        let queue = db.another_queue(|b| b.name("q8b-rollback")).await;
        sqlx::query("ALTER TABLE pgqueue.jobs DROP CONSTRAINT jobs_timestamps_jiff_range_check")
            .execute(&pool)
            .await
            .unwrap();
        sqlx::query(
            "INSERT INTO pgqueue.jobs (queue, name, enqueued_at)
             VALUES ($1, 'decode-invalid', TIMESTAMPTZ '10000-01-01 00:00:00+00'),
                    ($1, 'decode-valid', clock_timestamp())",
        )
        .bind(queue.name())
        .execute(&pool)
        .await
        .unwrap();

        let error = queue.dequeue(2, Uuid::now_v7()).await.unwrap_err();
        assert!(matches!(error, Error::Db(sqlx::Error::ColumnDecode { .. })));

        let rows = sqlx::query_as::<_, (String, String, i32, Option<Uuid>)>(
            "SELECT name, status, attempts, worker_id
             FROM pgqueue.jobs
             WHERE queue = $1 AND name LIKE 'decode-%'
             ORDER BY name",
        )
        .bind(queue.name())
        .fetch_all(&pool)
        .await
        .unwrap();
        assert_eq!(
            rows,
            [
                ("decode-invalid".to_owned(), "queued".to_owned(), 0, None),
                ("decode-valid".to_owned(), "queued".to_owned(), 0, None),
            ]
        );
    }

    // 4. Refuses the claim when a document column changed type (runs last because it alters `meta` to `text`).
    {
        let queue = db.another_queue(|b| b.name("q8b-type-drift")).await;
        for _ in 0..2 {
            queue.enqueue_raw(new_job("drifted", |_| {})).await.unwrap();
        }
        sqlx::query("ALTER TABLE pgqueue.jobs ALTER COLUMN meta TYPE text").execute(&pool).await.unwrap();
        // Use a fresh connection without cached `DEQUEUE_CLAIM_SQL` plans from earlier sub-cases so PostgreSQL returns
        // the altered `text` column to sqlx's decoder instead of `0A000: cached plan must not change result type`.
        let fresh = TestDb::with(crate::pool_with_max(&pool, 1).await, |b| b.name("q8b-type-drift")).await;

        let error = fresh.queue.dequeue(10, Uuid::now_v7()).await.unwrap_err();
        assert!(matches!(error, Error::Db(sqlx::Error::ColumnDecode { .. })), "{error:?}");
        let rows = sqlx::query_as::<_, (String, i32)>("SELECT status, attempts FROM pgqueue.jobs WHERE queue = $1")
            .bind(fresh.queue.name())
            .fetch_all(&pool)
            .await
            .unwrap();
        assert_eq!(rows, [("queued".to_owned(), 0), ("queued".to_owned(), 0)]);
    }
}

/// Exclusivity under simultaneous claims. Every claim is released at the same
/// instant by a barrier, over a ready set smaller than the claimant count so
/// they must collide, and no row may be returned twice.
#[sqlx::test(migrations = "./migrations")]
async fn test_simultaneous_claims_never_return_a_row_twice(pool: PgPool) {
    let db = TestDb::new(crate::pool_with_max(&pool, 32).await).await;
    let workers = (0..24).map(|_| Uuid::now_v7()).collect::<Vec<_>>();
    for worker_id in &workers {
        db.queue.write_worker_info(*worker_id, serde_json::json!({}), None, Duration::from_secs(60)).await.unwrap();
    }

    let mut enqueued = std::collections::HashSet::new();
    let mut claimed = std::collections::HashSet::new();
    for round in 0..10_i64 {
        // Fewer rows than claimants, spread across names and priorities, so
        // the simultaneous claims genuinely collide over the same rows.
        let ids = sqlx::query_scalar::<_, Uuid>(
            "INSERT INTO pgqueue.jobs (queue, name, priority, scheduled_at)
             SELECT $1, 'simultaneous_' || (g % 7), ((g % 5) - 2)::smallint,
                    now() - interval '1 hour' + (($2 * 10 + g) * interval '1 microsecond')
             FROM generate_series(0, 5) AS g
             RETURNING id",
        )
        .bind(db.queue.name())
        .bind(round)
        .fetch_all(db.queue.pool())
        .await
        .unwrap();
        enqueued.extend(ids);

        let barrier = std::sync::Arc::new(tokio::sync::Barrier::new(workers.len() + 1));
        let mut claims = tokio::task::JoinSet::new();
        for worker_id in &workers {
            let queue = db.queue.clone();
            let barrier = barrier.clone();
            let worker_id = *worker_id;
            claims.spawn(async move {
                barrier.wait().await;
                pgqueue::__test_support::dequeue_worker(&queue, 1, worker_id).await
            });
        }
        barrier.wait().await;
        while let Some(claim) = claims.join_next().await {
            for job in claim.unwrap().unwrap() {
                assert_eq!(job.attempts, 1, "a claim spent more than one attempt");
                assert!(claimed.insert(job.id), "job {} was returned by two claims", job.id);
            }
        }
    }

    assert_eq!(claimed, enqueued, "every row must be claimed exactly once");
    let malformed = sqlx::query_scalar::<_, i64>(
        "SELECT count(*) FROM pgqueue.jobs WHERE queue = $1 AND (status <> 'running' OR attempts <> 1)",
    )
    .bind(db.queue.name())
    .fetch_one(db.queue.pool())
    .await
    .unwrap();
    assert_eq!(malformed, 0, "every claimed row must be running on exactly its first attempt");
}

/// Only the worker's fetch loop uses what the underfilled-batch probe reports,
/// so a consumer must not pay for it: it would double the statements an idle one
/// issues and turn a failure of that diagnostic query into a failed dequeue.
#[sqlx::test(migrations = "./migrations")]
async fn test_consumer_dequeue_does_not_run_the_worker_only_probe(pool: PgPool) {
    let db = TestDb::new(pool.clone()).await;
    let mut stats = Stats::new(&db.database).await;
    let consumer = leased_consumer(&db.queue, Uuid::now_v7()).await;

    let claims = stats.since_now(DEQUEUE_CLAIM).await;
    let probes = stats.since_now(DEQUEUE_PROBE).await;
    for _ in 0..5 {
        assert!(consumer.dequeue(4).await.unwrap().is_empty());
    }

    assert_eq!(stats.delta(&claims).await, 5, "one claim statement per dequeue");
    assert_eq!(stats.delta(&probes).await, 0, "the consumer path must not pay for the worker's availability probe");
}

// ---------------------------------------------------------------------------
// Finish, retry, abort, and lock-wait timestamp tests
// ---------------------------------------------------------------------------

#[sqlx::test(migrations = "./migrations")]
async fn test_finish_records_outcomes_and_applies_outcome_retentions(pool: PgPool) {
    let db = TestDb::new(pool.clone()).await;

    // 1. Finishing as complete stores result and expiry, refuses double-finish, and increments stats.
    {
        let queue = db.another_queue(|b| b.name("q9a-complete")).await;
        let id = queue
            .enqueue_raw(with_config("j", |c| c.retention = JobRetention::For(Duration::from_secs(60))))
            .await
            .unwrap()
            .unwrap();
        let active = queue.dequeue(1, Uuid::now_v7()).await.unwrap().remove(0);

        assert!(queue.finish(&active, JobStatus::Complete, Some(json!(42)), None).await.unwrap());
        let row = queue.fetch_job(id).await.unwrap().unwrap();
        assert_eq!(row.status, JobStatus::Complete);
        assert_eq!(row.result, Some(json!(42)));
        assert!(row.completed_at.is_some());
        let expires = row.expires_at.expect("expiry from retention");
        assert!(expires > Timestamp::now() + SignedDuration::from_secs(50));

        assert!(!queue.finish(&active, JobStatus::Failed, None, Some("late")).await.unwrap());
        let row = queue.fetch_job(id).await.unwrap().unwrap();
        assert_eq!(row.status, JobStatus::Complete);
        assert_eq!(queue.stats().complete, 1);
    }

    // 2. Finishing rejects non-terminal statuses without changing the row.
    {
        let queue = db.another_queue(|b| b.name("q9a-nonterminal")).await;
        queue.enqueue_raw(new_job("j", |_| {})).await.unwrap();
        let active = queue.dequeue(1, Uuid::now_v7()).await.unwrap().remove(0);
        let error = queue.finish(&active, JobStatus::Running, None, None).await.unwrap_err();
        assert!(matches!(error, Error::Config(_)), "{error}");
        assert_eq!(queue.fetch_job(active.id).await.unwrap().unwrap().status, JobStatus::Running);
    }

    // 3. Forever and DeleteImmediately result retentions behave as documented.
    {
        let queue = db.another_queue(|b| b.name("q9a-retention")).await;
        let forever =
            queue.enqueue_raw(with_config("keep", |c| c.retention = JobRetention::Forever)).await.unwrap().unwrap();
        let ephemeral = queue
            .enqueue_raw(with_config("gone", |c| c.retention = JobRetention::DeleteImmediately))
            .await
            .unwrap()
            .unwrap();
        let active = queue.dequeue(2, Uuid::now_v7()).await.unwrap();
        let forever_row = active.iter().find(|j| j.id == forever).unwrap();
        let ephemeral_row = active.iter().find(|j| j.id == ephemeral).unwrap();

        assert!(queue.finish(forever_row, JobStatus::Complete, None, None).await.unwrap());
        let row = queue.fetch_job(forever).await.unwrap().unwrap();
        assert_eq!(row.status, JobStatus::Complete);
        assert!(row.expires_at.is_none(), "forever rows never expire");

        assert!(queue.finish(ephemeral_row, JobStatus::Complete, None, None).await.unwrap());
        assert!(queue.fetch_job(ephemeral).await.unwrap().is_none(), "deleted on finish");
    }

    // 4. Finishing as failed counts and stores the error.
    {
        let queue = db.another_queue(|b| b.name("q9a-failed")).await;
        let id = queue.enqueue_raw(new_job("j", |_| {})).await.unwrap().unwrap();
        let active = queue.dequeue(1, Uuid::now_v7()).await.unwrap().remove(0);
        queue.finish(&active, JobStatus::Failed, None, Some("failed: boom")).await.unwrap();
        let row = queue.fetch_job(id).await.unwrap().unwrap();
        assert_eq!(row.status, JobStatus::Failed);
        assert_eq!(row.error.as_deref(), Some("failed: boom"));
        assert_eq!(queue.stats().failed, 1);
    }

    // 5. Failed and aborted rows follow `failed_retention` independently of `retention`.
    {
        let queue = db.another_queue(|b| b.name("q9a-fail-ret")).await;
        let short_result_long_failure = |config: &mut JobConfig| {
            config.retention = JobRetention::For(Duration::from_millis(1));
            config.failed_retention = JobRetention::For(Duration::from_secs(3600));
        };
        let completes = queue.enqueue_raw(with_config("completes", short_result_long_failure)).await.unwrap().unwrap();
        let fails = queue.enqueue_raw(with_config("fails", short_result_long_failure)).await.unwrap().unwrap();
        let aborts = queue.enqueue_raw(with_config("aborts", short_result_long_failure)).await.unwrap().unwrap();
        let aborts_queued =
            queue.enqueue_raw(with_config("aborts-queued", short_result_long_failure)).await.unwrap().unwrap();
        let active = queue.dequeue(3, Uuid::now_v7()).await.unwrap();
        let row_of = |id: Uuid| active.iter().find(|job| job.id == id).unwrap();
        let soon = Timestamp::now() + SignedDuration::from_secs(60);
        let much_later = Timestamp::now() + SignedDuration::from_secs(1800);

        assert!(queue.finish(row_of(completes), JobStatus::Complete, None, None).await.unwrap());
        assert!(queue.fetch_job(completes).await.unwrap().unwrap().expires_at.unwrap() < soon, "result retention");
        assert!(queue.finish(row_of(fails), JobStatus::Failed, None, Some("failed: boom")).await.unwrap());
        let failed = queue.fetch_job(fails).await.unwrap().unwrap();
        assert!(failed.expires_at.unwrap() > much_later, "failure retention");
        assert_eq!(failed.failed_ttl_ms, Some(3_600_000));
        assert_eq!(failed.failed_retention(), JobRetention::For(Duration::from_secs(3600)));
        assert_eq!(failed.retention(), JobRetention::For(Duration::from_millis(1)));
        assert!(queue.finish(row_of(aborts), JobStatus::Aborted, None, Some("stop")).await.unwrap());
        assert!(queue.fetch_job(aborts).await.unwrap().unwrap().expires_at.unwrap() > much_later, "abort retention");
        assert!(queue.abort_job(aborts_queued, "not needed").await.unwrap());
        assert!(
            queue.fetch_job(aborts_queued).await.unwrap().unwrap().expires_at.unwrap() > much_later,
            "queued abort retention"
        );

        let forgets_failures = |config: &mut JobConfig| {
            config.retention = JobRetention::Forever;
            config.failed_retention = JobRetention::DeleteImmediately;
        };
        let gone = queue.enqueue_raw(with_config("gone", forgets_failures)).await.unwrap().unwrap();
        let kept = queue.enqueue_raw(with_config("kept", forgets_failures)).await.unwrap().unwrap();
        let active = queue.dequeue(2, Uuid::now_v7()).await.unwrap();
        let row_of = |id: Uuid| active.iter().find(|job| job.id == id).unwrap();
        assert!(queue.finish(row_of(gone), JobStatus::Failed, None, Some("failed: boom")).await.unwrap());
        assert!(queue.fetch_job(gone).await.unwrap().is_none(), "a failure with immediate retention is deleted");
        assert!(queue.finish(row_of(kept), JobStatus::Complete, None, None).await.unwrap());
        assert!(queue.fetch_job(kept).await.unwrap().unwrap().expires_at.is_none(), "a result kept forever");

        assert_eq!(JobConfig::default().failed_retention, JobRetention::For(Duration::from_secs(7 * 24 * 3600)));

        let error = sqlx::query("UPDATE pgqueue.jobs SET failed_ttl_ms = -1 WHERE id = $1")
            .bind(kept)
            .execute(&pool)
            .await
            .unwrap_err();
        assert!(error.to_string().contains("failed_ttl_ms"), "{error}");
    }
}

#[sqlx::test(migrations = "./migrations")]
async fn test_retries_and_unhandled_requeues_apply_backoff_and_refund_rules(pool: PgPool) {
    let db = TestDb::new(pool.clone()).await;

    // 1. Retry requeues with delay, preserves attempts, refuses second retry, and delays dequeue.
    {
        let queue = db.another_queue(|b| b.name("q9b-delay")).await;
        queue
            .enqueue_raw(with_config("j", |c| {
                c.max_attempts = 3;
                c.retry_delay = Duration::from_millis(30_000);
            }))
            .await
            .unwrap();
        let row = queue.dequeue(1, Uuid::now_v7()).await.unwrap().remove(0);

        assert!(queue.retry(&row, "failed: transient").await.unwrap());
        let updated = queue.fetch_job(row.id).await.unwrap().unwrap();
        assert_eq!(updated.status, JobStatus::Queued);
        assert_eq!(updated.error.as_deref(), Some("failed: transient"));
        assert_eq!(updated.attempts, 1, "attempts preserved across retry");
        assert!(updated.scheduled_at > Timestamp::now() + SignedDuration::from_secs(20), "retry delay applied");
        assert!(updated.started_at.is_none());
        assert_eq!(queue.stats().retried, 1);

        assert!(!queue.retry(&row, "again").await.unwrap());
        assert!(queue.dequeue(1, Uuid::now_v7()).await.unwrap().is_empty());
    }

    // 2. Consumer attempt retry clears `worker_id` on the requeued row.
    {
        let queue = db.another_queue(|b| b.name("q9b-clear-worker")).await;
        let id = queue.enqueue_raw(with_config("j", |config| config.max_attempts = 3)).await.unwrap().unwrap();
        let worker_id = Uuid::now_v7();
        let consumer = leased_consumer(&queue, worker_id).await;
        let attempt = consumer.dequeue(1).await.unwrap().remove(0);
        assert_eq!(attempt.job().worker_id, Some(worker_id));

        assert!(attempt.retry("failed: transient").await.unwrap());
        let updated = queue.fetch_job(id).await.unwrap().unwrap();
        assert_eq!(updated.status, JobStatus::Queued);
        assert_eq!(updated.worker_id, None, "a requeued job must not advertise the worker that gave it up");
    }

    // 3. Retry refuses when database attempts are exhausted even if caller mutates its snapshot.
    {
        let queue = db.another_queue(|b| b.name("q9b-exhausted")).await;
        let id = queue.enqueue_raw(with_config("j", |config| config.max_attempts = 1)).await.unwrap().unwrap();
        let mut row = queue.dequeue(1, Uuid::now_v7()).await.unwrap().remove(0);
        assert!(!row.is_retryable());
        row.max_attempts += 1;
        assert!(row.is_retryable(), "the caller snapshot can be modified");

        assert!(!queue.retry(&row, "failed: permanent").await.unwrap());
        let updated = queue.fetch_job(id).await.unwrap().unwrap();
        assert_eq!(updated.status, JobStatus::Running);
        assert_eq!(updated.attempts, 1);
        assert!(updated.error.is_none());
        assert_eq!(queue.stats().retried, 0);
    }

    // 4. Zero-delay retries preserve their original queue position (`scheduled_at`).
    {
        let queue = db.another_queue(|b| b.name("q9b-zero-delay")).await;
        let id = queue
            .enqueue_raw(with_config("j", |c| {
                c.max_attempts = 3;
                c.retry_delay = Duration::ZERO;
            }))
            .await
            .unwrap()
            .unwrap();
        let original = queue.fetch_job(id).await.unwrap().unwrap().scheduled_at;

        let active = queue.dequeue(1, Uuid::now_v7()).await.unwrap().remove(0);
        assert!(queue.retry(&active, "failed: transient").await.unwrap());
        let row = queue.fetch_job(id).await.unwrap().unwrap();
        assert_eq!(row.status, JobStatus::Queued);
        assert_eq!(row.scheduled_at, original, "zero-delay retry must not lose its place behind the backlog");
    }

    // 5. Refunded claims do not grow the exponential retry backoff exponent.
    {
        const REFUNDS: i32 = 20;
        let queue = db.another_queue(|b| b.name("q9b-refunded")).await;
        let id = queue
            .enqueue_raw(with_config("refunded_backoff", |config| {
                config.max_attempts = 2;
                config.retry_delay = Duration::from_secs(1);
                config.backoff = JobRetryBackoff::Exponential { max: None };
            }))
            .await
            .unwrap()
            .job_id();
        for _ in 0..REFUNDS {
            let claimed = queue.dequeue(1, Uuid::now_v7()).await.unwrap();
            assert!(queue.requeue_shutdown(&claimed[0], "cancelled").await.unwrap());
        }
        let claimed = queue.dequeue(1, Uuid::now_v7()).await.unwrap();
        let job = &claimed[0];
        assert_eq!((job.attempts, job.refunds, job.max_attempts), (REFUNDS + 1, REFUNDS, 2 + REFUNDS));

        let failed_at = Timestamp::now();
        assert!(queue.retry(job, "boom").await.unwrap());
        let retry = queue.fetch_job(id).await.unwrap().unwrap();
        assert!(
            retry.scheduled_at < failed_at + SignedDuration::from_secs(3),
            "the first retry of a refunded job was scheduled {} after its failure",
            retry.scheduled_at.duration_since(failed_at)
        );
    }

    // 6. `requeue_unhandled` refunds the attempt, delays the row, and refuses stale repeat bounces.
    {
        let queue = db.another_queue(|b| b.name("q9b-unhandled")).await;
        queue.enqueue_raw(new_job("no-handler", |_| {})).await.unwrap().unwrap();
        let attempt = queue.dequeue(1, Uuid::now_v7()).await.unwrap().remove(0);
        assert_eq!((attempt.attempts, attempt.max_attempts), (1, 1));

        let before = Timestamp::now();
        assert!(queue.requeue_unhandled(&attempt).await.unwrap());

        let row = queue.fetch_job(attempt.id).await.unwrap().unwrap();
        assert_eq!(row.status, JobStatus::Queued);
        assert_eq!(row.attempts, 1, "the spent claim stays counted; the refund raises the budget instead");
        assert_eq!(row.max_attempts, 2, "the bounce must refund the attempt");
        assert_eq!(row.worker_id, None, "a bounced row belongs to nobody");
        assert_eq!(row.error.as_deref(), Some("no handler registered for job \"no-handler\""));
        assert!(
            row.scheduled_at > before + SignedDuration::from_secs(5)
                && row.scheduled_at <= before + SignedDuration::from_secs(30),
            "the bounce must delay the row by the unhandled requeue delay: scheduled_at {}",
            row.scheduled_at
        );

        assert!(!queue.requeue_unhandled(&attempt).await.unwrap());
        let row = queue.fetch_job(attempt.id).await.unwrap().unwrap();
        assert_eq!(row.max_attempts, 2, "a refused bounce must not refund again");
    }

    // 7. `requeue_unhandled` converts a sweeper mark and defers to a user abort.
    {
        let queue = db.another_queue(|b| b.name("q9b-unhandled-race")).await;
        let worker_id = Uuid::now_v7();
        let swept = queue.enqueue_raw(new_job("swept-bounce", |_| {})).await.unwrap().job_id();
        let aborted = queue.enqueue_raw(new_job("aborted-bounce", |_| {})).await.unwrap().job_id();
        let claimed = queue.dequeue(2, worker_id).await.unwrap();
        let swept_attempt = claimed.iter().find(|job| job.id == swept).unwrap().clone();
        let aborted_attempt = claimed.iter().find(|job| job.id == aborted).unwrap().clone();

        sqlx::query(
            r#"UPDATE pgqueue.jobs
               SET status = 'aborting', error = 'swept', result = '"pgqueue:swept"', touched_at = now()
               WHERE id = $1"#,
        )
        .bind(swept)
        .execute(&pool)
        .await
        .unwrap();
        assert!(queue.requeue_unhandled(&swept_attempt).await.unwrap());
        let row = queue.fetch_job(swept).await.unwrap().unwrap();
        assert_eq!(row.status, JobStatus::Queued, "a sweeper-marked bounce must requeue, not strand the recovery");
        assert_eq!(row.max_attempts, 2, "the conversion still refunds the attempt");

        assert!(queue.abort_job(aborted, "operator asked").await.unwrap());
        assert!(!queue.requeue_unhandled(&aborted_attempt).await.unwrap(), "a user abort must not be resurrected");
        assert!(queue.finish(&aborted_attempt, JobStatus::Aborted, None, None).await.unwrap());
        let row = queue.fetch_job(aborted).await.unwrap().unwrap();
        assert_eq!(row.status, JobStatus::Aborted);
        assert_eq!(row.error.as_deref(), Some("operator asked"), "the fallback must preserve the user's reason");
    }
}

#[sqlx::test(migrations = "./migrations")]
async fn test_aborts_and_manual_retries_preserve_lifecycle_and_dedupe_rules(pool: PgPool) {
    let db = TestDb::new(pool.clone()).await;

    // 1. Aborting a queued job finishes it immediately and refuses repeat aborts.
    {
        let queue = db.another_queue(|b| b.name("q9c-abort-queued")).await;
        let id = queue.enqueue_raw(new_job("j", |_| {})).await.unwrap().unwrap();
        assert!(queue.abort_job(id, "not needed").await.unwrap());
        let row = queue.fetch_job(id).await.unwrap().unwrap();
        assert_eq!(row.status, JobStatus::Aborted);
        assert_eq!(row.error.as_deref(), Some("not needed"));
        assert!(row.completed_at.is_some());
        assert!(row.expires_at.is_some(), "retention applies to aborted rows");
        assert_eq!(queue.stats().aborted, 1);
        assert!(!queue.abort_job(id, "again").await.unwrap());
    }

    // 2. Aborting a queued job with DeleteImmediately failure retention leaves it until sweep purges it.
    {
        let queue = db.another_queue(|b| b.name("q9c-abort-ephemeral")).await;
        let id = queue
            .enqueue_raw(with_config("j", |config| config.failed_retention = JobRetention::DeleteImmediately))
            .await
            .unwrap()
            .unwrap();
        assert!(queue.abort_job(id, "not needed").await.unwrap());
        let row = queue.fetch_job(id).await.unwrap().unwrap();
        assert_eq!(row.status, JobStatus::Aborted);
        assert!(row.expires_at.is_some());

        let mut sweeper = queue.sweeper();
        assert_eq!(sweeper.sweep().await.unwrap().purged_jobs, 1);
        assert!(queue.fetch_job(id).await.unwrap().is_none());
        sweeper.release().await;
    }

    // 3. Aborting a running job goes through `aborting`, updates `touched_at`, and rejects late `Complete`.
    {
        let queue = db.another_queue(|b| b.name("q9c-abort-running")).await;
        let id = queue.enqueue_raw(new_job("j", |_| {})).await.unwrap().unwrap();
        let active = queue.dequeue(1, Uuid::now_v7()).await.unwrap().remove(0);
        backdate_job_liveness(&db, id).await;
        let touched_before_abort = queue.fetch_job(id).await.unwrap().unwrap().touched_at.unwrap();

        assert!(queue.abort_job(id, "stop it").await.unwrap());
        let row = queue.fetch_job(id).await.unwrap().unwrap();
        assert_eq!(row.status, JobStatus::Aborting, "worker must cancel it");
        assert_eq!(queue.counts().await.unwrap().running, 1, "aborting work still occupies a worker");
        assert!(row.touched_at.unwrap() > touched_before_abort, "abort updates the job's lifecycle timestamp");

        assert!(
            !queue.finish(&active, JobStatus::Complete, Some(json!("too late")), None).await.unwrap(),
            "a public finish must not overwrite a committed abort"
        );
        assert_eq!(queue.fetch_job(id).await.unwrap().unwrap().status, JobStatus::Aborting);

        assert!(queue.finish(&active, JobStatus::Aborted, None, Some("stop it")).await.unwrap());
        let row = queue.fetch_job(id).await.unwrap().unwrap();
        assert_eq!(row.status, JobStatus::Aborted);
    }

    // 4. Failed attempt of an aborting job honors the user abort and preserves its reason.
    {
        let queue = db.another_queue(|b| b.name("q9c-abort-fail")).await;
        let id = queue.enqueue_raw(with_config("ab", |c| c.max_attempts = 5)).await.unwrap().unwrap();
        let active = queue.dequeue(1, Uuid::now_v7()).await.unwrap().remove(0);
        assert!(queue.abort_job(id, "user said stop").await.unwrap());

        assert!(!queue.retry(&active, "failed: transient").await.unwrap());
        assert!(queue.finish(&active, JobStatus::Aborted, None, None).await.unwrap());
        let row = queue.fetch_job(id).await.unwrap().unwrap();
        assert_eq!(row.status, JobStatus::Aborted);
        assert_eq!(row.error.as_deref(), Some("user said stop"));
    }

    // 5. `retry_job` grants terminal jobs one more attempt and refuses repeats or live rows.
    {
        let queue = db.another_queue(|b| b.name("q9c-retry-terminal")).await;
        let id = queue.enqueue_raw(new_job("j", |_| {})).await.unwrap().unwrap();
        assert!(!queue.retry_job(id, "from ui").await.unwrap());

        let active = queue.dequeue(1, Uuid::now_v7()).await.unwrap().remove(0);
        queue.finish(&active, JobStatus::Failed, None, Some("boom")).await.unwrap();

        assert!(queue.retry_job(id, "from ui").await.unwrap());
        assert_eq!(queue.stats().retried, 1);
        assert!(
            !queue.retry_job(id, "duplicate click").await.unwrap(),
            "one terminal occurrence can only be retried once"
        );
        let original = queue.fetch_job(id).await.unwrap().unwrap();
        assert_eq!(original.status, JobStatus::Failed);
        assert_eq!(original.error.as_deref(), Some("boom"));

        let jobs = queue.dequeue(1, Uuid::now_v7()).await.unwrap();
        assert_eq!(jobs.len(), 1);
        assert_ne!(jobs[0].id, id);
        assert_eq!(jobs[0].max_attempts, jobs[0].attempts, "the dequeue consumed exactly one added attempt");
    }

    // 6. `JobRow` reports `kind`, `cron_expr`, and `retried_at` across fetch, dequeue, and pages.
    {
        let queue = db.another_queue(|b| b.name("q9c-row-fields")).await;
        let id = queue.enqueue_raw(new_job("plain", |_| {})).await.unwrap().unwrap();
        let row = queue.fetch_job(id).await.unwrap().unwrap();
        assert_eq!(row.kind, "job");
        assert_eq!(row.cron_expr, None);
        assert_eq!(row.retried_at, None);

        let active = queue.dequeue(1, Uuid::now_v7()).await.unwrap().remove(0);
        assert_eq!(active.kind, "job", "the dequeue path reports them too");
        assert!(queue.finish(&active, JobStatus::Failed, None, Some("boom")).await.unwrap());
        assert!(queue.retry_job(id, "from ui").await.unwrap());
        let row = queue.fetch_job(id).await.unwrap().unwrap();
        assert!(row.retried_at.is_some(), "a spent retry is what refuses the second one, so it must be visible");

        let occurrence: Uuid = sqlx::query_scalar(
            "INSERT INTO pgqueue.jobs (queue, name, kind, cron_expr)
             VALUES ($1, 'nightly', 'cron', '0 3 * * *') RETURNING id",
        )
        .bind(queue.name())
        .fetch_one(&pool)
        .await
        .unwrap();
        let page =
            queue.jobs_page(JobFilter { name: Some("nightly".to_string()), ..JobFilter::default() }).await.unwrap();
        assert_eq!(page.len(), 1);
        assert_eq!(page[0].id, occurrence);
        assert_eq!(page[0].kind, "cron");
        assert_eq!(page[0].cron_expr.as_deref(), Some("0 3 * * *"));
    }

    // 7. Concurrent manual retries enqueue exactly one occurrence.
    {
        let queue = db.another_queue(|b| b.name("q9c-retry-concurrent")).await;
        let id = queue.enqueue_raw(new_job("j", |_| {})).await.unwrap().unwrap();
        assert!(queue.abort_job(id, "make terminal").await.unwrap());

        let mut retries = tokio::task::JoinSet::new();
        for _ in 0..20 {
            let queue = queue.clone();
            retries.spawn(async move { queue.retry_job(id, "raced retry").await.unwrap() });
        }
        let mut accepted = 0;
        while let Some(result) = retries.join_next().await {
            accepted += usize::from(result.unwrap());
        }
        assert_eq!(accepted, 1);
        assert_eq!(queue.counts().await.unwrap().queued, 1);
    }

    // 8. `retry_job` refuses a terminal occurrence while its dedupe key is live without consuming its retry.
    {
        let queue = db.another_queue(|b| b.name("q9c-retry-dedupe")).await;
        let keyed = |queue: &Queue| {
            let job = new_job("keyed_retry", |job| job.dedupe_key = Some("held".into()));
            let queue = queue.clone();
            async move { queue.enqueue_raw(job).await.unwrap().job_id() }
        };

        let terminal = keyed(&queue).await;
        assert!(queue.abort_job(terminal, "make it terminal").await.unwrap());
        let holder = keyed(&queue).await;
        assert_ne!(holder, terminal);

        assert!(
            !queue.retry_job(terminal, "manual retry").await.unwrap(),
            "a terminal occurrence must not be retried while its dedupe key is held"
        );
        let retried_at: Option<jiff_sqlx::Timestamp> =
            sqlx::query_scalar("SELECT retried_at FROM pgqueue.jobs WHERE id = $1")
                .bind(terminal)
                .fetch_one(&pool)
                .await
                .unwrap();
        assert!(retried_at.is_none(), "the refused retry must roll back, leaving the row retryable");
        let keyed_rows: i64 =
            sqlx::query_scalar("SELECT count(*) FROM pgqueue.jobs WHERE queue = $1 AND dedupe_key = 'held'")
                .bind(queue.name())
                .fetch_one(&pool)
                .await
                .unwrap();
        assert_eq!(keyed_rows, 2, "no occurrence may be inserted for a held key");

        assert!(queue.abort_job(holder, "release the key").await.unwrap());
        assert!(queue.retry_job(terminal, "manual retry").await.unwrap());
    }
}

#[sqlx::test(migrations = "./migrations")]
async fn test_row_index_and_dedupe_lock_waits_start_clocks_after_release(pool: PgPool) {
    let db = TestDb::new(pool.clone()).await;

    // 1. `retry_job_occurrence` uses wall clock after dedupe-key advisory lock contention.
    {
        let queue = db.another_queue(|b| b.name("q9d-dedupe")).await;
        let id = queue
            .enqueue_raw(new_job("retry-contended", |job| {
                job.dedupe_key = Some("retry-contended".into());
            }))
            .await
            .unwrap()
            .unwrap();
        assert!(queue.abort_job(id, "terminal").await.unwrap());

        let mut lock_tx = pool.begin().await.unwrap();
        sqlx::query("SELECT pg_advisory_xact_lock($1, hashtext(length($2)::text || ':' || $2 || $3))")
            .bind(pgqueue::__test_support::dedupe_enqueue_lock_key(&db.database))
            .bind(queue.name())
            .bind("retry-contended")
            .execute(&mut *lock_tx)
            .await
            .unwrap();

        let retry_queue = queue.clone();
        let mut retrying = tokio::spawn(async move { retry_queue.retry_job_occurrence(id, "manual retry").await });
        crate::wait_for_dedupe_lock_waiter(&pool).await;
        assert!(
            tokio::time::timeout(Duration::from_millis(15), &mut retrying).await.is_err(),
            "retry did not wait for the dedupe-key lock"
        );
        let released_at = sqlx::query_scalar::<_, jiff_sqlx::Timestamp>(r#"SELECT clock_timestamp()"#)
            .fetch_one(&pool)
            .await
            .unwrap()
            .to_jiff();
        lock_tx.rollback().await.unwrap();

        let retry_id = tokio::time::timeout(Duration::from_secs(5), retrying).await.unwrap().unwrap().unwrap().unwrap();
        let row = queue.fetch_job(retry_id).await.unwrap().unwrap();
        assert!(row.scheduled_at >= released_at);
        assert!(row.enqueued_at >= released_at);
    }

    // 2. Finish and queued-abort retention start after a row lock wait.
    {
        let queue = db.another_queue(|b| b.name("q9d-finish")).await;
        let consumer = leased_consumer(&queue, Uuid::now_v7()).await;
        let ttl = Duration::from_millis(500);
        for status in [
            Some(JobStatus::Complete),
            Some(JobStatus::Failed),
            Some(JobStatus::Aborted),
            None,
        ] {
            let id = queue
                .enqueue_raw(with_config("locked-finish", |config| {
                    config.retention = JobRetention::For(ttl);
                    config.failed_retention = JobRetention::For(ttl);
                }))
                .await
                .unwrap()
                .unwrap();
            let attempt = if status.is_some() { Some(consumer.dequeue(1).await.unwrap().remove(0)) } else { None };
            let holder = hold_row_lock(&pool, id).await;
            let finish_queue = queue.clone();
            let finishing = tokio::spawn(async move {
                match (attempt, status) {
                    (Some(attempt), Some(status)) => {
                        attempt.finish(status, (status == JobStatus::Complete).then(|| json!(42)), None).await
                    }
                    _ => finish_queue.abort_job(id, "cancel queued job").await,
                }
            });
            wait_for_lock_waiter(&db, "%WITH candidate AS%", "finishing did not wait for the job lock").await;
            let released_at = sqlx::query_scalar::<_, jiff_sqlx::Timestamp>("SELECT clock_timestamp()")
                .fetch_one(&pool)
                .await
                .unwrap()
                .to_jiff();
            holder.rollback().await.unwrap();
            assert!(tokio::time::timeout(Duration::from_secs(5), finishing).await.unwrap().unwrap().unwrap());
            let row = queue.fetch_job(id).await.unwrap().unwrap();
            assert_eq!(row.status, status.unwrap_or(JobStatus::Aborted));
            assert!(row.completed_at.unwrap() >= released_at, "completion must follow the lock wait");
            assert!(
                row.expires_at.unwrap() >= released_at + SignedDuration::from_millis(500),
                "the full retention must remain after the lock wait"
            );
        }
    }

    // 3. Retry delay starts after a row lock wait.
    {
        let queue = db.another_queue(|b| b.name("q9d-retry")).await;
        let consumer = leased_consumer(&queue, Uuid::now_v7()).await;
        let id = queue
            .enqueue_raw(with_config("locked-retry", |config| {
                config.max_attempts = 2;
                config.retry_delay = Duration::from_secs(30);
            }))
            .await
            .unwrap()
            .unwrap();
        let attempt = consumer.dequeue(1).await.unwrap().remove(0);
        let mut holder = hold_row_lock(&pool, id).await;
        let retrying = tokio::spawn(async move { attempt.retry("retry after lock").await });
        wait_for_lock_waiter(&db, "%WITH requeued AS (%", "retry did not wait for the job lock").await;
        let released_at = sqlx::query_scalar::<_, jiff_sqlx::Timestamp>("SELECT clock_timestamp()")
            .fetch_one(&mut *holder)
            .await
            .unwrap()
            .to_jiff();
        holder.rollback().await.unwrap();
        assert!(retrying.await.unwrap().unwrap());
        let row = queue.fetch_job(id).await.unwrap().unwrap();
        assert!(row.scheduled_at >= released_at + SignedDuration::from_secs(30));
        assert!(row.touched_at.unwrap() >= released_at);
    }

    // 4. Consumer heartbeat lease starts after a row lock wait and leaves intake open.
    {
        let queue = db.another_queue(|b| b.name("q9d-hb-row")).await;
        let worker_id = Uuid::now_v7();
        let consumer = leased_consumer(&queue, worker_id).await;
        let mut holder = pool.begin().await.unwrap();
        sqlx::query("SELECT id FROM pgqueue.workers WHERE id = $1 FOR UPDATE")
            .bind(worker_id)
            .fetch_one(&mut *holder)
            .await
            .unwrap();
        let renewal = consumer.clone();
        let heartbeat = tokio::spawn(async move { renewal.heartbeat(json!({}), None, Duration::from_secs(30)).await });
        wait_for_lock_waiter(&db, "%INSERT INTO pgqueue.workers%", "heartbeat did not wait for the worker lock").await;
        tokio::time::sleep(Duration::from_millis(15)).await;
        let released_at = sqlx::query_scalar::<_, jiff_sqlx::Timestamp>("SELECT clock_timestamp()")
            .fetch_one(&pool)
            .await
            .unwrap()
            .to_jiff();
        holder.rollback().await.unwrap();
        tokio::time::timeout(Duration::from_secs(5), heartbeat).await.unwrap().unwrap().unwrap();
        let worker = list_workers(&queue).await.remove(0);
        assert!(worker.heartbeat_at >= released_at, "a successful heartbeat must describe the renewed lease");
        assert!(
            worker.expires_at >= released_at + SignedDuration::from_secs(30),
            "the lock wait must not consume the renewed lease"
        );
        queue.enqueue_raw(new_job("after-renewal", |_| {})).await.unwrap();
        let attempts = consumer.dequeue(1).await.unwrap();
        assert_eq!(attempts.len(), 1, "a successful renewal must leave intake open");
        assert!(attempts[0].finish(JobStatus::Complete, None, None).await.unwrap());
    }

    // 5. Consumer heartbeat starts its lease after competing DELETE or INSERT index waits.
    {
        let queue = db.another_queue(|b| b.name("q9d-hb-idx")).await;
        for deleting in [true, false] {
            let id = Uuid::now_v7();
            let consumer = queue.consumer(id);
            if deleting {
                consumer.heartbeat(json!({}), None, Duration::from_secs(30)).await.unwrap();
            }
            let mut holder = pool.begin().await.unwrap();
            if deleting {
                sqlx::query("DELETE FROM pgqueue.workers WHERE id = $1").bind(id).execute(&mut *holder).await.unwrap();
            } else {
                sqlx::query("INSERT INTO pgqueue.workers (id, queue, expires_at) VALUES ($1, $2, now())")
                    .bind(id)
                    .bind(queue.name())
                    .execute(&mut *holder)
                    .await
                    .unwrap();
            }
            let renewal =
                tokio::spawn(async move { consumer.heartbeat(json!({}), None, Duration::from_secs(1)).await });
            wait_for_lock_waiter(
                &db,
                "%INSERT INTO pgqueue.workers%",
                "heartbeat did not wait for the competing writer",
            )
            .await;
            tokio::time::sleep(Duration::from_millis(15)).await;
            let released = sqlx::query_scalar::<_, jiff_sqlx::Timestamp>("SELECT clock_timestamp()")
                .fetch_one(&mut *holder)
                .await
                .unwrap()
                .to_jiff();
            if deleting {
                holder.commit().await.unwrap();
            } else {
                holder.rollback().await.unwrap();
            }
            renewal.await.unwrap().unwrap();
            let row = list_workers(&queue).await.into_iter().find(|w| w.id == id).unwrap();
            assert!(row.heartbeat_at >= released);
            assert!(row.expires_at >= released + SignedDuration::from_secs(1));
        }
    }
}

#[sqlx::test(migrations = "./migrations")]
async fn test_table_lock_waits_recheck_leases_and_start_clocks_after_release(pool: PgPool) {
    let db = TestDb::new(pool.clone()).await;
    let control_pool = crate::pool_with_max(&pool, 1).await;
    let control = TestDb::new(control_pool.clone()).await;

    // 1. Dequeue claim checks lease expiry and stamps `started_at`/`touched_at` after a table lock wait.
    {
        let queue = db.another_queue(|b| b.name("q9e-claim")).await;
        queue.enqueue_raw(new_job("delayed-claim", |_| {})).await.unwrap();
        let worker_id = Uuid::now_v7();
        let consumer = queue.consumer(worker_id);
        for expires in [true, false] {
            let ttl = if expires { Duration::from_millis(120) } else { Duration::from_secs(30) };
            let mut holder = pool.begin().await.unwrap();
            sqlx::query("LOCK TABLE pgqueue.jobs IN SHARE MODE").execute(&mut *holder).await.unwrap();
            consumer.heartbeat(json!({}), None, ttl).await.unwrap();
            let other = consumer.clone();
            let claim = tokio::spawn(async move { other.dequeue(1).await.unwrap() });
            wait_for_lock_waiter(&control, "%WITH claim_lock AS MATERIALIZED%", "dequeue did not block").await;
            if expires {
                tokio::time::sleep(ttl).await;
            }
            let released = sqlx::query_scalar::<_, jiff_sqlx::Timestamp>("SELECT clock_timestamp()")
                .fetch_one(&mut *holder)
                .await
                .unwrap()
                .to_jiff();
            holder.rollback().await.unwrap();
            let attempts = claim.await.unwrap();
            if expires {
                assert!(attempts.is_empty(), "the lease expired during the table lock wait");
                continue;
            }
            let row = attempts[0].job();
            assert!(row.started_at.unwrap() >= released);
            assert_eq!(row.started_at, row.touched_at);
            attempts[0].finish(JobStatus::Complete, None, None).await.unwrap();
        }
    }

    // 2. Sweep grace mark and recovery retry delay both start after a table lock wait.
    {
        let sweep_pool = crate::pool_with_max(&pool, 1).await;
        let sweep_db =
            TestDb::with(sweep_pool.clone(), |b| b.name("q9e-sweep").sweep_grace(Duration::from_secs(30))).await;
        let mut sweeper = sweep_db.queue.sweeper();
        let operations = pgqueue::SweepOperations { stuck_jobs: true, ..pgqueue::SweepOperations::NONE };
        // The first pair of passes prepares both writes on the only pooled connection.
        for warmup in [true, false] {
            let worker = Uuid::now_v7();
            sweep_db.queue.write_worker_lease(worker, json!({}), None, Duration::from_secs(60), true).await.unwrap();
            let id = sweep_db
                .queue
                .enqueue_raw(with_config("held-sweep", |config| {
                    config.max_attempts = 3;
                    config.timeout = Some(Duration::from_millis(20));
                    config.retry_delay = Duration::from_secs(30);
                }))
                .await
                .unwrap()
                .unwrap();
            sweep_db.queue.dequeue(1, worker).await.unwrap();
            backdate_job_liveness(&sweep_db, id).await;
            for mark in [true, false] {
                if !mark {
                    sqlx::query("DELETE FROM pgqueue.workers WHERE id = $1").bind(worker).execute(&pool).await.unwrap();
                }
                if warmup {
                    sweeper.sweep_operations(operations).await.unwrap();
                    continue;
                }
                let mut holder = pool.begin().await.unwrap();
                sqlx::query("LOCK TABLE pgqueue.jobs IN SHARE MODE").execute(&mut *holder).await.unwrap();
                let pattern = if mark { "%WITH markable AS (%" } else { "%WITH requested AS (%" };
                let sweep = tokio::spawn(async move {
                    sweeper.sweep_operations(operations).await.unwrap();
                    sweeper
                });
                wait_for_lock_waiter(&control, pattern, "sweep did not block on the write").await;
                let released = sqlx::query_scalar::<_, jiff_sqlx::Timestamp>("SELECT clock_timestamp()")
                    .fetch_one(&mut *holder)
                    .await
                    .unwrap()
                    .to_jiff();
                holder.rollback().await.unwrap();
                sweeper = sweep.await.unwrap();
                let row = sweep_db.queue.fetch_job(id).await.unwrap().unwrap();
                assert!(row.touched_at.unwrap() >= released);
                if !mark {
                    assert!(row.scheduled_at >= released + SignedDuration::from_secs(30));
                }
            }
        }
        sweeper.release().await;
        drop(sweep_db);
        sweep_pool.close().await;
    }

    drop(control);
    control_pool.close().await;
}

// ---------------------------------------------------------------------------
// Consumer, attempt drop, worker lease, pagination, and count tests
// ---------------------------------------------------------------------------

#[sqlx::test(migrations = "./migrations")]
async fn test_consumer_capabilities_fence_attempts_and_retry_pool_timeouts(pool: PgPool) {
    let db = TestDb::new(pool.clone()).await;

    // 1. Consumer heartbeat, dequeue, and finish use guarded capabilities.
    {
        let queue = db.another_queue(|b| b.name("q10a-basic")).await;
        let worker_id = Uuid::now_v7();
        let consumer = queue.consumer(worker_id);
        consumer
            .heartbeat(json!({"complete": 0}), Some(json!({"kind": "custom"})), Duration::from_secs(30))
            .await
            .unwrap();
        let id = queue.enqueue_raw(new_job("custom-consumer", |_| {})).await.unwrap().unwrap();

        let attempts = consumer.dequeue(1).await.unwrap();
        assert_eq!(attempts.len(), 1);
        let attempt = attempts.into_iter().next().unwrap();
        assert_eq!(attempt.job().id, id);
        assert_eq!(attempt.job().worker_id, Some(worker_id));
        assert!(attempt.finish(JobStatus::Complete, Some(json!("ok")), None).await.unwrap());

        let workers = list_workers(&queue).await;
        assert!(workers.iter().any(|worker| worker.id == worker_id));
        assert_eq!(queue.fetch_job(id).await.unwrap().unwrap().status, JobStatus::Complete);
    }

    // 2. `Attempt::finish` can retry cleanly after a pool acquire timeout.
    {
        // The same timeout bounds opening the pool's connection, which can take hundreds of milliseconds on a busy
        // machine.
        let constrained = PgPoolOptions::new()
            .max_connections(1)
            .acquire_timeout(Duration::from_secs(1))
            .connect_with(pool.connect_options().as_ref().clone())
            .await
            .unwrap();
        let constrained_db = TestDb::with(constrained.clone(), |b| b.name("q10a-timeout")).await;
        let id = constrained_db.queue.enqueue_raw(new_job("retry-finish", |_| {})).await.unwrap().unwrap();
        let attempt = leased_consumer(&constrained_db.queue, Uuid::now_v7())
            .await
            .dequeue(1)
            .await
            .unwrap()
            .into_iter()
            .next()
            .unwrap();

        let connection = constrained_db.pool.acquire().await.unwrap();
        assert!(matches!(
            attempt.finish(JobStatus::Complete, Some(json!("ok")), None).await,
            Err(Error::Db(sqlx::Error::PoolTimedOut))
        ));
        drop(connection);

        assert!(attempt.finish(JobStatus::Complete, Some(json!("ok")), None).await.unwrap());
        assert_eq!(constrained_db.queue.fetch_job(id).await.unwrap().unwrap().status, JobStatus::Complete);
        drop(constrained_db);
        constrained.close().await;
    }

    // 3. Refused `Attempt::retry` leaves the attempt finishable.
    {
        let queue = db.another_queue(|b| b.name("q10a-retry-refusal")).await;
        let id = queue
            .enqueue_raw(with_config("refused-retry", |config| {
                config.max_attempts = 1;
            }))
            .await
            .unwrap()
            .unwrap();
        let attempt =
            leased_consumer(&queue, Uuid::now_v7()).await.dequeue(1).await.unwrap().into_iter().next().unwrap();

        assert!(!attempt.retry("attempt failed").await.unwrap());
        assert!(attempt.finish(JobStatus::Failed, None, Some("attempt failed")).await.unwrap());
        assert_eq!(queue.fetch_job(id).await.unwrap().unwrap().status, JobStatus::Failed);
    }

    // 4. `Attempt::retry` converts a sweeper recovery request into its retry, while refusing a user abort.
    {
        let queue = db.another_queue(|b| b.name("q10a-swept-retry")).await;
        let id = queue
            .enqueue_raw(with_config("consumer-swept", |config| {
                config.max_attempts = 3;
                config.timeout = Some(Duration::from_millis(20));
            }))
            .await
            .unwrap()
            .unwrap();
        let consumer = leased_consumer(&queue, Uuid::now_v7()).await;
        let attempt = consumer.dequeue(1).await.unwrap().into_iter().next().unwrap();
        backdate_job_liveness(&db, id).await;
        let mut sweeper = queue.sweeper();
        sweeper.sweep().await.unwrap();
        sweeper.release().await;
        assert_eq!(queue.fetch_job(id).await.unwrap().unwrap().status, JobStatus::Aborting);

        assert!(attempt.retry("failed: handler error").await.unwrap(), "a recovery request is a retry request");
        let row = queue.fetch_job(id).await.unwrap().unwrap();
        assert_eq!(row.status, JobStatus::Queued);
        assert_eq!(row.attempts, 1);
        assert_eq!(row.error.as_deref(), Some("failed: handler error"), "the consumer's reason replaces the marker");
        assert_eq!(row.result, None, "the marker pair must not survive the requeue");

        let attempt = consumer.dequeue(1).await.unwrap().into_iter().next().unwrap();
        assert!(queue.abort_job(id, "operator").await.unwrap());
        assert!(!attempt.retry("failed: too late").await.unwrap(), "a user abort must not be resurrected");
        assert!(attempt.finish(JobStatus::Aborted, None, None).await.unwrap(), "the abort is acknowledged instead");
        assert_eq!(queue.fetch_job(id).await.unwrap().unwrap().status, JobStatus::Aborted);
    }

    // 5. A consumer attempt cannot finish a newer attempt after sweeper recovery.
    {
        let queue = db.another_queue(|b| b.name("q10a-fenced")).await;
        let id = queue
            .enqueue_raw(with_config("fenced-consumer", |config| {
                config.max_attempts = 2;
                config.timeout = Some(Duration::from_millis(10));
            }))
            .await
            .unwrap()
            .unwrap();
        let first_worker = Uuid::now_v7();
        let first = leased_consumer(&queue, first_worker).await.dequeue(1).await.unwrap().into_iter().next().unwrap();
        backdate_job_liveness(&db, id).await;
        crate::expire_worker(&db, first_worker).await;
        let mut sweeper = queue.sweeper();
        let report = sweeper.sweep().await.unwrap();
        assert_eq!(report.cancelling, vec![id]);
        assert_eq!(report.swept, vec![id]);
        sweeper.release().await;

        let second =
            leased_consumer(&queue, Uuid::now_v7()).await.dequeue(1).await.unwrap().into_iter().next().unwrap();
        assert_eq!(second.job().attempts, 2);
        assert!(!first.finish(JobStatus::Complete, Some(json!("stale")), None).await.unwrap());
        assert!(second.finish(JobStatus::Complete, Some(json!("fresh")), None).await.unwrap());
    }

    // 6. Nor can it finish a newer attempt that the same consumer claimed.
    {
        let queue = db.another_queue(|b| b.name("q10a-reclaimed")).await;
        let id = queue.enqueue_raw(with_config("reclaimed", |config| config.max_attempts = 2)).await.unwrap().unwrap();
        let consumer = leased_consumer(&queue, Uuid::now_v7()).await;
        let first = consumer.dequeue(1).await.unwrap().remove(0);
        assert!(first.retry("again").await.unwrap());
        let second = consumer.dequeue(1).await.unwrap().remove(0);
        assert!(!first.finish(JobStatus::Complete, Some(json!("stale")), None).await.unwrap());
        assert_eq!(queue.fetch_job(id).await.unwrap().unwrap().status, JobStatus::Running);
        assert!(second.finish(JobStatus::Complete, Some(json!("fresh")), None).await.unwrap());
    }

    // 7. Consumer dequeue claims nothing without a live lease.
    {
        let queue = db.another_queue(|b| b.name("q10a-leaseless")).await;
        queue.enqueue_raw(new_job("leaseless-consumer", |_| {})).await.unwrap().unwrap();
        let attempts = queue.consumer(Uuid::now_v7()).dequeue(10).await.unwrap();
        assert!(attempts.is_empty());
        assert_eq!(queue.counts().await.unwrap().queued, 1);

        let attempts = leased_consumer(&queue, Uuid::now_v7()).await.dequeue(10).await.unwrap();
        assert_eq!(attempts.len(), 1);
    }

    // 8. Raw-protocol stale attempts cannot finish or retry newer ones.
    {
        let queue = db.another_queue(|b| b.name("q10a-stale")).await;
        queue
            .enqueue_raw(with_config("dup", |c| {
                c.max_attempts = 3;
                c.timeout = Some(Duration::from_millis(20));
            }))
            .await
            .unwrap()
            .unwrap();
        let attempt_a = queue.dequeue(1, Uuid::now_v7()).await.unwrap().remove(0);
        backdate_job_liveness(&db, attempt_a.id).await;

        let mut sweeper = queue.sweeper();
        sweeper.sweep().await.unwrap();
        sweeper.sweep().await.unwrap();
        sweeper.release().await;
        let attempt_b = queue.dequeue(1, Uuid::now_v7()).await.unwrap().remove(0);
        assert_eq!(attempt_b.id, attempt_a.id);
        assert_eq!(attempt_b.attempts, 2);

        assert!(
            !queue.finish(&attempt_a, JobStatus::Complete, Some(json!("stale")), None).await.unwrap(),
            "stale finish must be refused"
        );
        assert!(!queue.retry(&attempt_a, "stale").await.unwrap(), "stale retry must be refused");
        let row = queue.fetch_job(attempt_a.id).await.unwrap().unwrap();
        assert_eq!(row.status, JobStatus::Running, "attempt 2 still owns the row");
        assert_eq!(row.attempts, 2);
        assert!(row.result.is_none());

        assert!(queue.finish(&attempt_b, JobStatus::Complete, Some(json!("fresh")), None).await.unwrap());
    }

    // 9. A user-aborted claim is settled as `aborted` by the unacknowledged-claim resolver (while sweeper-marked
    //    claims are requeued).
    {
        let queue = db.another_queue(|b| b.name("q10a-user-abort")).await;
        let worker_id = Uuid::now_v7();
        queue.write_worker_lease(worker_id, json!({}), None, Duration::from_secs(300), true).await.unwrap();

        let mut ids = Vec::new();
        for tag in ["user", "swept"] {
            ids.push(
                queue
                    .enqueue_raw(new_job("stranded", |job| {
                        job.dedupe_key = Some(format!("stranded-{tag}"));
                        job.config.max_attempts = 3;
                        job.config.timeout = None;
                    }))
                    .await
                    .unwrap()
                    .unwrap(),
            );
        }
        let claimed = queue.dequeue(2, worker_id).await.unwrap();
        assert_eq!(claimed.len(), 2);

        assert!(queue.abort_job(ids[0], "operator asked").await.unwrap());
        sqlx::query(
            r#"UPDATE pgqueue.jobs
               SET status = 'aborting', error = 'swept', result = '"pgqueue:swept"', touched_at = now()
               WHERE id = $1"#,
        )
        .bind(ids[1])
        .execute(&pool)
        .await
        .unwrap();

        let claims: Vec<_> = claimed.iter().map(|job| (job.id, job.attempts, job.started_at)).collect();
        pgqueue::__test_support::requeue_unacknowledged_claims(&queue, worker_id, &claims).await.unwrap();

        let user = queue.fetch_job(ids[0]).await.unwrap().unwrap();
        assert_eq!(user.status, JobStatus::Aborted, "the user-aborted claim was left stranded");
        assert_eq!(user.error.as_deref(), Some("operator asked"), "the operator's reason must survive");
        let control = queue.fetch_job(ids[1]).await.unwrap().unwrap();
        assert_eq!(control.status, JobStatus::Queued, "the sweeper-marked claim must still be given back");

        assert!(
            queue
                .enqueue_raw(new_job("stranded", |job| job.dedupe_key = Some("stranded-user".to_string())))
                .await
                .unwrap()
                .is_some(),
            "the settled row must release its dedupe key"
        );
    }
}

/// A consumer's thread may run its own short-lived runtime, and one that ends drops its tasks. The recovery of a claim
/// lost there, whether its COMMIT was cut off or its attempt was dropped, moves on to a runtime that is still running.
#[sqlx::test(migrations = "./migrations")]
async fn test_claims_lost_around_a_short_lived_runtime_are_recovered(pool: PgPool) {
    let db = TestDb::new(pool.clone()).await;
    let consumer = leased_consumer(&db.queue, Uuid::now_v7()).await;
    let short_lived = || tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
    let recovered = async |id: Uuid, status: JobStatus, message: &str| {
        let queue = db.queue.clone();
        wait_until(Duration::from_secs(10), Duration::from_millis(10), message, move || {
            let queue = queue.clone();
            async move { queue.fetch_job(id).await.unwrap().unwrap().status == status }
        })
        .await;
    };
    for (dequeued_inside, dropped_inside) in [(false, true), (true, false), (true, true)] {
        let id = db.queue.enqueue_raw(with_config("dropped", |config| config.max_attempts = 1)).await.unwrap().unwrap();
        let outside = if dequeued_inside { None } else { Some(consumer.dequeue(1).await.unwrap()) };
        let consumer = consumer.clone();
        // Off this runtime's threads, so a drop there has no runtime of its own either.
        let (done, dropped) = tokio::sync::oneshot::channel();
        std::thread::spawn(move || {
            let runtime = short_lived();
            let attempts = outside.unwrap_or_else(|| runtime.block_on(consumer.dequeue(1)).unwrap());
            assert_eq!(attempts.len(), 1);
            if dropped_inside {
                runtime.block_on(async move { drop(attempts) });
            } else {
                drop(runtime);
                drop(attempts);
            }
            done.send(()).unwrap();
        });
        dropped.await.unwrap();
        let message = format!("not recovered: dequeued inside {dequeued_inside}, dropped inside {dropped_inside}");
        recovered(id, JobStatus::Aborted, &message).await;
    }

    // Connected in one that has ended, the queue is no help, but the attempt was dequeued in this one.
    let connecting = pool.clone();
    let connect = move || short_lived().block_on(Queue::builder("postgres://unused").pool(connecting).connect());
    let queue = tokio::task::spawn_blocking(connect).await.unwrap().unwrap();
    let id = queue.enqueue_raw(with_config("dropped", |config| config.max_attempts = 1)).await.unwrap().unwrap();
    let attempts = queue.consumer(consumer.worker_id()).dequeue(1).await.unwrap();
    assert_eq!(attempts.len(), 1);
    let (done, dropped) = tokio::sync::oneshot::channel();
    std::thread::spawn(move || {
        drop(attempts);
        done.send(()).unwrap();
    });
    dropped.await.unwrap();
    recovered(id, JobStatus::Aborted, "not recovered: connected in a runtime that has ended").await;

    // With no runtime left at all, the log says whose claim waits for its lease to expire.
    db.queue.enqueue_raw(with_config("dropped", |_| {})).await.unwrap().unwrap();
    let (connecting, worker_id) = (pool.clone(), consumer.worker_id());
    let (done, warned) = tokio::sync::oneshot::channel();
    std::thread::spawn(move || {
        let runtime = short_lived();
        let attempts = runtime.block_on(async {
            let queue = Queue::builder("postgres://unused").pool(crate::pool_with_max(&connecting, 1).await);
            queue.connect().await.unwrap().consumer(worker_id).dequeue(1).await.unwrap()
        });
        assert_eq!(attempts.len(), 1);
        drop(runtime);
        let (workers, _recording) = crate::RecordedEvents::start("worker.id");
        drop(attempts);
        done.send(workers.matching("")).unwrap();
    });
    assert_eq!(warned.await.unwrap(), [worker_id.to_string()]);

    let id = db.queue.enqueue_raw(with_config("cut-off", |config| config.max_attempts = 1)).await.unwrap().unwrap();
    let job = pgqueue::__test_support::dequeue(&db.queue, 1, consumer.worker_id()).await.unwrap().remove(0);
    // The recovery is under way, waiting for this lock, when its runtime ends.
    let lock = hold_row_lock(&pool, id).await;
    let queue = db.queue.clone();
    tokio::task::spawn_blocking(move || {
        short_lived().block_on(async {
            pgqueue::__test_support::drop_armed_dequeue_claim_guard(
                &queue,
                consumer.worker_id(),
                &[(job.id, job.attempts, job.started_at)],
            );
            tokio::time::sleep(Duration::from_millis(300)).await;
        });
    })
    .await
    .unwrap();
    lock.rollback().await.unwrap();
    recovered(id, JobStatus::Queued, "the cut-off claim was not recovered").await;
}

/// Dropping an unsettled [`pgqueue::Attempt`] recovers the job (both on and off the Tokio runtime), while dropping a
/// settled attempt or one whose abort was refused spawns no background resolver at all. Unsettled subcases finish and
/// wait for their recovery stats before `RecordedEvents` starts for the settled subcases.
#[sqlx::test(migrations = "./migrations")]
async fn test_dropping_consumer_attempts_recovers_only_unsettled_claims(pool: PgPool) {
    let db = TestDb::new(pool.clone()).await;

    // 1. Unsettled drops on-runtime cover exhausted (aborted), retryable (requeued), and DeleteImmediately (deleted).
    {
        let queue = db.another_queue(|b| b.name("q10b-unsettled")).await;
        let consumer = leased_consumer(&queue, Uuid::now_v7()).await;

        let exhausted = queue
            .enqueue_raw(with_config("dropped-exhausted", |config| config.max_attempts = 1))
            .await
            .unwrap()
            .unwrap();
        let attempt = consumer.dequeue(1).await.unwrap().into_iter().next().unwrap();
        assert_eq!(attempt.job().id, exhausted);
        drop(attempt);

        let row =
            wait_for_some(Duration::from_secs(10), Duration::from_millis(10), "dropped attempt was not aborted", {
                let queue = queue.clone();
                move || {
                    let queue = queue.clone();
                    async move { queue.fetch_job(exhausted).await.unwrap().filter(|row| row.status.is_terminal()) }
                }
            })
            .await;
        assert_eq!(row.status, JobStatus::Aborted);
        assert_eq!(row.error.as_deref(), Some("attempt dropped without settlement"));
        wait_for_recovery_stats(&queue, 0, 1).await;

        let retryable = queue
            .enqueue_raw(with_config("dropped-retryable", |config| config.max_attempts = 2))
            .await
            .unwrap()
            .unwrap();
        let attempt = consumer.dequeue(1).await.unwrap().into_iter().next().unwrap();
        assert_eq!(attempt.job().id, retryable);
        assert_eq!(attempt.job().attempts, 1);
        drop(attempt);

        let row =
            wait_for_some(Duration::from_secs(10), Duration::from_millis(10), "dropped attempt was not requeued", {
                let queue = queue.clone();
                move || {
                    let queue = queue.clone();
                    async move { queue.fetch_job(retryable).await.unwrap().filter(|row| row.status == JobStatus::Queued) }
                }
            })
            .await;
        assert_eq!(row.attempts, 1);
        assert_eq!(row.max_attempts, 2);
        assert_eq!(row.worker_id, None);
        assert_eq!(row.error.as_deref(), Some("attempt dropped without settlement"));
        wait_for_recovery_stats(&queue, 1, 1).await;

        // Drain the requeued job so the next dequeue picks up `ephemeral`.
        let attempt = consumer.dequeue(1).await.unwrap().into_iter().next().unwrap();
        assert_eq!(attempt.job().id, retryable);
        assert!(attempt.finish(JobStatus::Complete, None, None).await.unwrap());

        let ephemeral = queue
            .enqueue_raw(with_config("dropped-ephemeral", |config| {
                config.max_attempts = 1;
                config.failed_retention = JobRetention::DeleteImmediately;
            }))
            .await
            .unwrap()
            .unwrap();
        let attempt = consumer.dequeue(1).await.unwrap().into_iter().next().unwrap();
        assert_eq!(attempt.job().id, ephemeral);
        drop(attempt);

        wait_until(
            Duration::from_secs(10),
            Duration::from_millis(10),
            "dropped immediate-delete attempt was not deleted",
            {
                let queue = queue.clone();
                move || {
                    let queue = queue.clone();
                    async move { queue.fetch_job(ephemeral).await.unwrap().is_none() }
                }
            },
        )
        .await;
        wait_for_recovery_stats(&queue, 1, 2).await;
    }

    // 2. Dropping an unsettled attempt on a plain OS thread off the Tokio runtime still recovers the job.
    {
        let queue = db.another_queue(|b| b.name("q10b-off-runtime")).await;
        let consumer = leased_consumer(&queue, Uuid::now_v7()).await;
        let id = queue
            .enqueue_raw(new_job("dropped-off-runtime", |job| {
                job.dedupe_key = Some("dropped-off-runtime".to_string());
                job.config.max_attempts = 1;
                job.config.timeout = None;
            }))
            .await
            .unwrap()
            .unwrap();
        let attempt = consumer.dequeue(1).await.unwrap().into_iter().next().unwrap();
        assert_eq!(attempt.job().id, id);
        assert_eq!(attempt.job().timeout(), None);

        std::thread::spawn(move || {
            assert!(tokio::runtime::Handle::try_current().is_err());
            drop(attempt);
        })
        .join()
        .unwrap();

        let row = wait_for_some(
            Duration::from_secs(10),
            Duration::from_millis(10),
            "attempt dropped off the runtime was not aborted",
            {
                let queue = queue.clone();
                move || {
                    let queue = queue.clone();
                    async move { queue.fetch_job(id).await.unwrap().filter(|row| row.status == JobStatus::Aborted) }
                }
            },
        )
        .await;
        assert_eq!(row.error.as_deref(), Some("attempt dropped without settlement"));
        wait_for_recovery_stats(&queue, 0, 1).await;

        let replacement = queue
            .enqueue_raw(new_job("dropped-off-runtime", |job| {
                job.dedupe_key = Some("dropped-off-runtime".to_string());
            }))
            .await
            .unwrap()
            .unwrap();
        assert_ne!(replacement, id, "recovery must release the terminal job's dedupe key");
    }

    // 3 & 4. Dropping a settled attempt or an attempt whose abort was refused spawns no recovery resolver.
    {
        let q_settled = db.another_queue(|b| b.name("q10b-settled")).await;
        let settled_id = q_settled
            .enqueue_raw(with_config("dropped-settled", |config| config.max_attempts = 3))
            .await
            .unwrap()
            .unwrap();
        let settled_attempt =
            leased_consumer(&q_settled, Uuid::now_v7()).await.dequeue(1).await.unwrap().into_iter().next().unwrap();
        assert!(settled_attempt.finish(JobStatus::Complete, Some(json!("done")), None).await.unwrap());

        let q_refused = db.another_queue(|b| b.name("q10b-refused-abort")).await;
        let refused_id = q_refused
            .enqueue_raw(with_config("refused-abort", |config| {
                config.max_attempts = 2;
                config.timeout = Some(Duration::from_millis(10));
            }))
            .await
            .unwrap()
            .unwrap();
        let worker = Uuid::now_v7();
        let refused_attempt =
            leased_consumer(&q_refused, worker).await.dequeue(1).await.unwrap().into_iter().next().unwrap();
        backdate_job_liveness(&db, refused_id).await;
        crate::expire_worker(&db, worker).await;
        let mut sweeper = q_refused.sweeper();
        assert_eq!(sweeper.sweep().await.unwrap().swept, vec![refused_id]);
        sweeper.release().await;
        assert!(!refused_attempt.finish(JobStatus::Complete, Some(json!("late")), None).await.unwrap());
        assert!(!refused_attempt.finish(JobStatus::Aborted, None, None).await.unwrap());

        let (recorded, guard) = RecordedEvents::start("message");
        drop(settled_attempt);
        drop(refused_attempt);
        tokio::time::sleep(Duration::from_millis(100)).await;
        drop(guard);

        let resolver_logs = recorded.matching("dropped");
        assert!(resolver_logs.is_empty(), "a settled or refused-abort attempt spawned recovery: {resolver_logs:?}");

        let settled_row = q_settled.fetch_job(settled_id).await.unwrap().unwrap();
        assert_eq!(settled_row.status, JobStatus::Complete);
        assert_eq!(settled_row.result, Some(json!("done")));
        assert_eq!(settled_row.attempts, 1);
        assert_eq!(q_settled.stats().complete, 1);
        assert_eq!(q_settled.stats().retried, 0);
        assert_eq!(q_settled.stats().aborted, 0);

        let refused_row = q_refused.fetch_job(refused_id).await.unwrap().unwrap();
        assert_eq!(refused_row.status, JobStatus::Queued);
        assert_eq!(refused_row.attempts, 1);
    }
}

#[sqlx::test(migrations = "./migrations")]
async fn test_worker_leases_paginate_stably_and_isolate_queues_by_name(pool: PgPool) {
    let db = TestDb::new(pool.clone()).await;

    // 1. Worker info appears while unexpired and disappears when TTL is set to zero.
    {
        let queue = db.another_queue(|b| b.name("q10c-ttl")).await;
        let worker = Uuid::now_v7();
        queue
            .write_worker_info(worker, json!({"complete": 3}), Some(json!({"host": "test"})), Duration::from_secs(60))
            .await
            .unwrap();

        let workers = list_workers(&queue).await;
        assert_eq!(workers.len(), 1);
        assert_eq!(workers[0].id, worker);
        assert_eq!(workers[0].stats, json!({"complete": 3}));
        assert_eq!(workers[0].metadata, Some(json!({"host": "test"})));

        queue.write_worker_info(worker, json!({}), None, Duration::ZERO).await.unwrap();
        assert!(list_workers(&queue).await.is_empty());
    }

    // 2. `workers_page` is bounded, uses a stable cursor across tied `started_at`, and validates filters.
    {
        let queue = db.another_queue(|b| b.name("q10c-page")).await;
        let mut expected = Vec::new();
        for index in 0..26 {
            let id = Uuid::now_v7();
            expected.push(id);
            queue.write_worker_info(id, json!({"index": index}), None, Duration::from_secs(60)).await.unwrap();
        }
        sqlx::query("UPDATE pgqueue.workers SET started_at = date_trunc('second', clock_timestamp()) WHERE queue = $1")
            .bind(queue.name())
            .execute(&pool)
            .await
            .unwrap();
        expected.sort_unstable();

        assert_eq!(queue.workers_page(WorkerFilter::default()).await.unwrap().len(), 25);

        let mut actual = Vec::new();
        let mut after = None;
        loop {
            let page = queue.workers_page(WorkerFilter { limit: Some(7), after }).await.unwrap();
            if page.is_empty() {
                break;
            }
            after = page.last().map(WorkerCursor::from);
            actual.extend(page.into_iter().map(|worker| worker.id));
        }
        assert_eq!(actual, expected);

        for limit in [0, 101] {
            assert!(matches!(
                queue.workers_page(WorkerFilter { limit: Some(limit), after: None }).await,
                Err(Error::Config(_))
            ));
        }
        let below_range = WorkerCursor { started_at: "-009990-01-01T00:00:00Z".parse().unwrap(), id: Uuid::now_v7() };
        assert!(matches!(
            queue.workers_page(WorkerFilter { limit: None, after: Some(below_range) }).await,
            Err(Error::Config(_))
        ));
    }

    // 3. Worker lease INSERT honors `accepting`, UPDATE leaves `accepting` intact, and consumer heartbeat reopens.
    {
        let queue = db.another_queue(|b| b.name("q10c-closed")).await;
        let accepting = |id: Uuid| {
            let pool = pool.clone();
            async move {
                sqlx::query_scalar::<_, bool>("SELECT accepting FROM pgqueue.workers WHERE id = $1")
                    .bind(id)
                    .fetch_optional(&pool)
                    .await
                    .unwrap()
            }
        };
        queue.enqueue_raw(new_job("drainable", |_| {})).await.unwrap();

        let closed = Uuid::now_v7();
        queue.write_worker_lease(closed, json!({}), None, Duration::from_secs(60), false).await.unwrap();
        assert_eq!(accepting(closed).await, Some(false));

        let open = Uuid::now_v7();
        queue.write_worker_lease(open, json!({}), None, Duration::from_secs(60), true).await.unwrap();
        assert_eq!(accepting(open).await, Some(true));

        let workers = list_workers(&queue).await;
        assert!(workers.iter().any(|worker| worker.id == closed));
        assert!(
            queue.consumer(closed).dequeue(1).await.unwrap().is_empty(),
            "a closed lease must not satisfy the intake check"
        );

        queue.write_worker_lease(closed, json!({}), None, Duration::from_secs(60), true).await.unwrap();
        assert_eq!(accepting(closed).await, Some(false));
        queue.write_worker_lease(open, json!({}), None, Duration::from_secs(60), false).await.unwrap();
        assert_eq!(accepting(open).await, Some(true));

        queue.write_worker_info(closed, json!({}), None, Duration::from_secs(60)).await.unwrap();
        assert_eq!(accepting(closed).await, Some(true));
    }

    // 4. Queues are strictly isolated by name across dequeue, counts, id lookups, finalization, and worker info.
    {
        let queue = db.another_queue(|b| b.name("q10c-iso-a")).await;
        let other = db.another_queue(|b| b.name("q10c-iso-b")).await;

        let id = queue.enqueue_raw(new_job("j", |_| {})).await.unwrap().unwrap();
        assert!(other.dequeue(10, Uuid::now_v7()).await.unwrap().is_empty());
        assert_eq!(other.counts().await.unwrap().queued, 0);
        assert_eq!(queue.counts().await.unwrap().queued, 1);

        assert!(other.fetch_job(id).await.unwrap().is_none());
        assert!(!other.abort_job(id, "cross-queue").await.unwrap());
        assert!(!other.retry_job(id, "cross-queue").await.unwrap());

        let active = queue.dequeue(1, Uuid::now_v7()).await.unwrap().remove(0);
        assert!(matches!(other.retry(&active, "cross-queue").await, Err(Error::Config(_))));
        assert!(matches!(
            other.finish(&active, JobStatus::Complete, Some(json!(null)), None).await,
            Err(Error::Config(_))
        ));
        assert_eq!(queue.fetch_job(id).await.unwrap().unwrap().status, JobStatus::Running);

        let worker_id = Uuid::now_v7();
        queue.write_worker_info(worker_id, json!({"owner": "a"}), None, Duration::from_secs(5)).await.unwrap();
        let err =
            other.write_worker_info(worker_id, json!({"owner": "b"}), None, Duration::from_secs(5)).await.unwrap_err();
        assert!(matches!(err, Error::Config(_)), "{err}");
        assert!(list_workers(&other).await.is_empty());
    }

    // 5. `Consumer::heartbeat` is refused when the worker ID belongs to another queue.
    {
        let alpha = db.another_queue(|b| b.name("q10c-hb-alpha")).await;
        let beta = db.another_queue(|b| b.name("q10c-hb-beta")).await;
        let worker_id = Uuid::now_v7();
        let ttl = Duration::from_secs(30);

        alpha
            .consumer(worker_id)
            .heartbeat(json!({ "queue": "alpha" }), None, ttl)
            .await
            .expect("the first queue takes the id");

        let error = beta
            .consumer(worker_id)
            .heartbeat(json!({ "queue": "beta" }), None, ttl)
            .await
            .expect_err("a second queue must not adopt a live worker id");
        match error {
            Error::Config(message) => {
                assert!(
                    message.contains("already belongs to a different queue")
                        && message.contains(&worker_id.to_string()),
                    "{message}"
                );
            }
            other => panic!("a cross-queue worker id must be a config error: {other}"),
        }

        let rows = sqlx::query("SELECT queue, stats FROM pgqueue.workers WHERE id = $1")
            .bind(worker_id)
            .fetch_all(&pool)
            .await
            .unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].get::<String, _>("queue"), alpha.name());
        assert_eq!(
            rows[0].get::<serde_json::Value, _>("stats"),
            json!({ "queue": "alpha" }),
            "the refused heartbeat must not have written anything"
        );
    }
}

#[sqlx::test(migrations = "./migrations")]
async fn test_jobs_pages_paginate_and_purge_deletes_only_matching_queued_rows(pool: PgPool) {
    let db = TestDb::new(pool.clone()).await;

    // 1. `jobs_page` filters by status and name and paginates with a cursor.
    {
        let queue = db.another_queue(|b| b.name("q11a-page")).await;
        for i in 0..3 {
            queue.enqueue_raw(new_job("alpha", |j| j.payload = json!(i))).await.unwrap();
        }
        queue.enqueue_raw(new_job("beta", |_| {})).await.unwrap();
        queue.dequeue(1, Uuid::now_v7()).await.unwrap();

        let all = queue.jobs_page(JobFilter::default()).await.unwrap();
        assert_eq!(all.len(), 4);

        let queued =
            queue.jobs_page(JobFilter { status: Some(JobStatus::Queued), ..Default::default() }).await.unwrap();
        assert_eq!(queued.len(), 3);

        let alphas = queue.jobs_page(JobFilter { name: Some("alpha".into()), ..Default::default() }).await.unwrap();
        assert_eq!(alphas.len(), 3);

        let page = queue
            .jobs_page(JobFilter { limit: Some(2), before: Some(JobCursor::from(&all[2])), ..Default::default() })
            .await
            .unwrap();
        assert_eq!(page.len(), 1, "cursor past the first three");
    }

    // 2. Filtered pages merge kinds and statuses cleanly at tied timestamps.
    {
        let queue = db.another_queue(|b| b.name("q11a-tied")).await;
        sqlx::query(
            "INSERT INTO pgqueue.jobs (queue, name, kind, status, enqueued_at)
             SELECT $1, name, kind, status, now()
             FROM unnest(ARRAY['wanted','other']) AS name
             CROSS JOIN unnest(ARRAY['job','cron']) AS kind
             CROSS JOIN unnest(ARRAY['complete','failed','queued']) AS status",
        )
        .bind(queue.name())
        .execute(&pool)
        .await
        .unwrap();
        let all = queue.jobs_page(JobFilter::default()).await.unwrap();
        for (name, status) in [
            (Some("wanted"), None),
            (None, Some(JobStatus::Failed)),
            (Some("wanted"), Some(JobStatus::Queued)),
        ] {
            let mut filter = JobFilter { name: name.map(str::to_owned), status, limit: Some(1), before: None };
            for expected in all.iter().filter(|job| {
                name.is_none_or(|name| job.name == name) && status.is_none_or(|status| job.status == status)
            }) {
                let page = queue.jobs_page(filter.clone()).await.unwrap();
                assert_eq!(page.len(), 1);
                assert_eq!(page[0].id, expected.id);
                filter.before = Some(JobCursor::from(&page[0]));
            }
            assert!(queue.jobs_page(filter).await.unwrap().is_empty());
        }
    }

    // 3. `jobs_page` orders reused dedupe keys by latest enqueue.
    {
        let queue = db.another_queue(|b| b.name("q11a-dedupe")).await;
        let deduplicated = || {
            new_job("deduplicated", |job| {
                job.dedupe_key = Some("key".into());
            })
        };
        let first_id = queue.enqueue_raw(deduplicated()).await.unwrap().unwrap();
        let active = queue.dequeue(1, Uuid::now_v7()).await.unwrap().remove(0);
        queue.finish(&active, JobStatus::Complete, None, None).await.unwrap();

        let newer_id = queue.enqueue_raw(new_job("plain", |_| {})).await.unwrap().unwrap();
        sqlx::query(
            "UPDATE pgqueue.jobs SET enqueued_at = now() - interval '1 second' \
             WHERE id IN ($1, $2)",
        )
        .bind(first_id)
        .bind(newer_id)
        .execute(&pool)
        .await
        .unwrap();
        let latest_id = queue.enqueue_raw(deduplicated()).await.unwrap().unwrap();
        assert_ne!(latest_id, first_id);

        let jobs = queue.jobs_page(JobFilter::default()).await.unwrap();
        assert_eq!(jobs[0].id, latest_id, "new occurrence is the newest activity");
    }

    // 4. `purge_queued_jobs` deletes only queued rows of its queue, skips locked rows, and honors limits.
    {
        let queue = db.another_queue(|b| b.name("q11a-purge")).await;
        let other = db.another_queue(|b| b.name("q11a-purge-other")).await;
        let running = queue.enqueue_raw(new_job("a", |_| {})).await.unwrap().unwrap();
        let queued_a = queue.enqueue_raw(new_job("a", |_| {})).await.unwrap().unwrap();
        let scheduled_a = queue
            .enqueue_raw(new_job("a", |job| {
                job.scheduled_at = Some(Timestamp::now() + SignedDuration::from_secs(3600))
            }))
            .await
            .unwrap()
            .unwrap();
        for _ in 0..2 {
            queue.enqueue_raw(new_job("b", |_| {})).await.unwrap();
        }
        let elsewhere = other.enqueue_raw(new_job("a", |_| {})).await.unwrap().unwrap();
        assert_eq!(queue.dequeue(1, Uuid::now_v7()).await.unwrap()[0].id, running);

        assert!(matches!(queue.purge_queued_jobs(None, 0).await.unwrap_err(), Error::Config(_)));
        assert_eq!(queue.purge_queued_jobs(Some("a"), 1).await.unwrap(), 1, "bounded by the limit");
        assert!(queue.fetch_job(queued_a).await.unwrap().is_none(), "the oldest due row goes first");
        assert_eq!(queue.purge_queued_jobs(Some("a"), 10).await.unwrap(), 1, "a scheduled job is a queued job");
        assert!(queue.fetch_job(scheduled_a).await.unwrap().is_none());
        assert_eq!(
            queue.fetch_job(running).await.unwrap().unwrap().status,
            JobStatus::Running,
            "attempts are untouched"
        );
        assert_eq!(queue.purge_queued_jobs(None, 10).await.unwrap(), 2, "no name purges every name");
        assert_eq!(queue.purge_queued_jobs(None, 10).await.unwrap(), 0);
        assert_eq!(
            other.fetch_job(elsewhere).await.unwrap().unwrap().status,
            JobStatus::Queued,
            "other queues are untouched"
        );

        let locked = other.enqueue_raw(new_job("b", |_| {})).await.unwrap().unwrap();
        let claim = hold_row_lock(&pool, locked).await;
        let purged = tokio::time::timeout(Duration::from_secs(5), other.purge_queued_jobs(Some("b"), 10))
            .await
            .expect("purge must not wait on a locked row")
            .unwrap();
        assert_eq!(purged, 0);
        claim.rollback().await.unwrap();
        assert_eq!(other.purge_queued_jobs(Some("b"), 10).await.unwrap(), 1);
    }
}

#[sqlx::test(migrations = "./migrations")]
async fn test_counts_isolate_queues_and_track_oldest_ready_timestamps(pool: PgPool) {
    let db = TestDb::new(pool.clone()).await;

    // 1. All five counters are scoped to one queue, include retained failed/aborted, and ignore completed jobs.
    {
        let queue = db.another_queue(|b| b.name("q11b-scoped")).await;
        let empty = db.another_queue(|b| b.name("q11b-empty")).await;
        let worker = Uuid::now_v7();

        for (name, status) in [("done", JobStatus::Complete), ("boom", JobStatus::Failed)] {
            queue.enqueue_raw(new_job(name, |_| {})).await.unwrap();
            let claimed = queue.dequeue(1, worker).await.unwrap();
            assert_eq!(claimed.len(), 1);
            assert!(queue.finish(&claimed[0], status, None, Some("scoped")).await.unwrap());
        }

        let stopping = queue.enqueue_raw(new_job("stopping", |_| {})).await.unwrap().unwrap();
        assert_eq!(queue.dequeue(1, worker).await.unwrap().len(), 1);
        assert!(queue.abort_job(stopping, "scoped").await.unwrap());

        queue.enqueue_raw(new_job("busy", |_| {})).await.unwrap();
        assert_eq!(queue.dequeue(1, worker).await.unwrap().len(), 1);

        let cancelled = queue.enqueue_raw(new_job("cancelled", |_| {})).await.unwrap().unwrap();
        assert!(queue.abort_job(cancelled, "scoped").await.unwrap());

        queue.enqueue_raw(new_job("ready", |_| {})).await.unwrap();
        queue
            .enqueue_raw(new_job("later", |job| {
                job.scheduled_at = Some(Timestamp::now() + SignedDuration::from_secs(60));
            }))
            .await
            .unwrap();

        let counts = queue.counts().await.unwrap();
        assert_eq!(
            (counts.queued, counts.running, counts.scheduled, counts.failed, counts.aborted),
            (1, 2, 1, 1, 1),
            "the completed row counts nowhere and aborting still occupies a worker: {counts:?}"
        );

        let neighbour = empty.counts().await.unwrap();
        assert_eq!(
            (neighbour.queued, neighbour.running, neighbour.scheduled, neighbour.failed, neighbour.aborted),
            (0, 0, 0, 0, 0),
            "a queue with no rows of its own reports zeros, not its neighbour's jobs and not NULL: {neighbour:?}"
        );
    }

    // 2. `oldest_ready_at` tracks when the oldest ready job became due and ignores future-scheduled jobs.
    {
        let queue = db.another_queue(|b| b.name("q11b-oldest")).await;
        assert_eq!(queue.counts().await.unwrap().oldest_ready_at, None);

        queue
            .enqueue_raw(new_job("later", |job| {
                job.scheduled_at = Some(Timestamp::now() + SignedDuration::from_secs(3600))
            }))
            .await
            .unwrap();
        let counts = queue.counts().await.unwrap();
        assert_eq!(counts.scheduled, 1);
        assert_eq!(counts.oldest_ready_at, None, "a scheduled job is not ready");

        let older = queue
            .enqueue_raw(new_job("older", |job| {
                job.scheduled_at = Some(Timestamp::now() - SignedDuration::from_secs(40))
            }))
            .await
            .unwrap()
            .unwrap();
        let old = queue
            .enqueue_raw(new_job("old", |job| {
                job.scheduled_at = Some(Timestamp::now() - SignedDuration::from_secs(20))
            }))
            .await
            .unwrap()
            .unwrap();
        let due_at = |id: Uuid| {
            let queue = queue.clone();
            async move { queue.fetch_job(id).await.unwrap().unwrap().scheduled_at }
        };
        let counts = queue.counts().await.unwrap();
        assert_eq!(counts.queued, 2);
        assert_eq!(counts.oldest_ready_at, Some(due_at(older).await));

        let claimed = queue.dequeue(1, Uuid::now_v7()).await.unwrap();
        assert_eq!(claimed[0].id, older);
        assert_eq!(queue.counts().await.unwrap().oldest_ready_at, Some(due_at(old).await));
        queue.dequeue(1, Uuid::now_v7()).await.unwrap();
        assert_eq!(queue.counts().await.unwrap().oldest_ready_at, None);
    }

    // 3. Zero-delay requeues (retry, shutdown, sweeper) report `touched_at` as readiness while delayed retries move
    //    `scheduled_at`.
    {
        let overdue_by = |name: &str, seconds: i64, retry_delay: Duration| {
            new_job(name, |job| {
                job.scheduled_at = Some(Timestamp::now() - SignedDuration::from_secs(seconds));
                job.config.max_attempts = 3;
                job.config.retry_delay = retry_delay;
            })
        };

        for path in ["retry", "shutdown", "sweeper"] {
            let queue = db.another_queue(|builder| builder.name(format!("q11b-{path}"))).await;
            let id = queue.enqueue_raw(overdue_by(path, 3600, Duration::ZERO)).await.unwrap().unwrap();
            let due = queue.fetch_job(id).await.unwrap().unwrap().scheduled_at;
            let claimed = queue.dequeue(1, Uuid::now_v7()).await.unwrap().remove(0);
            match path {
                "retry" => assert!(queue.retry(&claimed, "failed: transient").await.unwrap()),
                "shutdown" => assert!(queue.requeue_shutdown(&claimed, "worker shut down").await.unwrap()),
                _ => {
                    backdate_job_liveness(&db, id).await;
                    let mut sweeper = queue.sweeper();
                    for _ in 0..3 {
                        if sweeper.sweep().await.unwrap().swept.contains(&id) {
                            break;
                        }
                    }
                    sweeper.release().await;
                }
            }
            let row = queue.fetch_job(id).await.unwrap().unwrap();
            assert_eq!(row.status, JobStatus::Queued, "{path}");
            assert_eq!(row.scheduled_at, due, "{path}: a zero-delay requeue keeps its place in line");
            let requeued_at = row.touched_at.expect("a requeue records when it put the row back");
            assert!(requeued_at > due, "{path}");
            assert_eq!(
                queue.counts().await.unwrap().oldest_ready_at,
                Some(requeued_at),
                "{path}: the job became ready again when it was put back, not an hour ago"
            );

            let waiting = queue.enqueue_raw(overdue_by("waiting", 1800, Duration::ZERO)).await.unwrap().unwrap();
            let waiting_due = queue.fetch_job(waiting).await.unwrap().unwrap().scheduled_at;
            assert_eq!(
                queue.counts().await.unwrap().oldest_ready_at,
                Some(waiting_due),
                "{path}: a job ready for half an hour is the oldest ready, behind the requeued one in line or not"
            );
        }

        let queue = db.another_queue(|builder| builder.name("q11b-delayed")).await;
        let id = queue.enqueue_raw(overdue_by("delayed", 3600, Duration::from_millis(1))).await.unwrap().unwrap();
        let claimed = queue.dequeue(1, Uuid::now_v7()).await.unwrap().remove(0);
        assert!(queue.retry(&claimed, "failed: transient").await.unwrap());
        let retried_due = queue.fetch_job(id).await.unwrap().unwrap().scheduled_at;
        let oldest_ready_at = wait_for_some(
            Duration::from_secs(5),
            Duration::from_millis(10),
            "the delayed retry never came due",
            || async { queue.counts().await.unwrap().oldest_ready_at },
        )
        .await;
        assert_eq!(oldest_ready_at, retried_due);
    }

    // 4. The readiness walk is exact under its 1,000-row cap and errs early past it.
    {
        let queue = db.another_queue(|b| b.name("q11b-walk")).await;
        let queue_name = queue.name().to_owned();
        let put_back = async |from: i32, to: i32| {
            sqlx::query(
                "INSERT INTO pgqueue.jobs (queue, name, status, attempts, max_attempts, scheduled_at, touched_at)
                 SELECT $1, 'requeued', 'queued', 1, 3,
                        now() - interval '2 hours' + g * interval '1 millisecond',
                        now() - interval '1 minute' + g * interval '1 millisecond'
                 FROM generate_series($2::int, $3::int) AS g",
            )
            .bind(&queue_name)
            .bind(from)
            .bind(to)
            .execute(&pool)
            .await
            .unwrap();
        };
        let read = async |sql: &'static str| {
            sqlx::query_scalar::<_, jiff_sqlx::Timestamp>(sql)
                .bind(&queue_name)
                .fetch_one(&pool)
                .await
                .unwrap()
                .to_jiff()
        };

        put_back(1, 999).await;
        let first_put_back = read("SELECT min(touched_at) FROM pgqueue.jobs WHERE queue = $1").await;
        assert_eq!(queue.counts().await.unwrap().oldest_ready_at, Some(first_put_back), "exact under the cap");

        put_back(1000, 1500).await;
        let due_past_the_cap = read(
            "SELECT scheduled_at FROM pgqueue.jobs WHERE queue = $1 ORDER BY scheduled_at, id OFFSET 1000 LIMIT 1",
        )
        .await;
        assert!(due_past_the_cap < first_put_back);
        assert_eq!(
            queue.counts().await.unwrap().oldest_ready_at,
            Some(due_past_the_cap),
            "past the cap, the next row's due time stands in for the rest"
        );
    }
}

// ---------------------------------------------------------------------------
// Sweeper tests
// ---------------------------------------------------------------------------

#[sqlx::test(migrations = "./migrations")]
async fn test_sweep_purges_expired_rows_in_batches_and_continues_after_fk_refusal(pool: PgPool) {
    let db = TestDb::new(pool.clone()).await;

    // 1. Sweep purges expired jobs, worker leases, and cron occurrence claims.
    {
        let queue = db.another_queue(|b| b.name("q12a-expired")).await;
        let id = queue
            .enqueue_raw(with_config("old", |c| c.retention = JobRetention::For(Duration::from_millis(1))))
            .await
            .unwrap()
            .unwrap();
        let active = queue.dequeue(1, Uuid::now_v7()).await.unwrap().remove(0);
        queue.finish(&active, JobStatus::Complete, None, None).await.unwrap();
        let worker_id = Uuid::now_v7();
        queue.write_worker_info(worker_id, json!({}), None, Duration::from_millis(1)).await.unwrap();
        sqlx::query("UPDATE pgqueue.jobs SET expires_at = now() - interval '1 second' WHERE id = $1")
            .bind(id)
            .execute(&pool)
            .await
            .unwrap();
        crate::expire_worker(&db, worker_id).await;
        sqlx::query(
            "INSERT INTO pgqueue.cron_occurrences (queue, dedupe_key, scheduled_at, expires_at)
             VALUES ($1, 'expired-claim', now() - interval '2 seconds', now() - interval '1 second')",
        )
        .bind(queue.name())
        .execute(&pool)
        .await
        .unwrap();

        let mut sweeper = queue.sweeper();
        let report = sweeper.sweep().await.unwrap();
        assert!(report.leader);
        assert_eq!(report.purged_jobs, 1);
        assert!(report.swept.is_empty());
        assert!(queue.fetch_job(id).await.unwrap().is_none(), "expired row purged");
        let lease_exists = sqlx::query_scalar::<_, bool>("SELECT EXISTS (SELECT 1 FROM pgqueue.workers WHERE id = $1)")
            .bind(worker_id)
            .fetch_one(&pool)
            .await
            .unwrap();
        assert!(!lease_exists, "expired worker lease was not purged");
        let claim_exists = sqlx::query_scalar::<_, bool>(
            "SELECT EXISTS (
                 SELECT 1 FROM pgqueue.cron_occurrences
                 WHERE queue = $1 AND dedupe_key = 'expired-claim'
             )",
        )
        .bind(queue.name())
        .fetch_one(&pool)
        .await
        .unwrap();
        assert!(!claim_exists, "expired cron occurrence claim was not purged");
        sweeper.release().await;
    }

    // 2. Sweep purges only expired jobs and workers belonging to its own queue.
    {
        let queue = db.another_queue(|b| b.name("q12a-only-a")).await;
        let other = db.another_queue(|b| b.name("q12a-only-b")).await;
        let first_job = sqlx::query_scalar::<_, Uuid>(
            r#"
            INSERT INTO pgqueue.jobs (
                queue, name, payload, status, completed_at, expires_at
            ) VALUES ($1, 'expired-first', 'null', 'complete', now(),
                      now() - interval '1 second')
            RETURNING id
            "#,
        )
        .bind(queue.name())
        .fetch_one(&pool)
        .await
        .unwrap();
        let other_job = sqlx::query_scalar::<_, Uuid>(
            r#"
            INSERT INTO pgqueue.jobs (
                queue, name, payload, status, completed_at, expires_at
            ) VALUES ($1, 'expired-other', 'null', 'complete', now(),
                      now() - interval '1 second')
            RETURNING id
            "#,
        )
        .bind(other.name())
        .fetch_one(&pool)
        .await
        .unwrap();
        let first_worker = Uuid::now_v7();
        let other_worker = Uuid::now_v7();
        queue.write_worker_info(first_worker, json!({}), None, Duration::from_secs(1)).await.unwrap();
        other.write_worker_info(other_worker, json!({}), None, Duration::from_secs(1)).await.unwrap();
        sqlx::query("UPDATE pgqueue.workers SET expires_at = now() - interval '1 second' WHERE id = ANY($1)")
            .bind([first_worker, other_worker])
            .execute(&pool)
            .await
            .unwrap();

        let mut first_sweeper = queue.sweeper();
        let report = first_sweeper.sweep().await.unwrap();
        assert!(report.leader);
        assert_eq!(report.purged_jobs, 1);
        assert!(
            !sqlx::query_scalar::<_, bool>(r#"SELECT EXISTS (SELECT 1 FROM pgqueue.jobs WHERE id = $1)"#)
                .bind(first_job)
                .fetch_one(&pool)
                .await
                .unwrap()
        );
        assert!(
            sqlx::query_scalar::<_, bool>(r#"SELECT EXISTS (SELECT 1 FROM pgqueue.jobs WHERE id = $1)"#)
                .bind(other_job)
                .fetch_one(&pool)
                .await
                .unwrap()
        );
        assert!(
            !sqlx::query_scalar::<_, bool>(r#"SELECT EXISTS (SELECT 1 FROM pgqueue.workers WHERE id = $1)"#)
                .bind(first_worker)
                .fetch_one(&pool)
                .await
                .unwrap()
        );
        assert!(
            sqlx::query_scalar::<_, bool>(r#"SELECT EXISTS (SELECT 1 FROM pgqueue.workers WHERE id = $1)"#)
                .bind(other_worker)
                .fetch_one(&pool)
                .await
                .unwrap()
        );
        first_sweeper.release().await;

        let mut other_sweeper = other.sweeper();
        assert_eq!(other_sweeper.sweep().await.unwrap().purged_jobs, 1);
        assert!(
            !sqlx::query_scalar::<_, bool>(r#"SELECT EXISTS (SELECT 1 FROM pgqueue.jobs WHERE id = $1)"#)
                .bind(other_job)
                .fetch_one(&pool)
                .await
                .unwrap()
        );
        assert!(
            !sqlx::query_scalar::<_, bool>(r#"SELECT EXISTS (SELECT 1 FROM pgqueue.workers WHERE id = $1)"#)
                .bind(other_worker)
                .fetch_one(&pool)
                .await
                .unwrap()
        );
        other_sweeper.release().await;
    }

    // 3. Sweep bounds each purge batch to `sweep_batch_size` and reports `has_more_work`.
    {
        let queue = db.another_queue(|b| b.name("q12a-batch").sweep_batch_size(2)).await;
        sqlx::query(
            r#"
            INSERT INTO pgqueue.jobs (
                queue, name, payload, status, completed_at, expires_at
            )
            SELECT $1, 'expired-batch', 'null'::jsonb, 'complete', now(),
                   now() - interval '1 second'
            FROM generate_series(1, 5)
            "#,
        )
        .bind(queue.name())
        .execute(&pool)
        .await
        .unwrap();

        let mut sweeper = queue.sweeper();
        let first = sweeper.sweep().await.unwrap();
        assert_eq!(first.purged_jobs, 2);
        assert!(first.has_more_work());
        let second = sweeper.sweep().await.unwrap();
        assert_eq!(second.purged_jobs, 2);
        assert!(second.has_more_work());
        let third = sweeper.sweep().await.unwrap();
        assert_eq!(third.purged_jobs, 1);
        assert!(!third.has_more_work());
        sweeper.release().await;

        assert_eq!(
            sqlx::query_scalar::<_, i64>(
                r#"SELECT count(*) FROM pgqueue.jobs WHERE queue = $1 AND name = 'expired-batch'"#
            )
            .bind(queue.name())
            .fetch_one(&pool)
            .await
            .unwrap(),
            0
        );
    }

    // 4. A foreign key refusing a purge does not stop stuck-job recovery (runs last because it creates `orders`).
    {
        let queue = db.another_queue(|b| b.name("q12a-fk-refused")).await;
        let expired = queue.enqueue_raw(new_job("referenced", |_| {})).await.unwrap().unwrap();
        let attempt = queue.dequeue(1, Uuid::now_v7()).await.unwrap().remove(0);
        assert!(queue.finish(&attempt, JobStatus::Complete, None, None).await.unwrap());
        sqlx::raw_sql("CREATE TABLE orders (job_id uuid REFERENCES pgqueue.jobs (id))").execute(&pool).await.unwrap();
        sqlx::query("INSERT INTO orders VALUES ($1)").bind(expired).execute(&pool).await.unwrap();
        sqlx::query("UPDATE pgqueue.jobs SET expires_at = now() - interval '1 second' WHERE id = $1")
            .bind(expired)
            .execute(&pool)
            .await
            .unwrap();
        let stuck = queue.enqueue_raw(with_config("stuck", |config| config.max_attempts = 2)).await.unwrap().unwrap();
        queue.dequeue(1, Uuid::now_v7()).await.unwrap();
        backdate_job_liveness(&db, stuck).await;

        let mut sweeper = queue.sweeper();
        let error = sweeper.sweep().await.unwrap_err();
        assert!(error.to_string().contains("violates foreign key constraint"), "{error}");
        assert_eq!(queue.fetch_job(stuck).await.unwrap().unwrap().status, JobStatus::Queued);
        sweeper.release().await;
    }
}

/// Where an application's foreign key to `pgqueue.jobs` has no index, the purge of expired jobs can use up every pass.
/// Stuck jobs have been recovered by then, and a recovery that the server refuses still leaves the purge its turn.
#[sqlx::test(migrations = "./migrations")]
async fn test_a_pass_recovers_stuck_jobs_before_it_purges_expired_ones(pool: PgPool) {
    let db = TestDb::new(pool.clone()).await;
    sqlx::raw_sql(
        "CREATE TABLE stuck_at_purge (status text);
         CREATE FUNCTION record_stuck() RETURNS trigger LANGUAGE plpgsql AS $$
         BEGIN
             INSERT INTO stuck_at_purge SELECT status FROM pgqueue.jobs WHERE name = 'stuck';
             RETURN OLD;
         END $$;
         CREATE TRIGGER record_stuck BEFORE DELETE ON pgqueue.jobs FOR EACH ROW EXECUTE FUNCTION record_stuck()",
    )
    .execute(&pool)
    .await
    .unwrap();
    let leave_stuck_and_expired = async || {
        let stuck = db.queue.enqueue_raw(new_job("stuck", |_| {})).await.unwrap().unwrap();
        db.queue.dequeue(1, Uuid::now_v7()).await.unwrap();
        backdate_job_liveness(&db, stuck).await;
        sqlx::query(
            "INSERT INTO pgqueue.jobs (queue, name, status, completed_at, expires_at)
             VALUES ('default', 'expired', 'complete', now(), now() - interval '1 second')",
        )
        .execute(&pool)
        .await
        .unwrap();
    };
    let mut sweeper = db.queue.sweeper();

    leave_stuck_and_expired().await;
    let report = sweeper.sweep().await.unwrap();
    assert_eq!((report.swept.len(), report.purged_jobs), (1, 1));
    let status = sqlx::query_scalar::<_, String>("SELECT status FROM stuck_at_purge").fetch_one(&pool).await;
    assert_eq!(status.unwrap(), "aborted", "the purge came first");

    sqlx::raw_sql(
        "CREATE FUNCTION refuse() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RAISE EXCEPTION 'refused'; END $$;
         CREATE TRIGGER refuse BEFORE UPDATE ON pgqueue.jobs FOR EACH ROW WHEN (NEW.status = 'aborted')
         EXECUTE FUNCTION refuse()",
    )
    .execute(&pool)
    .await
    .unwrap();
    leave_stuck_and_expired().await;
    let error = sweeper.sweep().await.unwrap_err();
    assert!(error.to_string().contains("refused"), "{error}");
    let expired = "SELECT count(*) FROM pgqueue.jobs WHERE name = 'expired'";
    let expired = sqlx::query_scalar::<_, i64>(expired).fetch_one(&pool).await.unwrap();
    assert_eq!(expired, 0, "the refused recovery ended the pass");
    sweeper.release().await;
}

/// The server can refuse a step of the recovery itself on every pass, for a trigger of the application's. The jobs that
/// had no attempts left stayed stuck with those the trigger was for, and kept their dedupe keys.
#[sqlx::test(migrations = "./migrations")]
async fn test_a_refused_step_of_a_recovery_does_not_hold_up_the_others(pool: PgPool) {
    let db = TestDb::new(pool.clone()).await;
    // Each queue has the name of the status that its jobs cannot take.
    let mut queues = Vec::new();
    for refused in ["aborting", "queued"] {
        let queue = db.another_queue(|builder| builder.name(refused)).await;
        let mut stuck = Vec::new();
        for name in ["ended", "to-be-retried"] {
            let job = with_config(name, |config| config.max_attempts = 2);
            let id = queue.enqueue_raw(job).await.unwrap().unwrap();
            queue.dequeue(1, Uuid::now_v7()).await.unwrap();
            stuck.push(id);
        }
        assert!(queue.abort_job(stuck[0], "operator").await.unwrap());
        for id in &stuck {
            backdate_job_liveness(&db, *id).await;
        }
        queues.push((queue, stuck[0]));
    }
    sqlx::raw_sql(
        "CREATE FUNCTION refuse() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RAISE EXCEPTION 'refused'; END $$;
         CREATE TRIGGER refuse BEFORE UPDATE ON pgqueue.jobs FOR EACH ROW WHEN (NEW.status = NEW.queue)
         EXECUTE FUNCTION refuse()",
    )
    .execute(&pool)
    .await
    .unwrap();
    for (queue, ended) in queues {
        let mut sweeper = queue.sweeper();
        let error = sweeper.sweep().await.unwrap_err();
        assert!(error.to_string().contains("refused"), "{error}");
        assert_eq!(queue.fetch_job(ended).await.unwrap().unwrap().status, JobStatus::Aborted, "{}", queue.name());
        sweeper.release().await;
    }
}

#[sqlx::test(migrations = "./migrations")]
async fn test_sweep_marks_and_recovers_stuck_jobs_without_forging_markers(pool: PgPool) {
    let db = TestDb::new(pool.clone()).await;

    // 1. Sweep marks every stuck running job in one pass when the owner has a live lease.
    {
        let queue = db.another_queue(|b| b.name("q12b-mark-all")).await;
        let mut ids = Vec::new();
        for name in ["stuck-a", "stuck-b", "stuck-c"] {
            let id = queue
                .enqueue_raw(with_config(name, |c| {
                    c.timeout = Some(Duration::from_millis(20));
                }))
                .await
                .unwrap()
                .unwrap();
            ids.push(id);
        }
        let owner = Uuid::now_v7();
        queue.write_worker_info(owner, json!({}), None, Duration::from_secs(60)).await.unwrap();
        queue.dequeue(3, owner).await.unwrap();
        sqlx::query(
            "UPDATE pgqueue.jobs
             SET started_at = now() - interval '100 milliseconds'
             WHERE queue = $1",
        )
        .bind(queue.name())
        .execute(&pool)
        .await
        .unwrap();

        let mut sweeper = queue.sweeper();
        let report = sweeper.sweep().await.unwrap();
        let mut cancelling = report.cancelling.clone();
        cancelling.sort();
        ids.sort();
        assert_eq!(cancelling, ids);
        for id in ids {
            let row = queue.fetch_job(id).await.unwrap().unwrap();
            assert_eq!(row.status, JobStatus::Aborting);
            assert_eq!(row.error.as_deref(), Some("swept"));
        }
        sweeper.release().await;
    }

    // 2. Sweep marks and requeues a stuck retryable job with no owner lease in one pass.
    {
        let queue = db.another_queue(|b| b.name("q12b-retry")).await;
        let id = queue
            .enqueue_raw(with_config("stuck", |c| {
                c.max_attempts = 3;
                c.timeout = Some(Duration::from_millis(20));
            }))
            .await
            .unwrap()
            .unwrap();
        queue.dequeue(1, Uuid::now_v7()).await.unwrap();
        sqlx::query("UPDATE pgqueue.jobs SET started_at = now() - interval '100 milliseconds' WHERE id = $1")
            .bind(id)
            .execute(&pool)
            .await
            .unwrap();

        let mut sweeper = queue.sweeper();
        let report = sweeper.sweep().await.unwrap();
        assert_eq!(report.cancelling, vec![id]);
        assert_eq!(report.swept, vec![id]);
        assert_eq!(queue.stats().retried, 1);
        let row = queue.fetch_job(id).await.unwrap().unwrap();
        assert_eq!(row.status, JobStatus::Queued, "retryable stuck job requeued");
        sweeper.release().await;
    }

    // 3. Public finish succeeds through the sweeper grace window for a slow-but-alive owner.
    {
        let queue = db.another_queue(|b| b.name("q12b-grace-finish")).await;
        let id = queue
            .enqueue_raw(with_config("slow", |c| {
                c.max_attempts = 3;
                c.timeout = Some(Duration::from_millis(20));
            }))
            .await
            .unwrap()
            .unwrap();
        let owner = Uuid::now_v7();
        queue.write_worker_info(owner, json!({}), None, Duration::from_secs(60)).await.unwrap();
        let active = queue.dequeue(1, owner).await.unwrap().remove(0);
        backdate_job_liveness(&db, id).await;

        let mut sweeper = queue.sweeper();
        assert_eq!(sweeper.sweep().await.unwrap().cancelling, vec![id]);
        assert_eq!(queue.fetch_job(id).await.unwrap().unwrap().status, JobStatus::Aborting);

        assert!(
            queue.finish(&active, JobStatus::Complete, Some(json!("done")), None).await.unwrap(),
            "a swept-but-alive attempt finishes through the grace window"
        );
        let row = queue.fetch_job(id).await.unwrap().unwrap();
        assert_eq!(row.status, JobStatus::Complete);
        assert_eq!(row.result, Some(json!("done")));
        assert!(sweeper.sweep().await.unwrap().swept.is_empty(), "nothing left to recover");
        sweeper.release().await;
    }

    // 4. Sweep waits for the live owner's lease to expire before requeueing a retryable stuck job.
    {
        let queue = db.another_queue(|b| b.name("q12b-live-owner")).await;
        let id = queue
            .enqueue_raw(with_config("owned-stuck", |config| {
                config.max_attempts = 2;
                config.timeout = Some(Duration::from_millis(20));
            }))
            .await
            .unwrap()
            .unwrap();
        let worker = Uuid::now_v7();
        queue.dequeue(1, worker).await.unwrap();
        queue.write_worker_info(worker, json!({}), None, Duration::from_secs(30)).await.unwrap();
        backdate_job_liveness(&db, id).await;

        let mut sweeper = queue.sweeper();
        assert_eq!(sweeper.sweep().await.unwrap().cancelling, vec![id]);
        let report = sweeper.sweep().await.unwrap();
        assert!(report.swept.is_empty(), "the owner lease is still live");
        assert_eq!(queue.fetch_job(id).await.unwrap().unwrap().status, JobStatus::Aborting);

        queue.write_worker_info(worker, json!({}), None, Duration::ZERO).await.unwrap();
        assert_eq!(sweeper.sweep().await.unwrap().swept, vec![id]);
        assert_eq!(queue.fetch_job(id).await.unwrap().unwrap().status, JobStatus::Queued);
        sweeper.release().await;
    }

    // 5. Sweep keeps a keyed terminal stuck job owned until the worker lease expires.
    {
        let queue = db.another_queue(|b| b.name("q12b-keyed-owner")).await;
        let id = queue
            .enqueue_raw(new_job("stuck", |job| {
                job.dedupe_key = Some("stuck:once".into());
                job.config.max_attempts = 1;
                job.config.timeout = Some(Duration::from_millis(20));
            }))
            .await
            .unwrap()
            .unwrap();
        let worker = Uuid::now_v7();
        queue.dequeue(1, worker).await.unwrap();
        queue.write_worker_info(worker, json!({}), None, Duration::from_secs(30)).await.unwrap();
        backdate_job_liveness(&db, id).await;

        let mut sweeper = queue.sweeper();
        let report = sweeper.sweep().await.unwrap();
        assert_eq!(report.cancelling, vec![id]);
        let report = sweeper.sweep().await.unwrap();
        assert!(report.swept.is_empty(), "the owner lease is still live");
        assert_eq!(queue.fetch_job(id).await.unwrap().unwrap().status, JobStatus::Aborting);

        queue.write_worker_info(worker, json!({}), None, Duration::ZERO).await.unwrap();
        let report = sweeper.sweep().await.unwrap();
        assert_eq!(report.swept, vec![id]);
        let row = queue.fetch_job(id).await.unwrap().unwrap();
        assert_eq!(row.status, JobStatus::Aborted);
        assert_eq!(row.error.as_deref(), Some("swept"));
        sweeper.release().await;
    }

    // 6. Sweep batch skips a live dedupe blocker and still recovers an unkeyed job behind it.
    {
        let queue = db.another_queue(|b| b.name("q12b-skip-blocker").sweep_batch_size(1)).await;
        let exclusive = queue
            .enqueue_raw(new_job("exclusive", |job| {
                job.dedupe_key = Some("singleton".into());
                job.config.max_attempts = 1;
                job.config.timeout = Some(Duration::from_millis(20));
            }))
            .await
            .unwrap()
            .unwrap();
        let unkeyed = queue
            .enqueue_raw(with_config("unkeyed", |config| {
                config.max_attempts = 1;
                config.timeout = Some(Duration::from_millis(20));
            }))
            .await
            .unwrap()
            .unwrap();
        let worker = Uuid::now_v7();
        assert_eq!(queue.dequeue(2, worker).await.unwrap().len(), 2);
        queue.write_worker_info(worker, json!({}), None, Duration::from_secs(30)).await.unwrap();
        sqlx::query(
            "UPDATE pgqueue.jobs
             SET started_at = now()
                 - CASE WHEN id = $1 THEN interval '2 seconds' ELSE interval '1 second' END,
                 touched_at = now()
                 - CASE WHEN id = $1 THEN interval '2 seconds' ELSE interval '1 second' END
             WHERE id IN ($1, $2)",
        )
        .bind(exclusive)
        .bind(unkeyed)
        .execute(&pool)
        .await
        .unwrap();

        let mut sweeper = queue.sweeper();
        assert_eq!(sweeper.sweep().await.unwrap().cancelling, vec![exclusive]);
        assert_eq!(sweeper.sweep().await.unwrap().cancelling, vec![unkeyed]);
        assert_eq!(sweeper.sweep().await.unwrap().swept, vec![unkeyed]);
        assert_eq!(queue.fetch_job(exclusive).await.unwrap().unwrap().status, JobStatus::Aborting);

        queue.write_worker_info(worker, json!({}), None, Duration::ZERO).await.unwrap();
        assert_eq!(sweeper.sweep().await.unwrap().swept, vec![exclusive]);
        sweeper.release().await;
    }

    // 7. Sweep ignores stale sweeper markers left on a live running job.
    {
        let queue = db.another_queue(|b| b.name("q12b-stale-marker").sweep_batch_size(1)).await;
        let owner = Uuid::now_v7();
        queue.write_worker_info(owner, json!({}), None, Duration::from_secs(30)).await.unwrap();
        let live = queue.enqueue_raw(with_config("live", |config| config.timeout = None)).await.unwrap().job_id();
        queue.dequeue(1, owner).await.unwrap();
        sqlx::query(
            "UPDATE pgqueue.jobs SET error = 'swept', result = $2, touched_at = now() - interval '1 year' WHERE id = $1",
        )
        .bind(live)
        .bind(json!("pgqueue:swept"))
        .execute(&pool)
        .await
        .unwrap();
        let lost = queue.enqueue_raw(new_job("lost", |_| {})).await.unwrap().job_id();
        queue.dequeue(1, Uuid::now_v7()).await.unwrap();
        backdate_job_liveness(&db, lost).await;

        let mut sweeper = queue.sweeper();
        assert_eq!(sweeper.sweep().await.unwrap().swept, [lost]);
        assert_eq!(queue.fetch_job(live).await.unwrap().unwrap().status, JobStatus::Running);
        sweeper.release().await;
    }

    // 8. A user abort reason `"swept"` cannot forge the sweeper marker.
    {
        let queue = db.another_queue(|b| b.name("q12b-forge-error")).await;
        let id = queue
            .enqueue_raw(with_config("ab", |c| {
                c.max_attempts = 5;
                c.timeout = Some(Duration::from_millis(20));
            }))
            .await
            .unwrap()
            .unwrap();
        queue.dequeue(1, Uuid::now_v7()).await.unwrap();
        queue.abort_job(id, "swept").await.unwrap();
        backdate_job_liveness(&db, id).await;

        let mut sweeper = queue.sweeper();
        let report = sweeper.sweep().await.unwrap();
        assert_eq!(report.swept, vec![id]);
        let row = queue.fetch_job(id).await.unwrap().unwrap();
        assert_eq!(row.status, JobStatus::Aborted);
        assert_eq!(row.error.as_deref(), Some("swept"));
        sweeper.release().await;
    }

    // 9. Even with a foreign-planted `"pgqueue:swept"` result sentinel, `abort_job(id, "swept")` stays an abort.
    {
        let queue = db.another_queue(|b| b.name("q12b-forge-pair")).await;
        let id = queue
            .enqueue_raw(with_config("planted", |c| {
                c.max_attempts = 5;
                c.timeout = Some(Duration::from_millis(20));
            }))
            .await
            .unwrap()
            .unwrap();
        queue.dequeue(1, Uuid::now_v7()).await.unwrap();
        sqlx::query(r#"UPDATE pgqueue.jobs SET result = '"pgqueue:swept"' WHERE id = $1"#)
            .bind(id)
            .execute(&pool)
            .await
            .unwrap();
        queue.abort_job(id, "swept").await.unwrap();
        backdate_job_liveness(&db, id).await;

        let mut sweeper = queue.sweeper();
        sweeper.sweep().await.unwrap();
        let row = queue.fetch_job(id).await.unwrap().unwrap();
        assert_eq!(row.status, JobStatus::Aborted, "a user abort was resurrected as a sweeper retry");
        sweeper.release().await;
    }

    // 10. A user abort claims a sweeper-marked `aborting` job and converts the pending retry into a user abort.
    {
        let queue = db.another_queue(|b| b.name("q12b-abort-claims")).await;
        let id = queue
            .enqueue_raw(with_config("stuck", |c| {
                c.max_attempts = 3;
                c.timeout = Some(Duration::from_millis(20));
            }))
            .await
            .unwrap()
            .unwrap();
        let owner = Uuid::now_v7();
        queue.write_worker_info(owner, json!({}), None, Duration::from_secs(60)).await.unwrap();
        let active = queue.dequeue(1, owner).await.unwrap().remove(0);
        backdate_job_liveness(&db, id).await;

        let mut sweeper = queue.sweeper();
        assert_eq!(sweeper.sweep().await.unwrap().cancelling, vec![id]);

        assert!(
            queue.abort_job(id, "operator said stop").await.unwrap(),
            "the abort claims the sweeper-marked row instead of being dropped"
        );
        let row = queue.fetch_job(id).await.unwrap().unwrap();
        assert_eq!(row.status, JobStatus::Aborting);
        assert_eq!(row.error.as_deref(), Some("operator said stop"));
        assert!(row.result.is_none(), "the sweeper's marker is cleared");

        assert!(!queue.finish(&active, JobStatus::Complete, Some(json!("too late")), None).await.unwrap());
        assert_eq!(sweeper.sweep().await.unwrap().swept, vec![id]);
        let row = queue.fetch_job(id).await.unwrap().unwrap();
        assert_eq!(row.status, JobStatus::Aborted);
        assert_eq!(row.error.as_deref(), Some("operator said stop"));
        assert_eq!(queue.stats().retried, 0, "the sweeper retry never ran");
        sweeper.release().await;
    }
}

//noinspection SqlNoDataSourceInspection
#[sqlx::test(migrations = "./migrations")]
async fn test_sweep_honors_cooperative_abort_windows_and_recovers_unbounded_jobs(pool: PgPool) {
    let db = TestDb::new(pool.clone()).await;

    // 1. Sweep recovers `aborting` rows with no `touched_at` timestamp (both terminal and retryable).
    {
        let queue = db.another_queue(|b| b.name("q12c-no-touch").sweep_grace(Duration::from_secs(30))).await;
        let mut sweeper = queue.sweeper();
        for retry in [false, true] {
            let worker = Uuid::now_v7();
            queue.write_worker_info(worker, json!({}), None, Duration::from_secs(60)).await.unwrap();
            let id = sqlx::query_scalar::<_, Uuid>(
                "INSERT INTO pgqueue.jobs
                     (queue, name, worker_id, status, attempts, max_attempts, started_at, timeout_ms, error, result)
                 VALUES ($1, 'untouched', $2, 'aborting', 1, $3, now() - interval '1 hour', 100, 'swept', $4)
                 RETURNING id",
            )
            .bind(queue.name())
            .bind(worker)
            .bind(if retry { 2 } else { 1 })
            .bind(json!("pgqueue:swept"))
            .fetch_one(&pool)
            .await
            .unwrap();
            if retry {
                sqlx::query("UPDATE pgqueue.workers SET expires_at = now() WHERE id = $1")
                    .bind(worker)
                    .execute(&pool)
                    .await
                    .unwrap();
            }
            let report = sweeper.sweep().await.unwrap();
            assert_eq!(report.swept, [id]);
            let row = queue.fetch_job(id).await.unwrap().unwrap();
            assert_eq!(row.status, if retry { JobStatus::Queued } else { JobStatus::Aborted });
        }
        sweeper.release().await;
    }

    // 2. Sweep recovers a batch containing an unreadable deeply-nested `result` JSON.
    {
        let queue = db.another_queue(|b| b.name("q12c-unreadable")).await;
        let ids = sqlx::query_scalar::<_, Uuid>(
            "INSERT INTO pgqueue.jobs (queue, name, status, started_at, attempts, max_attempts, result)
             SELECT $1, 'stuck', 'running', now() - interval '1 day', 1, 2,
                    CASE WHEN g = 1 THEN (repeat('[', 130) || '0' || repeat(']', 130))::jsonb END
             FROM generate_series(1, 2) AS g RETURNING id",
        )
        .bind(queue.name())
        .fetch_all(&pool)
        .await
        .unwrap();
        let mut sweeper = queue.sweeper();
        let report = sweeper.sweep().await.unwrap();
        assert_eq!(sorted(report.swept), sorted(ids));
        assert_eq!(queue.counts().await.unwrap().queued, 2);
        sweeper.release().await;
    }

    // 3. Dead worker's unbounded job (never wrote a lease) is marked and recovered in one pass.
    {
        let queue = db.another_queue(|b| b.name("q12c-dead-unbounded")).await;
        let id = queue
            .enqueue_raw(with_config("unbounded", |c| {
                c.max_attempts = 2;
                c.timeout = None;
            }))
            .await
            .unwrap()
            .unwrap();
        queue.dequeue(1, Uuid::now_v7()).await.unwrap();

        let mut sweeper = queue.sweeper();
        let report = sweeper.sweep().await.unwrap();
        assert_eq!(report.cancelling, vec![id], "dead-worker job detected as stuck");
        assert_eq!(report.swept, vec![id], "recovered in the same pass when no lease ever existed");
        let row = queue.fetch_job(id).await.unwrap().unwrap();
        assert_eq!(row.status, JobStatus::Queued, "recovered for retry");
        sweeper.release().await;
    }

    // 4. Stalled worker's one-grace-lapsed lease keeps its cooperative abort window until the second grace elapses.
    {
        let queue = db.another_queue(|b| b.name("q12c-stalled").sweep_grace(Duration::from_secs(30))).await;
        let id = queue
            .enqueue_raw(with_config("stalled", |c| {
                c.max_attempts = 2;
                c.timeout = None;
            }))
            .await
            .unwrap()
            .unwrap();
        let worker_id = Uuid::now_v7();
        queue.dequeue(1, worker_id).await.unwrap();
        queue.write_worker_info(worker_id, json!({}), None, Duration::from_secs(30)).await.unwrap();
        backdate_job_liveness(&db, id).await;
        expire_worker_lease(&db, worker_id, 40).await;

        let mut sweeper = queue.sweeper();
        let report = sweeper.sweep().await.unwrap();
        assert_eq!(report.cancelling, vec![id], "the attempt is stuck");
        assert!(
            report.swept.is_empty(),
            "a worker that may still be running must be asked to stop before its attempt is taken away"
        );
        let row = queue.fetch_job(id).await.unwrap().unwrap();
        assert_eq!(row.status, JobStatus::Aborting);
        assert_eq!(row.worker_id, Some(worker_id));
        assert_eq!(row.attempts, 1);

        expire_worker_lease(&db, worker_id, 90).await;
        assert_eq!(sweeper.sweep().await.unwrap().swept, vec![id]);
        assert_eq!(queue.fetch_job(id).await.unwrap().unwrap().status, JobStatus::Queued);
        sweeper.release().await;
    }

    // 5. A full batch of attempts inside their abort window is not reported as more work and leaves room for newer
    //    ownerless aborts.
    {
        let queue = db
            .another_queue(|b| b.name("q12c-full-window").sweep_grace(Duration::from_secs(30)).sweep_batch_size(2))
            .await;
        let worker_id = Uuid::now_v7();
        let mut ids = Vec::new();
        for _ in 0..2 {
            ids.push(
                queue
                    .enqueue_raw(with_config("windowed", |c| {
                        c.max_attempts = 2;
                        c.timeout = None;
                    }))
                    .await
                    .unwrap()
                    .unwrap(),
            );
        }
        assert_eq!(queue.dequeue(2, worker_id).await.unwrap().len(), 2);
        queue.write_worker_info(worker_id, json!({}), None, Duration::from_secs(30)).await.unwrap();
        for id in &ids {
            backdate_job_liveness(&db, *id).await;
        }
        expire_worker_lease(&db, worker_id, 40).await;

        let mut sweeper = queue.sweeper();
        let marked = sweeper.sweep().await.unwrap();
        assert_eq!(marked.cancelling.len(), 2);
        assert!(marked.has_more_work(), "a full batch that marked rows may have more behind it");

        let waiting = sweeper.sweep_operations(marked.unfinished).await.unwrap();
        assert!(waiting.cancelling.is_empty() && waiting.swept.is_empty(), "the window was not honoured");
        assert!(!waiting.has_more_work(), "a full batch nothing could be done with was reported as more work");

        let id = sqlx::query_scalar::<_, Uuid>(
            "INSERT INTO pgqueue.jobs (queue, name, status, started_at, touched_at, timeout_ms)
             VALUES ($1, 'ownerless', 'aborting', now() - interval '1 hour', now(), 100)
             RETURNING id",
        )
        .bind(queue.name())
        .fetch_one(&pool)
        .await
        .unwrap();
        assert_eq!(sweeper.sweep().await.unwrap().swept, [id]);
        sweeper.release().await;
    }

    // 6. A long-lapsed lease (past two graces) is marked and recovered in one pass.
    {
        let queue = db.another_queue(|b| b.name("q12c-long-lapsed").sweep_grace(Duration::from_secs(30))).await;
        let id = queue
            .enqueue_raw(with_config("killed", |c| {
                c.max_attempts = 2;
                c.timeout = None;
            }))
            .await
            .unwrap()
            .unwrap();
        let worker_id = Uuid::now_v7();
        queue.dequeue(1, worker_id).await.unwrap();
        queue.write_worker_info(worker_id, json!({}), None, Duration::from_secs(30)).await.unwrap();
        backdate_job_liveness(&db, id).await;
        expire_worker_lease(&db, worker_id, 90).await;

        let mut sweeper = queue.sweeper();
        let report = sweeper.sweep().await.unwrap();
        assert_eq!(report.cancelling, vec![id]);
        assert_eq!(report.swept, vec![id]);
        let row = queue.fetch_job(id).await.unwrap().unwrap();
        assert_eq!(row.status, JobStatus::Queued, "recovered for retry");
        assert_eq!(row.worker_id, None);
        sweeper.release().await;
    }

    // 7. A row-locked worker lease survives purge via `SKIP LOCKED` and keeps its owner's cooperative abort window.
    {
        let queue = db.another_queue(|b| b.name("q12c-locked-lease").sweep_grace(Duration::from_secs(30))).await;
        let id = queue
            .enqueue_raw(with_config("heartbeat-blocked", |c| {
                c.max_attempts = 2;
                c.timeout = None;
            }))
            .await
            .unwrap()
            .unwrap();
        let worker_id = Uuid::now_v7();
        queue.dequeue(1, worker_id).await.unwrap();
        queue.write_worker_info(worker_id, json!({}), None, Duration::from_secs(30)).await.unwrap();
        backdate_job_liveness(&db, id).await;
        expire_worker_lease(&db, worker_id, 90).await;

        let mut operator = pool.begin().await.unwrap();
        sqlx::query("SELECT id FROM pgqueue.workers WHERE id = $1 FOR UPDATE")
            .bind(worker_id)
            .fetch_one(&mut *operator)
            .await
            .unwrap();

        let mut sweeper = queue.sweeper();
        let report = sweeper.sweep().await.unwrap();
        assert_eq!(report.cancelling, vec![id], "the attempt is stuck");
        assert!(report.swept.is_empty(), "a heartbeat-blocked owner must keep its cooperative abort window");
        assert_eq!(
            sqlx::query_scalar::<_, i64>("SELECT count(*)::bigint FROM pgqueue.workers WHERE id = $1")
                .bind(worker_id)
                .fetch_one(&pool)
                .await
                .unwrap(),
            1,
            "SKIP LOCKED left the lease on disk, which is what denied `owner_gone`"
        );
        let row = queue.fetch_job(id).await.unwrap().unwrap();
        assert_eq!(row.status, JobStatus::Aborting);
        assert_eq!(row.worker_id, Some(worker_id));
        assert_eq!(row.attempts, 1);

        operator.rollback().await.unwrap();
        assert_eq!(sweeper.sweep().await.unwrap().swept, vec![id]);
        assert_eq!(queue.fetch_job(id).await.unwrap().unwrap().status, JobStatus::Queued);
        sweeper.release().await;
    }

    // 8. Worker leases outlive one grace and are purged past two graces.
    {
        let queue = db.another_queue(|b| b.name("q12c-outlive").sweep_grace(Duration::from_secs(30))).await;
        let worker_id = Uuid::now_v7();
        queue.write_worker_info(worker_id, json!({}), None, Duration::from_secs(30)).await.unwrap();
        expire_worker_lease(&db, worker_id, 40).await;

        let live = || async {
            sqlx::query_scalar::<_, i64>("SELECT count(*)::bigint FROM pgqueue.workers WHERE id = $1")
                .bind(worker_id)
                .fetch_one(&pool)
                .await
                .unwrap()
        };
        let mut sweeper = queue.sweeper();
        sweeper.sweep().await.unwrap();
        assert_eq!(live().await, 1, "one grace past expiry is still on disk");

        expire_worker_lease(&db, worker_id, 90).await;
        sweeper.sweep().await.unwrap();
        assert_eq!(live().await, 0, "past the window it is purged");
        sweeper.release().await;
    }

    // 9. Leaseless unbounded jobs stay inside `sweep_grace` while fresh and are recovered once past it.
    {
        let queue = db.another_queue(|b| b.name("q12c-leaseless").sweep_grace(Duration::from_secs(30))).await;
        let id = queue
            .enqueue_raw(with_config("unbounded", |c| {
                c.max_attempts = 2;
                c.timeout = None;
            }))
            .await
            .unwrap()
            .unwrap();
        queue.dequeue(1, Uuid::now_v7()).await.unwrap();

        let mut sweeper = queue.sweeper();
        let report = sweeper.sweep().await.unwrap();
        assert!(report.cancelling.is_empty(), "a freshly dequeued no-deadline job is inside the liveness grace");

        sqlx::query("UPDATE pgqueue.jobs SET touched_at = now() - interval '60 seconds' WHERE id = $1")
            .bind(id)
            .execute(&pool)
            .await
            .unwrap();
        let report = sweeper.sweep().await.unwrap();
        assert_eq!(report.cancelling, vec![id]);
        assert_eq!(report.swept, vec![id]);
        assert_eq!(queue.fetch_job(id).await.unwrap().unwrap().status, JobStatus::Queued);
        sweeper.release().await;
    }

    // 10. Another queue's worker lease cannot keep an unbounded job alive.
    {
        let queue = db.another_queue(|b| b.name("q12c-other-a")).await;
        let other = db.another_queue(|b| b.name("q12c-other-b")).await;
        queue
            .enqueue_raw(with_config("unbounded", |config| {
                config.max_attempts = 2;
                config.timeout = None;
            }))
            .await
            .unwrap();
        let worker_id = Uuid::now_v7();
        let active = queue.dequeue(1, worker_id).await.unwrap().remove(0);
        other.write_worker_info(worker_id, json!({}), None, Duration::from_secs(30)).await.unwrap();

        let mut sweeper = queue.sweeper();
        let report = sweeper.sweep().await.unwrap();
        assert_eq!(report.cancelling, vec![active.id]);
        sweeper.release().await;
    }

    // 11. Live worker's unbounded job is not swept.
    {
        let queue = db.another_queue(|b| b.name("q12c-live-unbounded")).await;
        queue.enqueue_raw(with_config("unbounded", |c| c.timeout = None)).await.unwrap().unwrap();
        let worker_id = Uuid::now_v7();
        queue.dequeue(1, worker_id).await.unwrap();
        queue.write_worker_info(worker_id, json!({}), None, Duration::from_secs(60)).await.unwrap();

        let mut sweeper = queue.sweeper();
        let report = sweeper.sweep().await.unwrap();
        assert!(report.cancelling.is_empty());
        assert!(report.swept.is_empty());
        sweeper.release().await;
    }

    // 12. Back-to-back sweeps leave a marked owner its whole `sweep_grace` from `touched_at`, then recover once
    //     `touched_at` ages past the grace while the lapsed lease row is still on disk.
    {
        let queue = db.another_queue(|b| b.name("q12c-back-to-back").sweep_grace(Duration::from_secs(30))).await;
        let worker_id = Uuid::now_v7();
        queue
            .enqueue_raw(with_config("cooperative-window", |config| {
                config.max_attempts = 3;
                config.timeout = Some(Duration::from_millis(20));
            }))
            .await
            .unwrap()
            .unwrap();
        queue.write_worker_lease(worker_id, json!({}), None, Duration::from_secs(30), true).await.unwrap();
        let attempt = queue.dequeue(1, worker_id).await.unwrap().remove(0);
        backdate_job_liveness(&db, attempt.id).await;
        // Lease lapsed moments ago so the lease row stays on disk (purged only after 2 * grace = 60s).
        sqlx::query("UPDATE pgqueue.workers SET expires_at = now() - interval '100 milliseconds' WHERE id = $1")
            .bind(worker_id)
            .execute(&pool)
            .await
            .unwrap();

        let mut sweeper = queue.sweeper();
        let first = sweeper.sweep().await.unwrap();
        assert_eq!(first.cancelling, [attempt.id], "the first pass asks the attempt to abort");
        assert_eq!(queue.fetch_job(attempt.id).await.unwrap().unwrap().status, JobStatus::Aborting);

        let second = sweeper.sweep().await.unwrap();
        assert!(second.swept.is_empty(), "a back-to-back pass must not take the row inside the grace: {second:?}");
        assert_eq!(queue.fetch_job(attempt.id).await.unwrap().unwrap().status, JobStatus::Aborting);

        // Move `touched_at` past the 30s grace while keeping the lease row on disk, proving recovery tracks the mark.
        sqlx::query("UPDATE pgqueue.jobs SET touched_at = now() - interval '31 seconds' WHERE id = $1")
            .bind(attempt.id)
            .execute(&pool)
            .await
            .unwrap();
        let third = sweeper.sweep().await.unwrap();
        sweeper.release().await;
        assert_eq!(third.swept, [attempt.id]);
        let recovered = queue.fetch_job(attempt.id).await.unwrap().unwrap();
        assert_eq!(recovered.status, JobStatus::Queued);
        assert_eq!(recovered.attempts, 1, "recovery requeues rather than spending the attempt");
    }
}

#[sqlx::test(migrations = "./migrations")]
async fn test_sweep_skips_locked_rows_and_recovers_in_one_statement_per_batch(pool: PgPool) {
    let db = TestDb::new(pool.clone()).await;

    // 1. Stuck-job recovery steps over a row locked by another transaction and recovers it after unlock.
    {
        let queue = db.another_queue(|b| b.name("q12d-step-phase1")).await;
        let mut ids = Vec::new();
        for name in ["stuck-a", "stuck-b", "stuck-c"] {
            ids.push(queue.enqueue_raw(new_job(name, |_| {})).await.unwrap().unwrap());
        }
        assert_eq!(queue.dequeue(3, Uuid::now_v7()).await.unwrap().len(), 3);
        for id in &ids {
            backdate_job_liveness(&db, *id).await;
        }
        let locked = ids[1];
        let holder = hold_row_locks(&pool, &[locked]).await;

        let mut sweeper = queue.sweeper();
        let report = tokio::time::timeout(Duration::from_secs(10), sweeper.sweep())
            .await
            .expect("one locked row stalled stuck-job recovery for the whole queue")
            .unwrap();
        let others = sorted(vec![ids[0], ids[2]]);
        assert_eq!(sorted(report.cancelling), others, "the rows nobody holds are still marked");
        assert_eq!(sorted(report.swept), others, "and recovered in the same pass");
        assert_eq!(queue.fetch_job(locked).await.unwrap().unwrap().status, JobStatus::Running);

        holder.rollback().await.unwrap();
        let report = sweeper.sweep().await.unwrap();
        sweeper.release().await;
        assert_eq!(report.cancelling, [locked]);
        assert_eq!(report.swept, [locked]);
        assert_eq!(queue.fetch_job(locked).await.unwrap().unwrap().status, JobStatus::Aborted);
    }

    // 2. Phase-two requeue and abort batches step over locked rows and recover them after unlock.
    {
        let queue = db.another_queue(|b| b.name("q12d-step-phase2")).await;
        let mut retryable = Vec::new();
        let mut terminal = Vec::new();
        for (name, max_attempts) in [
            ("retry-a", 3),
            ("retry-b", 3),
            ("final-a", 1),
            ("final-b", 1),
        ] {
            let id = queue.enqueue_raw(with_config(name, |config| config.max_attempts = max_attempts)).await.unwrap();
            let group = if max_attempts > 1 { &mut retryable } else { &mut terminal };
            group.push(id.unwrap());
        }
        let owner = Uuid::now_v7();
        queue.write_worker_info(owner, json!({}), None, Duration::from_secs(60)).await.unwrap();
        assert_eq!(queue.dequeue(4, owner).await.unwrap().len(), 4);
        for id in retryable.iter().chain(&terminal) {
            backdate_job_liveness(&db, *id).await;
        }
        let mut sweeper = queue.sweeper();
        let marked = sweeper.sweep().await.unwrap();
        assert_eq!(marked.cancelling.len(), 4);
        assert!(marked.swept.is_empty(), "the owner's lease is live");
        crate::expire_worker(&db, owner).await;
        let holder = hold_row_locks(&pool, &[retryable[0], terminal[0]]).await;

        let report = tokio::time::timeout(Duration::from_secs(10), sweeper.sweep())
            .await
            .expect("a locked row stalled the recovery batches")
            .unwrap();
        assert_eq!(sorted(report.swept), sorted(vec![retryable[1], terminal[1]]));
        assert_eq!(queue.fetch_job(retryable[1]).await.unwrap().unwrap().status, JobStatus::Queued);
        assert_eq!(queue.fetch_job(terminal[1]).await.unwrap().unwrap().status, JobStatus::Aborted);
        for id in [retryable[0], terminal[0]] {
            assert_eq!(queue.fetch_job(id).await.unwrap().unwrap().status, JobStatus::Aborting);
        }

        holder.rollback().await.unwrap();
        let report = sweeper.sweep().await.unwrap();
        sweeper.release().await;
        assert_eq!(sorted(report.swept), sorted(vec![retryable[0], terminal[0]]));
        assert_eq!(queue.fetch_job(retryable[0]).await.unwrap().unwrap().status, JobStatus::Queued);
        assert_eq!(queue.fetch_job(terminal[0]).await.unwrap().unwrap().status, JobStatus::Aborted);
    }

    // 3. Recovery scan looks past a full batch of locked rows and still reports `unfinished.stuck_jobs`.
    {
        let queue = db.another_queue(|b| b.name("q12d-step-scan").sweep_batch_size(2)).await;
        let mut ids = Vec::new();
        for name in ["stuck-a", "stuck-b", "stuck-c", "stuck-d", "stuck-e"] {
            ids.push(queue.enqueue_raw(new_job(name, |_| {})).await.unwrap().unwrap());
        }
        assert_eq!(queue.dequeue(5, Uuid::now_v7()).await.unwrap().len(), 5);
        sqlx::query(
            "UPDATE pgqueue.jobs
             SET started_at = now() - interval '2 hours' + t.ord * interval '1 second',
                 touched_at = now() - interval '2 hours' + t.ord * interval '1 second'
             FROM unnest($1::uuid[]) WITH ORDINALITY AS t(id, ord)
             WHERE jobs.id = t.id",
        )
        .bind(&ids)
        .execute(&pool)
        .await
        .unwrap();
        let (locked, others) = ids.split_at(2);
        let holder = hold_row_locks(&pool, locked).await;

        let mut sweeper = queue.sweeper();
        let mut reports = Vec::new();
        for _ in 0..3 {
            let report = tokio::time::timeout(Duration::from_secs(10), sweeper.sweep())
                .await
                .expect("a locked row stalled stuck-job recovery")
                .unwrap();
            reports.push(report);
        }
        let swept = reports.iter().flat_map(|report| report.swept.iter().copied()).collect::<Vec<_>>();
        assert_eq!(sorted(swept), sorted(others.to_vec()), "every row nobody holds is recovered: {reports:?}");
        assert!(reports[0].unfinished.stuck_jobs, "a full batch of rows the pass could take is more work: {reports:?}");
        for id in locked {
            assert_eq!(queue.fetch_job(*id).await.unwrap().unwrap().status, JobStatus::Running);
        }

        holder.rollback().await.unwrap();
        let report = sweeper.sweep().await.unwrap();
        sweeper.release().await;
        assert_eq!(sorted(report.swept), sorted(locked.to_vec()));
        for id in locked {
            assert_eq!(queue.fetch_job(*id).await.unwrap().unwrap().status, JobStatus::Aborted);
        }
    }

    // 4. Sweep recovers 40 abandoned jobs in at most two batch statements (runs last because it installs a statement
    //    trigger on `pgqueue.jobs`).
    {
        let queue = db.another_queue(|b| b.name("q12d-one-stmt")).await;
        sqlx::raw_sql(sqlx::AssertSqlSafe(
            "CREATE TABLE pgqueue.stmt_counter (n bigint NOT NULL);
             INSERT INTO pgqueue.stmt_counter VALUES (0);
             CREATE FUNCTION pgqueue.bump_stmt_counter() RETURNS trigger
             LANGUAGE plpgsql AS $$
             BEGIN
                 UPDATE pgqueue.stmt_counter SET n = n + 1;
                 RETURN NULL;
             END
             $$;
             CREATE TRIGGER count_job_updates
             AFTER UPDATE ON pgqueue.jobs
             FOR EACH STATEMENT
             EXECUTE FUNCTION pgqueue.bump_stmt_counter();"
                .to_string(),
        ))
        .execute(&pool)
        .await
        .unwrap();

        sqlx::query(
            "INSERT INTO pgqueue.jobs
                 (queue, name, status, kind, attempts, max_attempts, error, result,
                  started_at, touched_at, worker_id)
             SELECT $1, 'swept', 'aborting', 'job', 1,
                    CASE WHEN g % 2 = 0 THEN 5 ELSE 1 END,
                    'swept', '\"pgqueue:swept\"',
                    now() - interval '1 hour', now() - interval '1 hour', gen_random_uuid()
             FROM generate_series(1, 40) AS g",
        )
        .bind(queue.name())
        .execute(&pool)
        .await
        .unwrap();

        let mut sweeper = queue.sweeper();
        let report = sweeper.sweep().await.unwrap();
        sweeper.release().await;
        assert_eq!(report.swept.len(), 40);

        let statements = sqlx::query_scalar::<_, i64>(concat!("SELECT n FROM pgqueue.", "stmt_counter"))
            .fetch_one(&pool)
            .await
            .unwrap();
        assert!(
            statements <= 2,
            "40 abandoned jobs should cost one requeue statement and one abort statement, not {statements}"
        );
    }
}

/// A heartbeat can land after a sweep has found its worker's jobs stuck and before the sweep acts on that. The worker
/// is alive then, and still runs them.
//noinspection SqlNoDataSourceInspection
#[sqlx::test(migrations = "./migrations")]
async fn test_a_heartbeat_during_a_sweep_keeps_the_jobs_of_its_worker(pool: PgPool) {
    // The sweep's statements share one connection, which the test can take in between.
    let queue = TestDb::new(crate::pool_with_max(&pool, 1).await).await.queue;
    pgqueue::__test_support::set_lock_timeouts(&queue, Duration::from_secs(20), Duration::from_secs(20));
    let mut ids = Vec::new();
    for name in ["running", "marked"] {
        let job = with_config(name, |config| {
            config.max_attempts = 2;
            config.timeout = None;
        });
        ids.push(queue.enqueue_raw(job).await.unwrap().unwrap());
    }
    // Kept, because an attempt that is dropped gives its job back.
    let attempts = leased_consumer(&queue, Uuid::now_v7()).await.dequeue(2).await.unwrap();
    assert_eq!(attempts.len(), 2);
    sqlx::query(
        r#"UPDATE pgqueue.jobs SET started_at = now() - interval '1 hour', touched_at = now() - interval '1 hour';"#,
    )
    .execute(&pool)
    .await
    .unwrap();
    sqlx::query(
        r#"UPDATE pgqueue.jobs SET status = 'aborting', error = 'swept', result = '"pgqueue:swept"' WHERE id = $1"#,
    )
    .bind(ids[1])
    .execute(&pool)
    .await
    .unwrap();

    for alive in [true, false] {
        sqlx::query("UPDATE pgqueue.workers SET expires_at = now() - interval '1 hour'").execute(&pool).await.unwrap();
        let mut holder = pool.begin().await.unwrap();
        sqlx::raw_sql("LOCK TABLE pgqueue.jobs IN ACCESS EXCLUSIVE MODE").execute(&mut *holder).await.unwrap();
        let mut sweeper = queue.sweeper();
        let sweep = tokio::spawn(async move {
            let stuck_jobs = pgqueue::SweepOperations { stuck_jobs: true, ..pgqueue::SweepOperations::NONE };
            let report = sweeper.sweep_operations(stuck_jobs).await;
            sweeper.release().await;
            report
        });
        wait_until(Duration::from_secs(10), Duration::from_millis(5), "the sweep looked for no stuck jobs", || async {
            crate::lock_waiters(&pool, None).await > 0
        })
        .await;
        let mut after_the_search = std::pin::pin!(queue.pool().acquire());
        tokio::select! {
            biased;
            _ = &mut after_the_search => panic!("the sweep was not using the only connection"),
            () = std::future::ready(()) => {}
        }
        holder.rollback().await.unwrap();
        let connection = after_the_search.await.unwrap();
        if alive {
            sqlx::query("UPDATE pgqueue.workers SET expires_at = now() + interval '1 minute'")
                .execute(&pool)
                .await
                .unwrap();
        }
        drop(connection);
        let report = sweep.await.unwrap().unwrap();
        let taken = |id| if alive { Vec::new() } else { vec![id] };
        assert_eq!((report.cancelling, report.swept), (taken(ids[0]), taken(ids[1])), "alive: {alive}");
    }
}

//noinspection SqlNoDataSourceInspection
#[sqlx::test(migrations = "./migrations")]
async fn test_sweep_leadership_is_exclusive_and_recovers_from_failures(pool: PgPool) {
    let db = TestDb::new(pool.clone()).await;

    // 1. A sweeper whose pool closed releases leadership on its first failed pass.
    {
        let closing = TestDb::with(crate::pool_with_max(&pool, 2).await, |b| b.name("q12e-closed")).await.queue;
        let mut leader = closing.sweeper();
        assert!(leader.sweep().await.unwrap().leader);

        closing.pool().close().await;
        leader.sweep().await.expect_err("a closed pool cannot sweep");
        assert!(!leader.is_leader(), "a sweeper whose pool closed kept leadership");

        let successor_queue = db.another_queue(|b| b.name("q12e-closed")).await;
        let mut successor = successor_queue.sweeper();
        assert!(successor.sweep().await.unwrap().leader, "leadership must pass to a live sweeper");
        successor.release().await;
    }

    // 2. Sweep leadership is exclusive per queue and hands over once released.
    {
        let queue = db.another_queue(|b| b.name("q12e-exclusive")).await;
        let other = db.another_queue(|b| b.name("q12e-exclusive")).await;

        let mut leader = queue.sweeper();
        let report = leader.sweep().await.unwrap();
        assert!(report.leader);
        assert!(leader.is_leader());

        let mut follower = other.sweeper();
        let report = follower.sweep().await.unwrap();
        assert!(!report.leader, "second sweeper must not get the lock");
        assert!(!follower.is_leader());

        leader.release().await;
        assert!(!leader.is_leader());
        let report = follower.sweep().await.unwrap();
        assert!(report.leader);
        follower.release().await;
    }

    // 3. Sweep leadership recovers after its dedicated backend is terminated.
    {
        let queue = db.another_queue(|b| b.name("q12e-terminated")).await;
        let other = db.another_queue(|b| b.name("q12e-terminated")).await;
        let mut stale = queue.sweeper();
        assert!(stale.sweep().await.unwrap().leader);

        let key = pgqueue::__test_support::sweep_lock_key(&db.database, queue.name()) as u64;
        let class_id = (key >> 32) as u32 as i64;
        let object_id = key as u32 as i64;
        let pid = sqlx::query_scalar::<_, i32>(
            "SELECT pid FROM pg_locks
             WHERE locktype = 'advisory' AND classid::bigint = $1 AND objid::bigint = $2
               AND objsubid = 1 AND granted",
        )
        .bind(class_id)
        .bind(object_id)
        .fetch_one(&pool)
        .await
        .unwrap();
        assert!(
            sqlx::query_scalar::<_, bool>("SELECT pg_terminate_backend($1)").bind(pid).fetch_one(&pool).await.unwrap()
        );

        let mut replacement = other.sweeper();
        for _ in 0..50 {
            if replacement.sweep().await.unwrap().leader {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert!(replacement.is_leader(), "replacement never acquired leadership");

        let report = stale.sweep().await.unwrap();
        assert!(!report.leader, "stale session must revalidate before sweeping");
        assert!(!stale.is_leader());
        replacement.release().await;
    }

    // 4. Distinct queue names do not share sweep leadership.
    {
        let first_q = db.another_queue(|b| b.name("133665")).await;
        let second_q = db.another_queue(|b| b.name("27472")).await;
        let mut first = first_q.sweeper();
        let mut second = second_q.sweeper();
        assert!(first.sweep().await.unwrap().leader);
        assert!(second.sweep().await.unwrap().leader);
        first.release().await;
        second.release().await;
    }

    // 5. Dropping a sweeper without `release()` still releases leadership.
    {
        let queue = db.another_queue(|b| b.name("q12e-drop")).await;
        let other = db.another_queue(|b| b.name("q12e-drop")).await;

        let mut leader = queue.sweeper();
        assert!(leader.sweep().await.unwrap().leader);
        drop(leader);

        let follower = tokio::sync::Mutex::new(other.sweeper());
        wait_until(Duration::from_secs(5), Duration::from_millis(10), "leadership never released", || async {
            follower.lock().await.sweep().await.unwrap().leader
        })
        .await;
        follower.into_inner().release().await;
    }

    // 6. Leadership session applies tight server-side TCP keepalives while refused followers leave pooled sessions
    //    untouched.
    {
        let queue = db.another_queue(|b| b.name("q12e-tcp")).await;
        let mut leader = queue.sweeper();
        assert!(leader.sweep().await.unwrap().leader);
        let bounded = pgqueue::__test_support::sweeper_leadership_tcp_settings(&mut leader).await.unwrap();
        assert_eq!(bounded, Some(["15", "5", "3", "30000"].map(String::from)));

        let single = crate::pool_with_max(&pool, 1).await;
        let follower_queue =
            Queue::builder("postgres://unused").pool(single.clone()).name("q12e-tcp").connect().await.unwrap();
        let before = session_tcp_settings(&mut single.acquire().await.unwrap()).await;
        let mut follower = follower_queue.sweeper();
        assert!(!follower.sweep().await.unwrap().leader);
        assert_eq!(session_tcp_settings(&mut single.acquire().await.unwrap()).await, before);
        leader.release().await;
        drop(follower);
        drop(follower_queue);
        single.close().await;
    }

    // 7. A sweeper whose purge is refused pass after pass hands leadership over, though the rest of each pass was done.
    {
        let queue = db.another_queue(|b| b.name("q12e-refused")).await;
        sqlx::raw_sql(
            "INSERT INTO pgqueue.workers (id, queue, expires_at)
             VALUES (gen_random_uuid(), 'q12e-refused', now() - interval '1 hour');
             CREATE FUNCTION refuse_purge() RETURNS trigger LANGUAGE plpgsql AS $$
             BEGIN RAISE EXCEPTION 'refused'; END $$;
             CREATE TRIGGER refuse_purge BEFORE DELETE ON pgqueue.workers
             FOR EACH ROW WHEN (OLD.queue = 'q12e-refused') EXECUTE FUNCTION refuse_purge()",
        )
        .execute(&pool)
        .await
        .unwrap();
        let mut leader = queue.sweeper();
        for pass in 1..=3 {
            leader.sweep().await.expect_err("the purge is refused");
            assert_eq!(leader.is_leader(), pass < 3, "after pass {pass}");
        }
    }

    // 8. A wedged sweep pass surrenders leadership at its deadline so a peer can take over (runs last because it takes
    //    an `ACCESS EXCLUSIVE` lock on `pgqueue.jobs`).
    {
        let queue = db.another_queue(|b| b.name("q12e-wedged")).await;
        let mut sweeper = queue.sweeper();
        assert!(sweeper.sweep().await.unwrap().leader);
        assert!(sweeper.is_leader());
        let mut sweeper = pgqueue::__test_support::sweeper_pass_deadline(sweeper, Duration::from_millis(300));

        let mut wedge = pool.begin().await.unwrap();
        sqlx::query("LOCK TABLE pgqueue.jobs IN ACCESS EXCLUSIVE MODE").execute(&mut *wedge).await.unwrap();

        let error = sweeper.sweep().await.unwrap_err();
        assert!(matches!(error, Error::WorkerTask(_)), "{error}");
        assert!(!sweeper.is_leader(), "a wedged pass must surrender leadership");

        wedge.rollback().await.unwrap();
        let mut peer = db.another_queue(|b| b.name("q12e-wedged")).await.sweeper();
        assert!(peer.sweep().await.unwrap().leader, "the released lock must be free for a peer");
        peer.release().await;
    }
}

/// A custom consumer waits for a place in the pool for as long as the pool allows, which can be longer than the
/// database may take to answer.
#[sqlx::test(migrations = "./migrations")]
async fn test_a_consumer_outlasts_a_long_wait_for_the_pool(pool: PgPool) {
    let single = crate::pool_with_max(&pool, 1).await;
    let queue = Queue::builder("postgres://unused").pool(single.clone()).connect().await.unwrap();
    let id = queue.enqueue_raw(new_job("waits", |_| {})).await.unwrap().job_id();
    let consumer = leased_consumer(&queue, Uuid::now_v7()).await;
    // An answer may then take 1.8 seconds.
    pgqueue::__test_support::set_io_timeout(&queue, Duration::from_millis(300));
    let occupy = async || {
        let held = single.acquire().await.unwrap();
        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(2500)).await;
            drop(held);
        });
    };

    occupy().await;
    let attempt = consumer.dequeue(1).await.unwrap().remove(0);
    occupy().await;
    assert!(attempt.finish(JobStatus::Complete, None, None).await.unwrap());
    assert_eq!(queue.fetch_job(id).await.unwrap().unwrap().status, JobStatus::Complete);
}

/// A recovery PostgreSQL is slow to make may take as long as its pass. Given up like one on a silent connection, it
/// would start over in every pass and never get done.
#[sqlx::test(migrations = "./migrations")]
async fn test_a_slow_recovery_is_not_taken_for_a_silent_connection(pool: PgPool) {
    let db = TestDb::new(pool.clone()).await;
    let mut stuck = Vec::new();
    for max_attempts in [1, 2] {
        let id = db.queue.enqueue_raw(with_config("stuck", |c| c.max_attempts = max_attempts)).await.unwrap().job_id();
        stuck.push(id);
    }
    assert_eq!(db.queue.dequeue(2, Uuid::now_v7()).await.unwrap().len(), 2);
    for id in &stuck {
        backdate_job_liveness(&db, *id).await;
    }
    sqlx::raw_sql(
        "CREATE FUNCTION slow_recovery() RETURNS trigger LANGUAGE plpgsql AS $$
         BEGIN PERFORM pg_sleep(1.5); RETURN NEW; END $$;
         CREATE TRIGGER slow_recovery BEFORE UPDATE ON pgqueue.jobs FOR EACH ROW WHEN (OLD.status = 'aborting')
         EXECUTE FUNCTION slow_recovery()",
    )
    .execute(&pool)
    .await
    .unwrap();
    pgqueue::__test_support::set_io_timeout(&db.queue, Duration::from_millis(400));

    let mut sweeper = db.queue.sweeper();
    let mut swept = sweeper.sweep().await.unwrap().swept;
    sweeper.release().await;
    stuck.sort();
    swept.sort();
    assert_eq!(swept, stuck);
}

// ---------------------------------------------------------------------------
// Notification & throttle tests
// ---------------------------------------------------------------------------

#[sqlx::test(migrations = "./migrations")]
async fn test_notifications_wake_only_for_due_jobs_and_awaited_completions(pool: PgPool) {
    let db = TestDb::new(pool.clone()).await;

    // 1. Enqueue wakes workers only for jobs that are due now (both keyless and keyed paths).
    {
        let queue = db.another_queue(|b| b.name("q13a-due")).await;
        let channel = pgqueue::__test_support::notify_channel(queue.name());
        let mut wakeups = listen(&pool, &channel).await;
        let later = Timestamp::now() + SignedDuration::from_secs(3600);

        queue.enqueue_raw(new_job("later", |job| job.scheduled_at = Some(later))).await.unwrap();
        queue
            .enqueue_raw(new_job("later-keyed", |job| {
                job.scheduled_at = Some(later);
                job.dedupe_key = Some("later".into());
            }))
            .await
            .unwrap();
        assert_no_notification_before_sentinel(&pool, &mut wakeups, &channel, "a delayed enqueue").await;

        queue.enqueue_raw(new_job("now", |_| {})).await.unwrap();
        let notification = expect_notification(&mut wakeups, "a due enqueue").await;
        assert_eq!(notification.channel(), channel);
        assert_eq!(notification.payload(), "enqueue");
        queue.enqueue_raw(new_job("now-keyed", |job| job.dedupe_key = Some("now".into()))).await.unwrap();
        expect_notification(&mut wakeups, "a due keyed enqueue").await;
    }

    // 2. A row that comes due while its enqueue waits for a pooled connection still wakes workers.
    {
        let query_pool = crate::pool_with_max(&pool, 1).await;
        let wait_db = TestDb::with(query_pool.clone(), |b| b.name("q13a-wait-due")).await;
        let mut wakeups = listen(&pool, &pgqueue::__test_support::notify_channel(wait_db.queue.name())).await;

        let server_now = sqlx::query_scalar::<_, jiff_sqlx::Timestamp>("SELECT clock_timestamp()")
            .fetch_one(&pool)
            .await
            .unwrap()
            .to_jiff();
        let soon = Timestamp::now().max(server_now) + SignedDuration::from_millis(80);
        let held = query_pool.acquire().await.unwrap();
        let enqueue = tokio::spawn({
            let queue = wait_db.queue.clone();
            async move { queue.enqueue_raw(new_job("soon", |job| job.scheduled_at = Some(soon))).await }
        });
        tokio::task::yield_now().await;
        wait_until(
            Duration::from_secs(5),
            Duration::from_millis(10),
            "server clock did not pass scheduled_at",
            || async {
                sqlx::query_scalar::<_, bool>("SELECT clock_timestamp() > $1")
                    .bind(soon.to_sqlx())
                    .fetch_one(&pool)
                    .await
                    .unwrap()
            },
        )
        .await;
        drop(held);
        enqueue.await.unwrap().unwrap();
        expect_notification(&mut wakeups, "a row that came due while its enqueue waited for a connection").await;
        drop(wait_db);
        query_pool.close().await;
    }

    // 3. Retry wakes workers only when the retry is due now.
    {
        let queue = db.another_queue(|b| b.name("q13a-retry")).await;
        let channel = pgqueue::__test_support::notify_channel(queue.name());
        let mut wakeups = listen(&pool, &channel).await;
        let delayed = queue
            .enqueue_raw(with_config("delayed", |config| {
                config.max_attempts = 2;
                config.retry_delay = Duration::from_secs(3600);
            }))
            .await
            .unwrap()
            .unwrap();
        let immediate =
            queue.enqueue_raw(with_config("immediate", |config| config.max_attempts = 2)).await.unwrap().unwrap();
        expect_notification(&mut wakeups, "the first enqueue").await;
        expect_notification(&mut wakeups, "the second enqueue").await;
        let active = queue.dequeue(2, Uuid::now_v7()).await.unwrap();
        let delayed_row = active.iter().find(|job| job.id == delayed).unwrap();
        let immediate_row = active.iter().find(|job| job.id == immediate).unwrap();

        assert!(queue.retry(delayed_row, "failed: later").await.unwrap());
        assert_no_notification_before_sentinel(&pool, &mut wakeups, &channel, "a retry scheduled for later").await;
        assert!(queue.retry(immediate_row, "failed: now").await.unwrap());
        expect_notification(&mut wakeups, "a due retry").await;
    }

    // 4. Sweeper recovery and manual retries wake workers.
    {
        let queue = db.another_queue(|b| b.name("q13a-recovery")).await;
        let id = queue
            .enqueue_raw(with_config("recovered", |config| {
                config.max_attempts = 2;
                config.retry_delay = Duration::ZERO;
            }))
            .await
            .unwrap()
            .unwrap();
        queue.dequeue(1, Uuid::now_v7()).await.unwrap();
        backdate_job_liveness(&db, id).await;
        let mut wakeups = listen(&pool, &pgqueue::__test_support::notify_channel(queue.name())).await;
        let mut sweeper = queue.sweeper();
        assert_eq!(sweeper.sweep().await.unwrap().swept, [id]);
        expect_notification(&mut wakeups, "a job recovered from a dead worker").await;

        let attempt = queue.dequeue(1, Uuid::now_v7()).await.unwrap().remove(0);
        assert!(queue.finish(&attempt, JobStatus::Failed, None, Some("broken")).await.unwrap());
        assert!(queue.retry_job(id, "operator retry").await.unwrap());
        expect_notification(&mut wakeups, "a manual retry").await;
        sweeper.release().await;
    }

    // 5. Completion notifications on the done channel do not wake fetchers.
    {
        let queue = db.another_queue(|b| b.name("q13a-done-no-wake")).await;
        let mut wakeups = pgqueue::__test_support::listener_wakeups(&queue);
        tokio::time::timeout(Duration::from_secs(5), wakeups.recv())
            .await
            .expect("the first subscription woke nobody")
            .unwrap();

        let done = pgqueue::__test_support::done_channel(queue.name());
        for _ in 0..10 {
            sqlx::query("SELECT pg_notify($1, $2)")
                .bind(&done)
                .bind(format!(r#"{{"id":"{}","status":"complete"}}"#, Uuid::now_v7()))
                .execute(&pool)
                .await
                .unwrap();
        }
        sqlx::query("SELECT pg_notify($1, 'enqueue')")
            .bind(pgqueue::__test_support::notify_channel(queue.name()))
            .execute(&pool)
            .await
            .unwrap();

        // Notifications arrive in commit order, so any completion wakeup would precede the enqueue wakeup.
        tokio::time::timeout(Duration::from_secs(5), wakeups.recv())
            .await
            .expect("the enqueue did not wake fetchers")
            .unwrap();
        assert!(
            tokio::time::timeout(Duration::from_millis(50), wakeups.recv()).await.is_err(),
            "a completion woke fetchers"
        );
    }

    // 6. Finishes, queued aborts, and dropped-attempt recoveries notify only awaited jobs.
    //    PostgreSQL delivers `NOTIFY` in strict commit order, so seeing each awaited job's UUID as the very next
    //    notification proves the preceding committed silent action emitted nothing.
    {
        let queue = db.another_queue(|b| b.name("q13a-awaited-only")).await;
        let mut completions = listen(&pool, &pgqueue::__test_support::done_channel(queue.name())).await;
        let payload_of = |notification: sqlx::postgres::PgNotification| -> serde_json::Value {
            serde_json::from_str(notification.payload()).expect("completion payload is JSON")
        };

        let silent = queue.enqueue_raw(new_job("silent", |_| {})).await.unwrap().unwrap();
        let awaited = queue.enqueue_raw(new_job("awaited", |_| {})).await.unwrap().unwrap();
        mark_awaited(&db, awaited).await;
        let active = queue.dequeue(2, Uuid::now_v7()).await.unwrap();
        let silent_row = active.iter().find(|job| job.id == silent).unwrap();
        let awaited_row = active.iter().find(|job| job.id == awaited).unwrap();
        assert!(queue.finish(silent_row, JobStatus::Complete, None, None).await.unwrap());
        assert!(queue.finish(awaited_row, JobStatus::Failed, None, Some("failed: boom")).await.unwrap());
        let payload = payload_of(expect_notification(&mut completions, "finishing an awaited job").await);
        assert_eq!(payload, json!({"id": awaited, "status": "failed"}));

        let silent = queue.enqueue_raw(new_job("silent-queued", |_| {})).await.unwrap().unwrap();
        assert!(queue.abort_job(silent, "not needed").await.unwrap());
        let awaited = queue.enqueue_raw(new_job("awaited-queued", |_| {})).await.unwrap().unwrap();
        mark_awaited(&db, awaited).await;
        assert!(queue.abort_job(awaited, "not needed").await.unwrap());
        let payload = payload_of(expect_notification(&mut completions, "aborting an awaited queued job").await);
        assert_eq!(payload, json!({"id": awaited, "status": "aborted"}));

        let consumer = leased_consumer(&queue, Uuid::now_v7()).await;
        let silent =
            queue.enqueue_raw(with_config("silent-dropped", |config| config.max_attempts = 1)).await.unwrap().unwrap();
        drop(consumer.dequeue(1).await.unwrap());
        wait_for_some(
            Duration::from_secs(10),
            Duration::from_millis(10),
            "dropped attempt was not aborted",
            || async { queue.fetch_job(silent).await.unwrap().filter(|row| row.status.is_terminal()) },
        )
        .await;
        let awaited =
            queue.enqueue_raw(with_config("awaited-dropped", |config| config.max_attempts = 1)).await.unwrap().unwrap();
        mark_awaited(&db, awaited).await;
        drop(consumer.dequeue(1).await.unwrap());
        let payload = payload_of(expect_notification(&mut completions, "recovering an awaited dropped attempt").await);
        assert_eq!(payload, json!({"id": awaited, "status": "aborted"}));
    }
}

#[sqlx::test(migrations = "./migrations")]
async fn test_notify_throttle_limits_wakeups_and_releases_unused_slots(pool: PgPool) {
    #[pgqueue::job]
    async fn retry_keyed(_: ()) -> anyhow::Result<()> {
        Ok(())
    }

    let db = TestDb::new(pool.clone()).await;

    // 1. Throttle emits one wakeup per window per handle, opens a fresh slot after expiry, covers keyed enqueues, and
    //    is disabled by `Duration::ZERO`.
    {
        let queue = db.another_queue(|b| b.name("q13b-window").notify_throttle(Duration::from_secs(60))).await;
        let channel = pgqueue::__test_support::notify_channel(queue.name());
        let mut wakeups = listen(&pool, &channel).await;

        for n in 0..3 {
            queue.enqueue_raw(new_job(&format!("throttled-{n}"), |_| {})).await.unwrap();
        }
        expect_notification(&mut wakeups, "the first enqueue in a window").await;
        assert_no_notification_before_sentinel(&pool, &mut wakeups, &channel, "an enqueue inside the window").await;
        assert_eq!(queue.counts().await.unwrap().queued, 3, "throttling the wakeup never drops the job");

        let unthrottled = db.another_queue(|b| b.name("q13b-window")).await;
        unthrottled.enqueue_raw(new_job("other-handle", |_| {})).await.unwrap();
        expect_notification(&mut wakeups, "an unthrottled handle").await;

        let short = db.another_queue(|b| b.name("q13b-window").notify_throttle(Duration::from_millis(100))).await;
        short.enqueue_raw(new_job("short-1", |_| {})).await.unwrap();
        expect_notification(&mut wakeups, "the first enqueue of a short window").await;
        short.enqueue_raw(new_job("short-2", |_| {})).await.unwrap();
        assert_no_notification_before_sentinel(&pool, &mut wakeups, &channel, "the second enqueue of a short window")
            .await;
        tokio::time::sleep(Duration::from_millis(130)).await;
        short.enqueue_raw(new_job("short-3", |_| {})).await.unwrap();
        expect_notification(&mut wakeups, "an enqueue after the window elapsed").await;

        let keyed = db.another_queue(|b| b.name("q13b-window").notify_throttle(Duration::from_secs(60))).await;
        keyed.enqueue_raw(new_job("keyed-1", |job| job.dedupe_key = Some("keyed-1".into()))).await.unwrap();
        expect_notification(&mut wakeups, "the first keyed enqueue in a window").await;
        keyed.enqueue_raw(new_job("keyed-2", |job| job.dedupe_key = Some("keyed-2".into()))).await.unwrap();
        assert_no_notification_before_sentinel(&pool, &mut wakeups, &channel, "a keyed enqueue inside the window")
            .await;

        let disabled = db.another_queue(|b| b.name("q13b-window").notify_throttle(Duration::ZERO)).await;
        disabled.enqueue_raw(new_job("disabled-1", |_| {})).await.unwrap();
        disabled.enqueue_raw(new_job("disabled-2", |_| {})).await.unwrap();
        expect_notification(&mut wakeups, "the first enqueue with the throttle disabled").await;
        expect_notification(&mut wakeups, "the second enqueue with the throttle disabled").await;
    }

    // 2. Deduplicated enqueues and timed-out lock slices release their throttle slot instead of spending it.
    {
        let queue = db.another_queue(|b| b.name("q13b-dedupe")).await;
        let channel = pgqueue::__test_support::notify_channel(queue.name());
        let mut wakeups = listen(&pool, &channel).await;

        queue.enqueue_raw(new_job("seeded", |job| job.dedupe_key = Some("held-key".into()))).await.unwrap();
        expect_notification(&mut wakeups, "the initial seeded job").await;

        let throttled = db.another_queue(|b| b.name("q13b-dedupe").notify_throttle(Duration::from_secs(60))).await;
        let dup =
            throttled.enqueue_raw(new_job("seeded", |job| job.dedupe_key = Some("held-key".into()))).await.unwrap();
        assert!(dup.is_deduplicated(), "expected deduplication against the active row");
        assert_no_notification_before_sentinel(&pool, &mut wakeups, &channel, "a deduplicated enqueue").await;

        throttled.enqueue_raw(new_job("fresh", |_| {})).await.unwrap();
        expect_notification(&mut wakeups, "a fresh enqueue after a deduplicated one").await;

        let retry_throttled =
            db.another_queue(|b| b.name("q13b-dedupe").notify_throttle(Duration::from_secs(60))).await;
        pgqueue::__test_support::set_lock_timeouts(
            &retry_throttled,
            Duration::from_secs(1),
            Duration::from_millis(100),
        );
        let mut holder = pool.begin().await.unwrap();
        queue
            .enqueue_raw_in(&mut holder, new_job("retry_keyed", |job| job.dedupe_key = Some("retry-key".into())))
            .await
            .unwrap();
        let waiter = {
            let queue = retry_throttled.clone();
            tokio::spawn(async move {
                let _ = queue
                    .enqueue_and_wait(retry_keyed::job(()).dedupe_key("retry-key"), Some(Duration::from_secs(5)))
                    .await;
            })
        };
        wait_for_second_lock_wait(&pool, "%pgqueue.enqueue_keyed(%").await;
        holder.rollback().await.unwrap();
        expect_notification(&mut wakeups, "an awaited enqueue after a lock-timeout retry").await;
        waiter.abort();
        let _ = waiter.await;
    }

    // 3. So does a batch whose commit is refused a lock, for the try that lands.
    {
        sqlx::raw_sql(
            "CREATE FUNCTION wait_at_commit() RETURNS trigger LANGUAGE plpgsql AS $$
             BEGIN PERFORM pg_advisory_xact_lock(4711); RETURN NULL; END $$;
             CREATE CONSTRAINT TRIGGER wait_at_commit AFTER INSERT ON pgqueue.jobs DEFERRABLE INITIALLY DEFERRED
             FOR EACH ROW EXECUTE FUNCTION wait_at_commit()",
        )
        .execute(&pool)
        .await
        .unwrap();
        let queue = db.another_queue(|b| b.name("q13b-commit").notify_throttle(Duration::from_secs(60))).await;
        pgqueue::__test_support::set_lock_timeouts(&queue, Duration::from_secs(1), Duration::from_millis(100));
        let mut wakeups = listen(&pool, &pgqueue::__test_support::notify_channel(queue.name())).await;
        let mut holder = pool.begin().await.unwrap();
        sqlx::query("SELECT pg_advisory_xact_lock(4711)").execute(&mut *holder).await.unwrap();
        let batch = tokio::spawn(async move { queue.enqueue_batch([retry_keyed::job(())]).await.map(drop) });
        wait_for_second_lock_wait(&pool, "COMMIT").await;
        holder.rollback().await.unwrap();
        batch.await.unwrap().unwrap();
        expect_notification(&mut wakeups, "a batch after a refused commit").await;
    }
}

/// Returns once a statement like `statement` waits for a lock again, after its first wait timed out.
async fn wait_for_second_lock_wait(pool: &PgPool, statement: &str) {
    let waiting_since = || async {
        sqlx::query_scalar::<_, String>(
            "SELECT lock.waitstart::text
             FROM pg_locks AS lock
             JOIN pg_stat_activity AS activity ON activity.pid = lock.pid
             WHERE activity.datname = current_database()
               AND NOT lock.granted
               AND lock.waitstart IS NOT NULL
               AND activity.query LIKE $1
             LIMIT 1",
        )
        .bind(statement)
        .fetch_optional(pool)
        .await
        .unwrap()
    };
    let (timeout, interval) = (Duration::from_secs(5), Duration::from_millis(10));
    let first = wait_for_some(timeout, interval, "the statement met no lock", waiting_since).await;
    wait_until(timeout, interval, "the statement did not wait again", || async {
        waiting_since().await.is_some_and(|since| since != first)
    })
    .await;
}
