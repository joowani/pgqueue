//! Job API, typed macro, enqueue-and-wait, and batch integration tests.

mod enqueue_and_wait {
    //! Request/response tests: `Queue::enqueue_and_wait` and `JobHandle::wait`,
    //! completion-NOTIFY driven with polling fallback.

    use std::collections::HashSet;
    use std::time::Duration;

    use pgqueue::{Error, JobErrorKind, JobRetention, JobState, JobStatus, Queue, Worker, WorkerTimers};
    use sqlx::PgPool;
    use tokio_util::sync::CancellationToken;

    use crate::{
        EnqueueResultTestExt, QueueProtocolTestExt, TestDb, advisory_lock_waiters, hold_row_lock, lock_waiters,
        pool_with_max, stop_run, wait_for_done_listener, wait_for_done_listeners,
    };

    const JOB_OUTCOME_READ: &str = "%SELECT status, attempts, awaited%FROM pgqueue.job_outcome(%";

    #[pgqueue::job]
    async fn double(args: u32) -> anyhow::Result<u32> {
        Ok(args * 2)
    }

    #[pgqueue::job(max_attempts = 1)]
    async fn fails_if_odd(args: u32) -> anyhow::Result<u32> {
        anyhow::ensure!(args.is_multiple_of(2), "odd number {args}");
        Ok(args)
    }

    #[pgqueue::job(result_ttl_ms = 0)]
    async fn ephemeral(_: ()) -> anyhow::Result<u32> {
        Ok(7)
    }

    #[pgqueue::job(max_attempts = 1, timeout_ms = 30_000)]
    async fn very_slow(_: ()) -> anyhow::Result<()> {
        std::future::pending().await
    }

    #[pgqueue::job]
    async fn shared(_: (), tag: JobState<String>) -> anyhow::Result<String> {
        Ok(tag.0)
    }

    #[pgqueue::job(failed_ttl_ms = 0)]
    async fn forgets_failures(_: ()) -> anyhow::Result<u32> {
        Ok(1)
    }

    async fn is_awaited(queue: &Queue, id: uuid::Uuid) -> bool {
        sqlx::query_scalar::<_, bool>("SELECT awaited FROM pgqueue.jobs WHERE id = $1")
            .bind(id)
            .fetch_one(queue.pool())
            .await
            .expect("read awaited")
    }

    /// Starts a background worker for the given queue with all test handlers.
    fn spawn_worker(queue: Queue) -> (CancellationToken, tokio::task::JoinHandle<Result<(), Error>>) {
        let worker = Worker::builder(queue)
            .register_job(double)
            .register_job(fails_if_odd)
            .register_job(ephemeral)
            .register_job(very_slow)
            .register_job(shared)
            .state("from-state".to_string())
            .timers(WorkerTimers {
                abort: Duration::from_millis(50),
                schedule: Duration::from_millis(200),
                sweep: Duration::from_secs(60),
                worker_info: Duration::from_secs(1),
            })
            .poll_interval(Duration::from_millis(50))
            .concurrency(4)
            .build()
            .unwrap();
        let token = CancellationToken::new();
        (token.clone(), tokio::spawn(worker.run_until(token)))
    }

    /// A new `enqueue_and_wait` inserts the flag directly, while a plain `wait` or deduplicated
    /// `enqueue_and_wait` registers on the existing live row; once a worker runs, typed results,
    /// failures, state-backed handlers, and revived terminal dedupe keys all resolve.
    #[sqlx::test(migrations = "./migrations")]
    async fn test_enqueue_and_wait_registers_and_resolves_typed_results(pool: PgPool) {
        let db = TestDb::new(pool.clone()).await;

        let plain = db.queue.enqueue(double::job(4)).await.unwrap().unwrap();
        assert!(!is_awaited(&db.queue, plain.id()).await, "a plain enqueue is not awaited");
        let plain_wait = tokio::spawn({
            let plain = plain.clone();
            async move { plain.wait(Some(Duration::from_secs(30))).await }
        });
        crate::wait_until(Duration::from_secs(5), Duration::from_millis(10), "wait did not register", || async {
            is_awaited(&db.queue, plain.id()).await
        })
        .await;

        let keyed = db.queue.enqueue(double::job(5).dedupe_key("keyed")).await.unwrap().unwrap();
        assert!(!is_awaited(&db.queue, keyed.id()).await);
        let deduplicated_wait = tokio::spawn({
            let queue = db.queue.clone();
            async move { queue.enqueue_and_wait(double::job(6).dedupe_key("keyed"), Some(Duration::from_secs(30))).await }
        });
        crate::wait_until(
            Duration::from_secs(5),
            Duration::from_millis(10),
            "dedupe wait did not register",
            || async { is_awaited(&db.queue, keyed.id()).await },
        )
        .await;

        let fresh_wait = tokio::spawn({
            let queue = db.queue.clone();
            async move { queue.enqueue_and_wait(double::job(7).dedupe_key("fresh"), Some(Duration::from_secs(30))).await }
        });
        let fresh = crate::wait_for_some(Duration::from_secs(5), Duration::from_millis(10), "no fresh row", || async {
            sqlx::query_scalar::<_, uuid::Uuid>("SELECT id FROM pgqueue.jobs WHERE dedupe_key = 'fresh'")
                .fetch_optional(db.queue.pool())
                .await
                .unwrap()
        })
        .await;
        assert!(is_awaited(&db.queue, fresh).await, "enqueue_and_wait inserts the row already awaited");

        let (stop, worker) = spawn_worker(db.queue.clone());
        assert_eq!(plain_wait.await.unwrap().unwrap(), 8);
        assert_eq!(deduplicated_wait.await.unwrap().unwrap(), 10, "the existing job's result");
        assert_eq!(fresh_wait.await.unwrap().unwrap(), 14);

        let result: u32 = db.queue.enqueue_and_wait(double::job(21), Some(Duration::from_secs(10))).await.unwrap();
        assert_eq!(result, 42);

        let err = db.queue.enqueue_and_wait(fails_if_odd::job(3), Some(Duration::from_secs(10))).await.unwrap_err();
        match err {
            Error::Job(job_error) => {
                assert_eq!(job_error.kind, JobErrorKind::Failed);
                assert_eq!(job_error.message, "odd number 3");
            }
            other => panic!("expected Error::Job, got {other}"),
        }

        let first = db.queue.enqueue(double::job(2).dedupe_key("reusable")).await.unwrap().unwrap();
        assert_eq!(first.wait(Some(Duration::from_secs(10))).await.unwrap(), 4);
        let scheduled_at = first.fetch_job().await.unwrap().scheduled_at;
        let second = db
            .queue
            .enqueue_and_wait(double::job(3).dedupe_key("reusable").at(scheduled_at), Some(Duration::from_secs(10)))
            .await
            .unwrap();
        assert_eq!(second, 6, "the terminal row must run again");

        let out: String = db.queue.enqueue_and_wait(shared::job(()), Some(Duration::from_secs(10))).await.unwrap();
        assert_eq!(out, "from-state");

        stop_run(&stop, worker).await;
    }

    /// Covers config/retention rejections, terminal/missing/expired reads, read-only retained reads,
    /// finish-vs-registration races, dedupe-hit waits, and repeated dedupe-key reuse.
    #[sqlx::test(migrations = "./migrations")]
    async fn test_wait_validates_retention_reads_terminal_outcomes_and_handles_dedupe_hits(pool: PgPool) {
        let db = TestDb::new(pool.clone()).await;

        // Pre-enqueue rejections must not enqueue rows or start the completion listener.
        let error = db.queue.enqueue_and_wait(ephemeral::job(()), Some(Duration::from_secs(1))).await.unwrap_err();
        assert!(matches!(error, Error::Config(_)), "{error}");
        assert_eq!(db.queue.counts().await.unwrap().queued, 0);

        let error =
            db.queue.enqueue_and_wait(forgets_failures::job(()), Some(Duration::from_secs(1))).await.unwrap_err();
        assert!(matches!(error, Error::Config(_)), "{error}");
        assert_eq!(db.queue.counts().await.unwrap().queued, 0, "refused before enqueue");

        db.queue.enqueue(very_slow::job(()).dedupe_key("shared-key")).await.unwrap().unwrap();
        let error = db
            .queue
            .enqueue_and_wait(double::job(1).dedupe_key("shared-key"), Some(Duration::from_secs(1)))
            .await
            .unwrap_err();
        assert!(error.to_string().contains("belongs to job"), "{error}");
        assert!(
            pgqueue::__test_support::set_listener_probe(&db.queue, Duration::from_secs(1), Duration::from_secs(1)),
            "a rejected enqueue_and_wait must not start the notification listener",
        );

        pgqueue::__test_support::set_wait_poll_intervals(
            &db.queue,
            Duration::from_millis(50),
            Duration::from_millis(100),
        );

        // Durable retention is required for failures as well as results, including on deduplicated owners.
        let forgets = db.queue.enqueue(forgets_failures::job(())).await.unwrap().unwrap();
        let error = forgets.wait(Some(Duration::from_secs(1))).await.unwrap_err();
        assert!(matches!(error, Error::Config(_)), "{error}");

        db.queue.enqueue(forgets_failures::job(()).dedupe_key("k")).await.unwrap();
        let durable = forgets_failures::job(()).failed_retention(JobRetention::Forever).dedupe_key("k");
        let error = db.queue.enqueue_and_wait(durable, Some(Duration::from_secs(1))).await.unwrap_err();
        assert!(matches!(error, Error::Config(_)), "{error}");

        let ephemeral_handle = db.queue.enqueue(ephemeral::job(())).await.unwrap().unwrap();
        let error = ephemeral_handle.wait_value(Some(Duration::from_secs(1))).await.unwrap_err();
        assert!(matches!(error, Error::Config(_)), "{error}");
        assert_eq!(ephemeral_handle.fetch_job().await.unwrap().status, JobStatus::Queued);

        let owner = db.queue.enqueue(ephemeral::job(()).dedupe_key("ephemeral-owner")).await.unwrap().unwrap();
        let error = db
            .queue
            .enqueue_and_wait(
                ephemeral::job(()).dedupe_key("ephemeral-owner").retention(JobRetention::Forever),
                Some(Duration::from_secs(1)),
            )
            .await
            .unwrap_err();
        assert!(matches!(error, Error::Config(_)), "{error}");
        assert_eq!(owner.fetch_job().await.unwrap().status, JobStatus::Queued);

        // Waiting on a missing row reports JobNotFound.
        let missing = db.queue.enqueue(double::job(1)).await.unwrap().unwrap();
        sqlx::query("DELETE FROM pgqueue.jobs WHERE id = $1").bind(missing.id()).execute(&pool).await.unwrap();
        let err = missing.wait_value(Some(Duration::from_secs(2))).await.unwrap_err();
        assert!(matches!(err, Error::JobNotFound(_)), "{err}");

        // Waiting reads only the terminal outcome and reports unreadable complete results immediately.
        for status in ["failed", "complete"] {
            let handle = db.queue.enqueue(double::job(4)).await.unwrap().unwrap();
            sqlx::query(
                "UPDATE pgqueue.jobs SET status = $2, error = 'failed', completed_at = now(),
                     result = (repeat('[', 130) || '0' || repeat(']', 130))::jsonb WHERE id = $1",
            )
            .bind(handle.id())
            .bind(status)
            .execute(&pool)
            .await
            .unwrap();
            let error = tokio::time::timeout(Duration::from_secs(3), handle.wait(None))
                .await
                .expect("wait retried an unreadable row indefinitely")
                .unwrap_err();
            if status == "failed" {
                assert!(matches!(error, Error::Job(_)), "{error}");
            } else {
                assert!(matches!(error, Error::Db(sqlx::Error::ColumnDecode { .. })), "{error}");
            }
        }

        // Retained terminal reads take no write lock, outcome reads obey the caller's deadline, and a finish
        // racing registration is rechecked without relying on a notification.
        let one_conn = TestDb::new(pool_with_max(&pool, 1).await).await;
        let retained = one_conn.queue.enqueue(double::job(4)).await.unwrap().unwrap();
        sqlx::query("UPDATE pgqueue.jobs SET status = 'complete', result = '8', completed_at = now() WHERE id = $1")
            .bind(retained.id())
            .execute(&pool)
            .await
            .unwrap();
        let mut holder = pool.begin().await.unwrap();
        sqlx::query("LOCK TABLE pgqueue.jobs IN SHARE MODE").execute(&mut *holder).await.unwrap();
        assert_eq!(retained.wait(Some(Duration::from_secs(1))).await.unwrap(), 8);
        holder.rollback().await.unwrap();
        assert!(!is_awaited(&one_conn.queue, retained.id()).await);

        let timed_ephemeral = one_conn.queue.enqueue(ephemeral::job(())).await.unwrap().unwrap();
        let held = one_conn.pool.acquire().await.unwrap();
        let started = tokio::time::Instant::now();
        let error = timed_ephemeral.wait_value(Some(Duration::from_millis(100))).await.unwrap_err();
        assert!(matches!(error, Error::WaitTimeout), "{error}");
        assert!(started.elapsed() < Duration::from_secs(1), "the outcome read escaped the caller's deadline");
        drop(held);

        let racing = one_conn.queue.enqueue(double::job(4)).await.unwrap().unwrap();
        let racing_id = racing.id();
        let mut holder = pool.begin().await.unwrap();
        sqlx::query("LOCK TABLE pgqueue.jobs IN SHARE MODE").execute(&mut *holder).await.unwrap();
        let wait = tokio::spawn(async move { racing.wait(Some(Duration::from_secs(10))).await });
        crate::wait_for_lock_waiter(&db, "%UPDATE pgqueue.jobs SET awaited%", "registration never started").await;
        sqlx::query("UPDATE pgqueue.jobs SET status = 'complete', result = '8', completed_at = now() WHERE id = $1")
            .bind(racing_id)
            .execute(&mut *holder)
            .await
            .unwrap();
        holder.commit().await.unwrap();
        assert_eq!(wait.await.unwrap().unwrap(), 8);
        assert!(!is_awaited(&one_conn.queue, racing_id).await);

        // Purging a completed row atomically with its NOTIFY reports ResultExpired.
        let purged = db.queue.enqueue(double::job(21)).await.unwrap().unwrap();
        let waiter = {
            let purged = purged.clone();
            tokio::spawn(async move { purged.wait(Some(Duration::from_secs(5))).await })
        };
        wait_for_done_listener(&db).await;
        let channel = pgqueue::__test_support::done_channel(db.queue.name());
        let payload = format!(r#"{{"id":"{}","status":"complete"}}"#, purged.id());
        let mut tx = db.queue.pool().begin().await.unwrap();
        sqlx::query("DELETE FROM pgqueue.jobs WHERE id = $1").bind(purged.id()).execute(&mut *tx).await.unwrap();
        sqlx::query("SELECT pg_notify($1, $2)").bind(channel.as_str()).bind(payload).execute(&mut *tx).await.unwrap();
        tx.commit().await.unwrap();
        let err = waiter.await.unwrap().unwrap_err();
        assert!(matches!(err, Error::ResultExpired(id) if id == purged.id()), "{err}");

        // enqueue_and_wait on a dedupe hit attaches to the existing live job.
        let existing = db.queue.enqueue(very_slow::job(()).dedupe_key("singleton")).await.unwrap().unwrap();
        let queue = db.queue.clone();
        let waiter = tokio::spawn(async move {
            queue.enqueue_and_wait(very_slow::job(()).dedupe_key("singleton"), Some(Duration::from_secs(10))).await
        });
        wait_for_done_listener(&db).await;
        crate::wait_until(
            Duration::from_secs(5),
            Duration::from_millis(10),
            "enqueue_and_wait never attached to the existing job",
            || async { is_awaited(&db.queue, existing.id()).await },
        )
        .await;
        assert!(existing.abort("cancelled by test").await.unwrap());
        match waiter.await.unwrap().unwrap_err() {
            Error::Job(job_error) => assert_eq!(job_error.kind, JobErrorKind::Aborted),
            other => panic!("expected Error::Job, got {other}"),
        }

        // Repeated dedupe-key reuse creates distinct occurrences and preserves every result.
        sqlx::query("DELETE FROM pgqueue.jobs").execute(&pool).await.unwrap();
        let worker_id = uuid::Uuid::now_v7();
        let mut occurrence_ids = HashSet::new();
        let mut handles = Vec::new();
        for value in 0..16_u32 {
            let handle = db
                .queue
                .enqueue(double::job(value).dedupe_key("hot-key"))
                .await
                .unwrap()
                .expect("the prior occurrence is terminal");
            assert!(occurrence_ids.insert(handle.id()), "key reuse must create a distinct occurrence");
            let active = db.queue.dequeue(1, worker_id).await.unwrap().remove(0);
            assert_eq!(active.id, handle.id());
            assert!(
                db.queue.finish(&active, JobStatus::Complete, Some(serde_json::json!(value * 2)), None).await.unwrap()
            );
            handles.push((value, handle));
        }

        let mut waits = tokio::task::JoinSet::new();
        for (value, handle) in handles {
            waits.spawn(async move { (value, handle.wait(Some(Duration::from_secs(5))).await.unwrap()) });
        }
        while let Some(result) = waits.join_next().await {
            let (value, output) = result.unwrap();
            assert_eq!(output, value * 2);
        }
    }

    /// Times `call` out three times — exceeding the queue's two connections, as a caller retrying on every
    /// timeout would — and then requires the queue to still have a connection to give, with nothing left queued.
    async fn assert_timed_out_calls_give_their_connections_back<T: std::fmt::Debug>(
        db: &TestDb,
        pool: &PgPool,
        mut call: impl AsyncFnMut() -> Result<T, Error>,
    ) {
        for _ in 0..3 {
            let error = call().await.unwrap_err();
            assert!(matches!(error, Error::WaitTimeout), "{error}");
        }
        tokio::time::timeout(Duration::from_secs(5), db.queue.counts())
            .await
            .expect("timed-out calls kept the queue's connections")
            .unwrap();
        crate::wait_until(
            Duration::from_secs(5),
            Duration::from_millis(10),
            "a call left a lock wait behind",
            || async { lock_waiters(pool, None).await == 0 },
        )
        .await;
    }

    /// Timed-out enqueues (unprocessed, table-locked keyless, dedupe-locked keyed, and deduplicated onto a
    /// locked live row) all bound server lock waits and return their pooled connections at the deadline.
    #[sqlx::test(migrations = "./migrations")]
    async fn test_timed_out_enqueues_return_their_connections(pool: PgPool) {
        let db = TestDb::new(pool_with_max(&pool, 2).await).await;
        let timeout = Duration::from_millis(80);

        // Keyless enqueue under a SHARE table lock (admits counts(), blocks inserts).
        let mut holder = pool.begin().await.unwrap();
        sqlx::query("LOCK TABLE pgqueue.jobs IN SHARE MODE").execute(&mut *holder).await.unwrap();
        assert_timed_out_calls_give_their_connections_back(&db, &pool, async || {
            db.queue.enqueue_and_wait(double::job(1), Some(timeout)).await
        })
        .await;
        holder.rollback().await.unwrap();
        assert_eq!(db.queue.counts().await.unwrap().queued, 0);

        // No worker processing.
        let err = db.queue.enqueue_and_wait(double::job(1), Some(timeout)).await.unwrap_err();
        assert!(matches!(err, Error::WaitTimeout), "{err}");

        // Keyed enqueue blocked on an uncommitted dedupe holder.
        let mut holder = pool.begin().await.unwrap();
        db.queue.enqueue_in(&mut holder, double::job(1).dedupe_key("held")).await.unwrap().unwrap();
        assert_timed_out_calls_give_their_connections_back(&db, &pool, async || {
            tokio::time::timeout(
                Duration::from_secs(5),
                db.queue.enqueue_and_wait(double::job(2).dedupe_key("held"), Some(timeout)),
            )
            .await
            .expect("the enqueue outlived the caller's timeout")
        })
        .await;
        holder.rollback().await.unwrap();

        // Deduplicated enqueue_and_wait onto a live job whose row is locked.
        let existing = db.queue.enqueue(double::job(1).dedupe_key("locked-existing")).await.unwrap().unwrap();
        let holder = hold_row_lock(&pool, existing.id()).await;
        assert_timed_out_calls_give_their_connections_back(&db, &pool, async || {
            db.queue.enqueue_and_wait(double::job(2).dedupe_key("locked-existing"), Some(timeout)).await
        })
        .await;
        holder.rollback().await.unwrap();
    }

    /// Timed-out waits on claimed rows, locked rows, and table-locked registration/outcome reads all return
    /// their pooled connections and leave no lock wait behind.
    #[sqlx::test(migrations = "./migrations")]
    async fn test_timed_out_waits_return_their_connections(pool: PgPool) {
        let db = TestDb::new(pool_with_max(&pool, 2).await).await;
        let timeout = Duration::from_millis(80);

        // Row held by an uncommitted dequeue claim.
        let claimed_handle = db.queue.enqueue(double::job(1)).await.unwrap().unwrap();
        let mut claim = pool.begin().await.unwrap();
        let claimed = sqlx::query_as::<_, pgqueue::JobRow>(pgqueue::__test_support::dequeue_claim_sql())
            .bind(db.queue.name())
            .bind(i16::MIN)
            .bind(i16::MAX)
            .bind(1_i64)
            .bind(uuid::Uuid::now_v7())
            .bind(false)
            .bind(pgqueue::__test_support::claim_resolution_lock_key(&db.database))
            .fetch_all(&mut *claim)
            .await
            .unwrap();
        assert_eq!(claimed.iter().map(|job| job.id).collect::<Vec<_>>(), [claimed_handle.id()]);
        assert_timed_out_calls_give_their_connections_back(&db, &pool, async || {
            claimed_handle.wait(Some(timeout)).await
        })
        .await;
        claim.rollback().await.unwrap();

        // Row locked by an operator's SELECT ... FOR UPDATE.
        let locked_handle = db.queue.enqueue(double::job(1)).await.unwrap().unwrap();
        let holder = hold_row_lock(&pool, locked_handle.id()).await;
        assert_timed_out_calls_give_their_connections_back(&db, &pool, async || {
            locked_handle.wait(Some(timeout)).await
        })
        .await;
        holder.rollback().await.unwrap();

        // Table-locked registration and outcome reads.
        let ephemeral_handle = db.queue.enqueue(ephemeral::job(())).await.unwrap().unwrap();
        let mut holder = pool.begin().await.unwrap();
        sqlx::query("LOCK TABLE pgqueue.jobs IN SHARE MODE").execute(&mut *holder).await.unwrap();
        assert_timed_out_calls_give_their_connections_back(&db, &pool, async || {
            locked_handle.wait(Some(timeout)).await
        })
        .await;
        // The immediate-deletion path only reads the outcome. Block reads too, then check the server
        // directly since an ordinary counts() would itself wait behind this lock.
        sqlx::query("LOCK TABLE pgqueue.jobs IN ACCESS EXCLUSIVE MODE").execute(&mut *holder).await.unwrap();
        let error = ephemeral_handle.wait(Some(timeout)).await.unwrap_err();
        assert!(matches!(error, Error::WaitTimeout), "{error}");
        crate::wait_until(Duration::from_secs(5), Duration::from_millis(10), "outcome read stayed queued", || async {
            lock_waiters(&pool, None).await == 0
        })
        .await;
        holder.rollback().await.unwrap();
    }

    /// A queue over connections whose sessions start with `setting` set, as a role or connection default would.
    async fn queue_with_session_timeout(pool: &PgPool, setting: &str, timeout: &str) -> TestDb {
        let options = pool.connect_options().as_ref().clone().options([(setting, timeout)]);
        let db =
            TestDb::new(sqlx::postgres::PgPoolOptions::new().max_connections(2).connect_with(options).await.unwrap())
                .await;
        pgqueue::__test_support::set_lock_timeouts(&db.queue, Duration::from_millis(250), Duration::from_millis(150));
        db
    }

    /// The deadline's bound never lengthens a stricter `lock_timeout` the session already has: that refusal is the
    /// operator's setting at work, not the caller's deadline, and surfaces as the database error it is. A session
    /// setting longer than the time left is tightened to the deadline, exactly as no setting at all is.
    #[sqlx::test(migrations = "./migrations")]
    async fn test_enqueue_and_wait_keeps_a_shorter_session_lock_timeout(pool: PgPool) {
        let mut holder = pool.begin().await.unwrap();
        let (strict, longer, lenient) = tokio::join!(
            queue_with_session_timeout(&pool, "lock_timeout", "50ms"),
            queue_with_session_timeout(&pool, "lock_timeout", "250ms"),
            queue_with_session_timeout(&pool, "lock_timeout", "60s"),
        );
        strict.queue.enqueue_in(&mut holder, double::job(1).dedupe_key("held")).await.unwrap().unwrap();

        let (strict_res, longer_res, lenient_res) = tokio::join!(
            tokio::time::timeout(
                Duration::from_secs(10),
                strict.queue.enqueue_and_wait(double::job(2).dedupe_key("held"), Some(Duration::from_secs(30))),
            ),
            tokio::time::timeout(
                Duration::from_secs(10),
                longer.queue.enqueue_and_wait(double::job(2).dedupe_key("held"), Some(Duration::from_secs(30))),
            ),
            lenient.queue.enqueue_and_wait(double::job(2).dedupe_key("held"), Some(Duration::from_millis(80))),
        );
        for res in [strict_res, longer_res] {
            let error = res.expect("the session's shorter lock_timeout was lengthened to the deadline").unwrap_err();
            assert!(
                matches!(
                    &error,
                    Error::Db(sqlx::Error::Database(refusal)) if refusal.code().as_deref() == Some("55P03")
                ),
                "{error}"
            );
        }
        let error = lenient_res.unwrap_err();
        assert!(matches!(error, Error::WaitTimeout), "{error}");
        crate::wait_until(
            Duration::from_secs(5),
            Duration::from_millis(10),
            "the session's longer lock_timeout outlasted the deadline",
            || async { advisory_lock_waiters(&pool).await == 0 },
        )
        .await;
        holder.rollback().await.unwrap();
    }

    /// A call that waits for a lock sends a statement for each stretch of the wait. The session's other timeouts ended
    /// only the first stretch longer than they are, so a call could take three times as long as they allow.
    #[sqlx::test(migrations = "./migrations")]
    async fn test_a_session_timeout_bounds_a_lock_wait_as_a_whole(pool: PgPool) {
        let mut holder = pool.begin().await.unwrap();
        let queues = tokio::join!(
            queue_with_session_timeout(&pool, "statement_timeout", "2s"),
            queue_with_session_timeout(&pool, "transaction_timeout", "2s"),
        );
        queues.0.queue.enqueue_in(&mut holder, double::job(1).dedupe_key("held")).await.unwrap().unwrap();
        let refused = tokio::join!(
            queues.0.queue.enqueue(double::job(2).dedupe_key("held")),
            queues.1.queue.enqueue(double::job(2).dedupe_key("held")),
        );
        for refused in [refused.0, refused.1] {
            let error = refused.map(drop).unwrap_err();
            // The stretch that used up what the session allows was refused as the ones before it were. A timeout that
            // ended one itself has a code of its own.
            assert!(
                matches!(
                    &error,
                    Error::Db(sqlx::Error::Database(refusal)) if refusal.code().as_deref() == Some("55P03")
                ),
                "{error}"
            );
        }
        holder.rollback().await.unwrap();
    }

    #[sqlx::test(migrations = "./migrations")]
    async fn test_cancelling_an_awaited_publish_ends_its_lock_wait(pool: PgPool) {
        let warm = sqlx::postgres::PgPoolOptions::new()
            .min_connections(4)
            .max_connections(4)
            .connect_with(pool.connect_options().as_ref().clone())
            .await
            .unwrap();
        let db = TestDb::new(warm).await;
        pgqueue::__test_support::set_lock_timeouts(&db.queue, Duration::from_millis(250), Duration::from_millis(200));

        let mut holder = pool.begin().await.unwrap();
        db.queue.enqueue_in(&mut holder, double::job(1).dedupe_key("key-a")).await.unwrap();
        db.queue.enqueue_in(&mut holder, double::job(1).dedupe_key("key-b")).await.unwrap();
        sqlx::query("LOCK TABLE pgqueue.jobs IN SHARE MODE").execute(&mut *holder).await.unwrap();

        let long = Some(Duration::from_secs(3600));
        let cases = [
            (None, long),
            (Some("key-a"), long),
            (None, None),
            (Some("key-b"), None),
        ];
        let tasks = cases
            .into_iter()
            .map(|(key, timeout)| {
                let queue = db.queue.clone();
                let mut job = double::job(2);
                if let Some(key) = key {
                    job = job.dedupe_key(key);
                }
                tokio::spawn(async move { queue.enqueue_and_wait(job, timeout).await })
            })
            .collect::<Vec<_>>();
        crate::wait_until(Duration::from_secs(5), Duration::from_millis(10), "publishes never waited", || async {
            lock_waiters(&pool, None).await == 4
        })
        .await;
        for task in &tasks {
            task.abort();
        }
        for task in tasks {
            assert!(task.await.unwrap_err().is_cancelled());
        }
        crate::wait_until(
            Duration::from_secs(5),
            Duration::from_millis(10),
            "cancelled publish still waits",
            || async { lock_waiters(&pool, None).await == 0 },
        )
        .await;
        holder.rollback().await.unwrap();
        assert_eq!(db.queue.counts().await.unwrap().queued, 0);
    }

    #[sqlx::test(migrations = "./migrations")]
    async fn test_awaited_publish_retries_lock_timeouts_but_not_delayed_nowait_refusals(pool: PgPool) {
        let db = TestDb::new(pool_with_max(&pool, 1).await).await;
        let control = TestDb::new(pool.clone()).await;
        pgqueue::__test_support::set_lock_timeouts(&db.queue, Duration::from_millis(250), Duration::from_millis(150));

        // Retries a rolled-back lock timeout once the dedupe key is free.
        let mut holder = pool.begin().await.unwrap();
        db.queue.enqueue_in(&mut holder, double::job(1).dedupe_key("key")).await.unwrap();
        let queue = db.queue.clone();
        let task = tokio::spawn(async move {
            queue.enqueue_and_wait(double::job(2).dedupe_key("key"), Some(Duration::from_secs(15))).await
        });
        crate::wait_until(Duration::from_secs(5), Duration::from_millis(10), "publish never waited", || async {
            advisory_lock_waiters(&pool).await > 0
        })
        .await;
        tokio::time::sleep(Duration::from_millis(250)).await;
        assert!(!task.is_finished());
        holder.rollback().await.unwrap();
        let id = crate::wait_for_some(
            Duration::from_secs(5),
            Duration::from_millis(10),
            "retried publish never inserted",
            || async {
                sqlx::query_scalar::<_, uuid::Uuid>("SELECT id FROM pgqueue.jobs WHERE dedupe_key = 'key'")
                    .fetch_optional(&pool)
                    .await
                    .unwrap()
            },
        )
        .await;
        let active = control.queue.dequeue(1, uuid::Uuid::now_v7()).await.unwrap().remove(0);
        assert_eq!(active.id, id);
        assert!(control.queue.finish(&active, JobStatus::Complete, Some(serde_json::json!(4)), None).await.unwrap());
        assert_eq!(task.await.unwrap().unwrap(), 4);
        assert_eq!(
            sqlx::query_scalar::<_, i64>("SELECT count(*) FROM pgqueue.jobs").fetch_one(&pool).await.unwrap(),
            1
        );

        // Does not replay a trigger's delayed NOWAIT refusal (55P03 not raised by lock_timeout).
        let mut holder = pool.begin().await.unwrap();
        sqlx::raw_sql(
            "CREATE TABLE busy (id int); INSERT INTO busy VALUES (1);
            CREATE FUNCTION reject_insert() RETURNS trigger LANGUAGE plpgsql AS $$
            BEGIN
                PERFORM pg_sleep(0.20);
                PERFORM id FROM busy FOR UPDATE NOWAIT;
                RETURN NEW;
            END $$;
            CREATE TRIGGER reject_insert BEFORE INSERT ON pgqueue.jobs FOR EACH ROW EXECUTE FUNCTION reject_insert()",
        )
        .execute(&pool)
        .await
        .unwrap();
        sqlx::query("SELECT id FROM busy FOR UPDATE").execute(&mut *holder).await.unwrap();
        let error = db.queue.enqueue_and_wait(double::job(1), Some(Duration::from_secs(4))).await.unwrap_err();
        assert!(
            matches!(&error, Error::Db(sqlx::Error::Database(e)) if e.code().as_deref() == Some("55P03")),
            "{error}"
        );
        holder.rollback().await.unwrap();
    }

    #[sqlx::test(migrations = "./migrations")]
    async fn test_cancelling_a_wait_ends_its_server_lock_wait(pool: PgPool) {
        let warm = sqlx::postgres::PgPoolOptions::new()
            .min_connections(2)
            .max_connections(2)
            .connect_with(pool.connect_options().as_ref().clone())
            .await
            .unwrap();
        let db = TestDb::new(warm).await;
        let control = TestDb::new(pool.clone()).await;
        pgqueue::__test_support::set_lock_timeouts(&db.queue, Duration::from_millis(250), Duration::from_millis(200));
        let handle = db.queue.enqueue(double::job(2)).await.unwrap().unwrap();
        let mut holder = pool.begin().await.unwrap();
        sqlx::query("LOCK TABLE pgqueue.jobs IN SHARE MODE").execute(&mut *holder).await.unwrap();
        let long = Some(Duration::from_secs(3600));
        let tasks = [None, long]
            .into_iter()
            .map(|timeout| {
                let waiting = handle.clone();
                tokio::spawn(async move { waiting.wait(timeout).await })
            })
            .collect::<Vec<_>>();
        crate::wait_until(Duration::from_secs(5), Duration::from_millis(10), "registrations never blocked", || async {
            lock_waiters(&pool, None).await == 2
        })
        .await;
        for task in &tasks {
            task.abort();
        }
        for task in tasks {
            assert!(task.await.unwrap_err().is_cancelled());
        }
        crate::wait_until(
            Duration::from_secs(5),
            Duration::from_millis(10),
            "cancelled registration kept waiting",
            || async { lock_waiters(&pool, None).await == 0 },
        )
        .await;

        // A caller still waiting after an internal lock timeout must be able to receive the result.
        let id = handle.id();
        let wait = tokio::spawn(async move { handle.wait(long).await });
        crate::wait_until(Duration::from_secs(5), Duration::from_millis(10), "registration never blocked", || async {
            lock_waiters(&pool, None).await > 0
        })
        .await;
        tokio::time::sleep(Duration::from_millis(300)).await;
        assert!(!wait.is_finished());
        holder.rollback().await.unwrap();
        crate::wait_until(Duration::from_secs(5), Duration::from_millis(10), "wait never registered", || async {
            is_awaited(&control.queue, id).await
        })
        .await;
        let active = control.queue.dequeue(1, uuid::Uuid::now_v7()).await.unwrap().remove(0);
        assert_eq!(active.id, id);
        assert!(control.queue.finish(&active, JobStatus::Complete, Some(serde_json::json!(4)), None).await.unwrap());
        assert_eq!(tokio::time::timeout(Duration::from_secs(10), wait).await.unwrap().unwrap().unwrap(), 4);
    }

    /// A wait whose connection the server ends while it registers, as in a failover, registers again on another one. It
    /// used to take that for a refusal, and could then learn of the job's end only at its next poll.
    #[sqlx::test(migrations = "./migrations")]
    async fn test_a_wait_registers_again_after_the_server_ends_its_session(pool: PgPool) {
        let db = TestDb::new(pool.clone()).await;
        pgqueue::__test_support::set_wait_poll_intervals(
            &db.queue,
            Duration::from_millis(20),
            Duration::from_millis(50),
        );
        let handle = db.queue.enqueue(double::job(2)).await.unwrap().unwrap();
        let mut holder = pool.begin().await.unwrap();
        sqlx::query("LOCK TABLE pgqueue.jobs IN SHARE MODE").execute(&mut *holder).await.unwrap();
        let wait = {
            let handle = handle.clone();
            tokio::spawn(async move { handle.wait(None).await })
        };
        crate::wait_until(Duration::from_secs(10), Duration::from_millis(10), "registration never blocked", || async {
            sqlx::query_scalar::<_, bool>(
                "SELECT pg_terminate_backend(pid) FROM pg_stat_activity
                 WHERE datname = current_database() AND wait_event_type = 'Lock'
                   AND query LIKE '%UPDATE pgqueue.jobs SET awaited%'",
            )
            .fetch_optional(&pool)
            .await
            .unwrap()
            .unwrap_or(false)
        })
        .await;
        holder.rollback().await.unwrap();
        crate::wait_until(Duration::from_secs(10), Duration::from_millis(10), "the wait never registered", || async {
            is_awaited(&db.queue, handle.id()).await
        })
        .await;
        let active = db.queue.dequeue(1, uuid::Uuid::now_v7()).await.unwrap().remove(0);
        assert!(db.queue.finish(&active, JobStatus::Complete, Some(serde_json::json!(4)), None).await.unwrap());
        assert_eq!(wait.await.unwrap().unwrap(), 4);
    }

    /// A wait on a job that is deleted as it ends reads it only once, so that read may take as long as any other call.
    #[sqlx::test(migrations = "./migrations")]
    async fn test_a_wait_outlasts_a_slow_read_of_a_job_with_no_retention(pool: PgPool) {
        const IO_TIMEOUT: Duration = Duration::from_millis(500);
        let db = TestDb::new(pool.clone()).await;
        let handle = db.queue.enqueue(forgets_failures::job(())).await.unwrap().unwrap();
        assert!(handle.abort("no longer needed").await.unwrap());
        pgqueue::__test_support::set_io_timeout(&db.queue, IO_TIMEOUT);
        pgqueue::__test_support::set_lock_timeouts(&db.queue, Duration::from_secs(60), Duration::from_secs(60));
        let mut table = pool.begin().await.unwrap();
        sqlx::query("LOCK TABLE pgqueue.jobs IN ACCESS EXCLUSIVE MODE").execute(&mut *table).await.unwrap();
        let wait = tokio::spawn(async move { handle.wait(None).await });
        crate::wait_for_lock_waiter(&db, JOB_OUTCOME_READ, "the wait did not read its job").await;
        tokio::time::sleep(IO_TIMEOUT * 2).await;
        table.rollback().await.unwrap();
        let error = wait.await.unwrap().unwrap_err();
        assert!(matches!(error, Error::Job(_)), "{error}");
    }

    /// Waits on a locked row hold no connections while the lock stays held, keep rechecking without
    /// blocking, and register for push completion once the lock is released.
    #[sqlx::test(migrations = "./migrations")]
    async fn test_waits_on_a_locked_row_release_connections_and_register_after_unlock(pool: PgPool) {
        let db = TestDb::new(pool_with_max(&pool, 3).await).await;
        let control = TestDb::new(pool.clone()).await;
        pgqueue::__test_support::set_wait_poll_intervals(
            &db.queue,
            Duration::from_millis(20),
            Duration::from_millis(50),
        );

        // Four waits with no deadline exceed the 3-connection pool, yet leave it free while the row is locked.
        let handle = db.queue.enqueue(double::job(21)).await.unwrap().unwrap();
        let holder = hold_row_lock(&pool, handle.id()).await;
        let waits = (0..4)
            .map(|_| {
                let handle = handle.clone();
                tokio::spawn(async move { handle.wait(None).await })
            })
            .collect::<Vec<_>>();
        wait_for_done_listeners(&pool, 1).await;
        tokio::time::timeout(Duration::from_secs(5), db.queue.counts())
            .await
            .expect("waits on a locked row kept the queue's connections")
            .unwrap();
        assert_eq!(lock_waiters(&pool, None).await, 0, "a registration is queued behind the row lock");

        holder.rollback().await.unwrap();
        // The waits lock the row for a moment as they register, and a claim skips a locked row.
        let active = crate::wait_for_some(
            Duration::from_secs(5),
            Duration::from_millis(10),
            "the unlocked job was never claimed",
            || async { control.queue.dequeue(1, uuid::Uuid::now_v7()).await.unwrap().into_iter().next() },
        )
        .await;
        assert_eq!(active.id, handle.id());
        assert!(control.queue.finish(&active, JobStatus::Complete, Some(serde_json::json!(42)), None).await.unwrap());
        for wait in waits {
            let result = tokio::time::timeout(Duration::from_secs(30), wait).await.expect("a wait never resolved");
            assert_eq!(result.unwrap().unwrap(), 42);
        }

        // A poll that finds a previously locked row live and unmarked registers again once unlocked.
        let handle = db.queue.enqueue(double::job(21)).await.unwrap().unwrap();
        let holder = hold_row_lock(&pool, handle.id()).await;
        let mut stats = crate::Stats::new(&db.database).await;
        let reads = stats.since_now(JOB_OUTCOME_READ).await;
        let wait = {
            let handle = handle.clone();
            tokio::spawn(async move { handle.wait(Some(Duration::from_secs(30))).await })
        };
        wait_for_done_listener(&db).await;
        stats.wait_for_calls(&reads, 2, "the waiter never rechecked the locked row").await;
        assert!(!is_awaited(&control.queue, handle.id()).await, "the row was marked through its lock");

        holder.rollback().await.unwrap();
        crate::wait_until(
            Duration::from_secs(10),
            Duration::from_millis(10),
            "the wait never registered once the lock was released",
            || async { is_awaited(&control.queue, handle.id()).await },
        )
        .await;
        let active = control.queue.dequeue(1, uuid::Uuid::now_v7()).await.unwrap().remove(0);
        assert_eq!(active.id, handle.id());
        assert!(control.queue.finish(&active, JobStatus::Complete, Some(serde_json::json!(42)), None).await.unwrap());
        assert_eq!(wait.await.unwrap().unwrap(), 42);
    }

    #[sqlx::test(migrations = "./migrations")]
    async fn test_shared_pool_remains_available_when_multiple_listeners_start(pool: PgPool) {
        let query_pool = pool_with_max(&pool, 2).await;
        let db = TestDb::new(query_pool).await;
        let other = db.another_queue(|builder| builder).await;
        let first = db.queue.enqueue(double::job(1).delay(Duration::from_secs(60))).await.unwrap().unwrap();
        let second = other.enqueue(double::job(2).delay(Duration::from_secs(60))).await.unwrap().unwrap();
        let first_waiter = tokio::spawn(async move { first.wait_value(None).await });
        let second_waiter = tokio::spawn(async move { second.wait_value(None).await });

        wait_for_done_listeners(&pool, 2).await;
        tokio::time::timeout(Duration::from_secs(1), db.queue.counts())
            .await
            .expect("LISTEN connections must not exhaust the shared query pool")
            .unwrap();

        first_waiter.abort();
        second_waiter.abort();
        let _ = first_waiter.await;
        let _ = second_waiter.await;
    }

    /// When a completion notification is lost and the row is purged, a poll that saw the row claimed
    /// reports `ResultExpired` only if result retention could have deleted it; short failure retention and
    /// purged queued rows report `JobNotFound` rather than falsely claiming completion.
    #[sqlx::test(migrations = "./migrations")]
    async fn test_wait_distinguishes_purged_completed_failed_and_queued_jobs_without_notifications(pool: PgPool) {
        let db = TestDb::new(pool.clone()).await;
        pgqueue::__test_support::set_wait_poll_intervals(
            &db.queue,
            Duration::from_millis(20),
            Duration::from_millis(50),
        );
        let mut stats = crate::Stats::new(&db.database).await;
        let fetches = stats.since_now(JOB_OUTCOME_READ).await;

        let completed = db
            .queue
            .enqueue(double::job(21).retention(JobRetention::For(Duration::from_millis(1))))
            .await
            .unwrap()
            .unwrap();
        let failed = db
            .queue
            .enqueue(double::job(21).failed_retention(JobRetention::For(Duration::from_millis(1))))
            .await
            .unwrap()
            .unwrap();
        let claimed = pgqueue::__test_support::dequeue(&db.queue, 2, uuid::Uuid::now_v7()).await.unwrap();
        let claimed_ids: HashSet<_> = claimed.iter().map(|job| job.id).collect();
        assert_eq!(claimed_ids, HashSet::from([completed.id(), failed.id()]));

        let queued = db.queue.enqueue(double::job(21)).await.unwrap().unwrap();

        let completed_waiter = {
            let handle = completed.clone();
            tokio::spawn(async move { handle.wait(Some(Duration::from_secs(10))).await })
        };
        let failed_waiter = {
            let handle = failed.clone();
            tokio::spawn(async move { handle.wait(Some(Duration::from_secs(10))).await })
        };
        let queued_waiter = {
            let handle = queued.clone();
            tokio::spawn(async move { handle.wait(Some(Duration::from_secs(10))).await })
        };
        wait_for_done_listener(&db).await;
        // Wait for every waiter to complete its initial poll and registration, plus follow-up polls.
        crate::wait_until(Duration::from_secs(5), Duration::from_millis(10), "waiters never registered", || async {
            is_awaited(&db.queue, completed.id()).await
                && is_awaited(&db.queue, failed.id()).await
                && is_awaited(&db.queue, queued.id()).await
        })
        .await;
        stats.wait_for_calls(&fetches, 6, "waiters never polled their rows").await;

        // Finish and purge both claimed rows in one transaction with no NOTIFY, and purge the queued row.
        let mut tx = db.queue.pool().begin().await.unwrap();
        sqlx::query(
            "UPDATE pgqueue.jobs SET status = 'complete', result = '42'::jsonb, completed_at = now() WHERE id = $1",
        )
        .bind(completed.id())
        .execute(&mut *tx)
        .await
        .unwrap();
        sqlx::query(
            "UPDATE pgqueue.jobs SET status = 'failed', error = 'failed: boom', completed_at = now() WHERE id = $1",
        )
        .bind(failed.id())
        .execute(&mut *tx)
        .await
        .unwrap();
        sqlx::query("DELETE FROM pgqueue.jobs WHERE id IN ($1, $2)")
            .bind(completed.id())
            .bind(failed.id())
            .execute(&mut *tx)
            .await
            .unwrap();
        tx.commit().await.unwrap();
        assert_eq!(db.queue.purge_queued_jobs(None, 10).await.unwrap(), 1);

        let (completed_res, failed_res, queued_res) = tokio::join!(completed_waiter, failed_waiter, queued_waiter);
        let completed_err = completed_res.unwrap().unwrap_err();
        assert!(matches!(completed_err, Error::ResultExpired(id) if id == completed.id()), "{completed_err}");
        let failed_err = failed_res.unwrap().unwrap_err();
        assert!(matches!(failed_err, Error::JobNotFound(id) if id == failed.id()), "{failed_err}");
        let queued_err = queued_res.unwrap().unwrap_err();
        assert!(matches!(queued_err, Error::JobNotFound(id) if id == queued.id()), "{queued_err}");
    }

    /// The completion event is the only durable-in-memory record of *which*
    /// terminal state retention is about to erase. A failed immediate re-fetch
    /// must not discard it: after the row is swept, polling alone can report
    /// only a generic expired result.
    #[sqlx::test(migrations = "./migrations")]
    async fn test_wait_preserves_a_failed_event_across_a_read_timeout_and_retention_sweep(pool: PgPool) {
        const ACQUIRE_TIMEOUT: Duration = Duration::from_millis(2500);
        // Longer than setup + finish delivery on a machine busy with the parallel suite (so a fallback poll cannot fire
        // before the event arrives and spin on the occupied pool), yet shorter than `ACQUIRE_TIMEOUT` (so poll_deadline
        // is already due the instant the event-triggered re-fetch fails and the pool is released).
        const POLL_INTERVAL: Duration = Duration::from_secs(2);
        let query_pool = sqlx::postgres::PgPoolOptions::new()
            .max_connections(1)
            .acquire_timeout(ACQUIRE_TIMEOUT)
            .connect_with(pool.connect_options().as_ref().clone())
            .await
            .unwrap();
        let db = TestDb::new(query_pool.clone()).await;
        let control = TestDb::new(pool.clone()).await;
        pgqueue::__test_support::set_wait_poll_intervals(&db.queue, POLL_INTERVAL, POLL_INTERVAL);
        let _listener = pgqueue::__test_support::listener_health(&db.queue);
        wait_for_done_listener(&db).await;

        let handle = db
            .queue
            .enqueue(fails_if_odd::job(3).failed_retention(JobRetention::For(Duration::from_millis(1))))
            .await
            .unwrap()
            .unwrap();
        // The failure of the event-triggered re-fetch, the one arm that has to keep the event rather than consume it.
        let (recorded, _recording) = crate::RecordedEvents::start("message");
        let waiter = {
            let handle = handle.clone();
            tokio::spawn(async move { handle.wait(Some(Duration::from_secs(20))).await })
        };
        crate::wait_until(
            Duration::from_secs(5),
            Duration::from_millis(10),
            "waiter never completed its initial poll",
            || async { is_awaited(&control.queue, handle.id()).await },
        )
        .await;

        // Occupy the waiter's entire query pool only after its initial read and registration finish.
        // The independent LISTEN connection still receives the finish, but the event-triggered re-fetch
        // reaches its acquire timeout.
        let held = query_pool.acquire().await.unwrap();
        let active = control.queue.dequeue(1, uuid::Uuid::now_v7()).await.unwrap().remove(0);
        assert!(control.queue.finish(&active, JobStatus::Failed, None, Some("odd number 3")).await.unwrap());
        // Held until the re-fetch has actually failed, not for a fixed while: released any sooner, the re-fetch
        // acquires the connection after the sweep, finds the row gone, and resolves from the event it is still
        // holding — a wait that discarded the event on a failed read passed that way every time.
        crate::wait_until(
            ACQUIRE_TIMEOUT * 3,
            Duration::from_millis(10),
            "the event-triggered re-fetch never failed",
            || async { !recorded.matching("job completion read failed; falling back to polling").is_empty() },
        )
        .await;
        assert!(!waiter.is_finished(), "the wait ended while its query pool was unavailable");

        let mut sweeper = control.queue.sweeper();
        let report = sweeper.sweep().await.unwrap();
        assert_eq!(report.purged_jobs, 1, "the terminal row was not removed by retention");
        drop(held);

        let error = waiter.await.unwrap().unwrap_err();
        assert!(matches!(error, Error::Job(ref job) if job.kind == JobErrorKind::Failed), "{error}");
    }

    //noinspection SqlNoDataSourceInspection
    #[sqlx::test(migrations = "./migrations")]
    async fn test_done_listener_tolerates_malformed_and_foreign_notifications(pool: PgPool) {
        let db = TestDb::new(pool.clone()).await;
        let done_channel = pgqueue::__test_support::done_channel(db.queue.name());

        // Blast garbage onto the done channel while a waiter is subscribed. The listener must log and continue,
        // and still deliver the real completion queued behind it.
        let handle = db.queue.enqueue(double::job(5)).await.unwrap().unwrap();
        let waiter = {
            let handle = handle.clone();
            tokio::spawn(async move { handle.wait(Some(Duration::from_secs(10))).await })
        };
        wait_for_done_listener(&db).await;
        crate::wait_until(Duration::from_secs(5), Duration::from_millis(10), "waiter never registered", || async {
            is_awaited(&db.queue, handle.id()).await
        })
        .await;
        sqlx::query("SELECT count(pg_notify($1, $2)) FROM generate_series(1, 100)")
            .bind(done_channel.as_str())
            .bind("not json at all")
            .execute(&pool)
            .await
            .unwrap();

        // The real completion, of a row already gone when anything reads it. Polling alone can only report that row
        // missing — so only a listener that survived can say it failed.
        let mut transaction = pool.begin().await.unwrap();
        sqlx::query("DELETE FROM pgqueue.jobs WHERE id = $1")
            .bind(handle.id())
            .execute(&mut *transaction)
            .await
            .unwrap();
        sqlx::query("SELECT pg_notify($1, $2)")
            .bind(done_channel.as_str())
            .bind(format!(r#"{{"id":"{}","status":"failed"}}"#, handle.id()))
            .execute(&mut *transaction)
            .await
            .unwrap();
        transaction.commit().await.unwrap();

        match waiter.await.unwrap() {
            Err(Error::Job(error)) => assert_eq!(error.kind, JobErrorKind::Failed, "{error}"),
            other => panic!("the completion queued behind the garbage was not delivered: {other:?}"),
        }

        // Foreign notifications must not postpone fallback polling when the target notification is lost.
        pgqueue::__test_support::set_wait_poll_intervals(
            &db.queue,
            Duration::from_millis(50),
            Duration::from_millis(100),
        );
        let handle = db.queue.enqueue(double::job(21).delay(Duration::from_secs(60))).await.unwrap().unwrap();
        let waiter = {
            let handle = handle.clone();
            tokio::spawn(async move { handle.wait(Some(Duration::from_secs(5))).await })
        };
        crate::wait_until(Duration::from_secs(5), Duration::from_millis(10), "waiter never registered", || async {
            is_awaited(&db.queue, handle.id()).await
        })
        .await;

        let notify_pool = db.queue.pool().clone();
        let (flowing, traffic_started) = tokio::sync::oneshot::channel();
        let notifier = tokio::spawn(async move {
            let mut conn = notify_pool.acquire().await.unwrap();
            let mut flowing = Some(flowing);
            for _ in 0..600 {
                let payload = format!(r#"{{"id":"{}","status":"complete"}}"#, uuid::Uuid::now_v7());
                sqlx::query("SELECT pg_notify($1, $2)")
                    .bind(done_channel.as_str())
                    .bind(payload)
                    .execute(&mut *conn)
                    .await
                    .unwrap();
                if let Some(flowing) = flowing.take() {
                    let _ = flowing.send(());
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        });
        traffic_started.await.expect("the notifier died before sending any foreign traffic");

        sqlx::query(
            "UPDATE pgqueue.jobs SET status = 'complete', result = '42'::jsonb, \
             completed_at = now() WHERE id = $1",
        )
        .bind(handle.id())
        .execute(db.queue.pool())
        .await
        .unwrap();

        assert_eq!(waiter.await.unwrap().unwrap(), 42);
        notifier.abort();
        if let Err(error) = notifier.await {
            assert!(error.is_cancelled(), "the foreign traffic stopped before the wait resolved: {error}");
        }
    }
}

mod typed {
    //! End-to-end tests of the `#[pgqueue::job]` macro output: typed enqueue,
    //! config propagation, and the generated helpers.

    use std::time::Duration;

    use pgqueue::{
        EnqueueResult, Error, JobConfig, JobErrorKind, JobRetention, JobRetryBackoff, JobState, JobStatus, JobType,
    };
    use serde::{Deserialize, Serialize};
    use sqlx::PgPool;

    use crate::{EnqueueResultTestExt, TestDb};

    #[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
    struct SendEmail {
        to: String,
        body: String,
    }

    /// Sends an email (test fixture).
    #[pgqueue::job(
        max_attempts = 3,
        timeout_ms = 30_000,
        result_ttl_ms = 3_600_000,
        failed_ttl_ms = 86_400_000,
        retry_delay_ms = 250,
        max_backoff_ms = 60_000
    )]
    async fn send_email(args: SendEmail) -> anyhow::Result<String> {
        Ok(format!("sent to {}", args.to))
    }

    #[pgqueue::job(
        name = "cleanup_v2",
        timeout_ms = 0,
        result_ttl_ms = 0,
        priority = -5
    )]
    async fn cleanup(_: ()) -> anyhow::Result<u64> {
        Ok(42)
    }

    #[pgqueue::job]
    async fn with_state(args: u32, state: JobState<String>) -> Result<String, std::io::Error> {
        Ok(format!("{}-{args}", state.0))
    }

    #[test]
    fn test_job_macro_generates_name_and_config() {
        assert_eq!(send_email::NAME, "send_email");
        let config = send_email::config();
        assert_eq!(config.max_attempts, 3);
        assert_eq!(config.timeout, Some(Duration::from_secs(30)));
        assert_eq!(config.retention, JobRetention::For(Duration::from_secs(3600)));
        assert_eq!(config.failed_retention, JobRetention::For(Duration::from_secs(86_400)));
        assert_eq!(config.retry_delay, Duration::from_millis(250));
        assert_eq!(config.backoff, JobRetryBackoff::Exponential { max: Some(Duration::from_secs(60)) });
        assert_eq!(config.priority, 0);

        assert_eq!(cleanup::NAME, "cleanup_v2", "name attribute overrides the fn name");
        let config = cleanup::config();
        assert_eq!(config.timeout, None);
        assert_eq!(config.retention, JobRetention::DeleteImmediately);
        assert_eq!(config.failed_retention, JobConfig::default().failed_retention, "unset attributes keep the default");
        assert_eq!(config.priority, -5);

        // No attributes: pure defaults.
        assert_eq!(with_state::config(), JobConfig::default());

        // The generated struct is Copy/Clone/Debug.
        let job = send_email;
        #[allow(clippy::clone_on_copy)]
        let _ = job.clone();
        assert_eq!(format!("{job:?}"), "send_email");
    }

    #[tokio::test]
    async fn test_generated_call_invokes_the_original_function() {
        let out = send_email::call(SendEmail { to: "a@b.c".into(), body: "hi".into() }).await.unwrap();
        assert_eq!(out, "sent to a@b.c");
        assert_eq!(cleanup::call(()).await.unwrap(), 42);
    }

    #[test]
    fn test_erased_handler_carries_name_and_config() {
        let handler = send_email::erased();
        assert_eq!(handler.name(), "send_email");
        assert_eq!(handler.config().max_attempts, 3);
    }

    #[sqlx::test(migrations = "./migrations")]
    async fn test_typed_jobs_round_trip_config_transactions_dedupe_and_handles(pool: PgPool) {
        let db = TestDb::new(pool.clone()).await;

        // Round-trips payload and attribute config.
        let result =
            db.queue.enqueue(send_email::job(SendEmail { to: "a@b.c".into(), body: "hello".into() })).await.unwrap();
        assert!(result.is_enqueued());
        let id = result.job_id();
        let handle = result.into_job_handle();
        assert_eq!(handle.id(), id);

        let row = handle.fetch_job().await.unwrap();
        assert_eq!(row.name, "send_email");
        assert_eq!(row.status, JobStatus::Queued);
        assert_eq!(row.max_attempts, 3);
        assert_eq!(row.timeout(), Some(Duration::from_secs(30)));
        assert_eq!(row.retry_delay_ms, 250);
        let payload: SendEmail = serde_json::from_value(row.payload).unwrap();
        assert_eq!(payload, SendEmail { to: "a@b.c".into(), body: "hello".into() });

        // `enqueue_in` commits with the caller's transaction.
        let mut transaction = db.queue.pool().begin().await.unwrap();
        let result = db
            .queue
            .enqueue_in(
                &mut transaction,
                send_email::job(SendEmail { to: "tx@example.com".into(), body: "hello".into() }),
            )
            .await
            .unwrap();
        let tx_handle = result.into_job_handle();
        assert!(matches!(tx_handle.fetch_job().await, Err(Error::JobNotFound(_))));
        transaction.commit().await.unwrap();
        assert_eq!(tx_handle.fetch_job().await.unwrap().name, "send_email");

        // `enqueue_in` anchors delay to the statement in an aged transaction.
        let mut transaction = db.queue.pool().begin().await.unwrap();
        sqlx::query("SELECT pg_sleep(0.15)").execute(&mut *transaction).await.unwrap();
        let enqueue_started = sqlx::query_scalar::<_, jiff_sqlx::Timestamp>("SELECT clock_timestamp()")
            .fetch_one(&mut *transaction)
            .await
            .unwrap()
            .to_jiff();
        let delayed = db
            .queue
            .enqueue_in(&mut transaction, cleanup::job(()).delay(Duration::from_secs(1)))
            .await
            .unwrap()
            .unwrap();
        let (scheduled_at, enqueued_at) = sqlx::query_as::<_, (jiff_sqlx::Timestamp, jiff_sqlx::Timestamp)>(
            "SELECT scheduled_at, enqueued_at FROM pgqueue.jobs WHERE id = $1",
        )
        .bind(delayed.id())
        .fetch_one(&mut *transaction)
        .await
        .unwrap();
        let scheduled_at = scheduled_at.to_jiff();
        let enqueued_at = enqueued_at.to_jiff();
        assert!(enqueued_at >= enqueue_started);
        assert!(
            scheduled_at >= enqueue_started + jiff::SignedDuration::from_millis(950),
            "delay was anchored before enqueue: {scheduled_at} < {enqueue_started}",
        );
        transaction.rollback().await.unwrap();

        // Reports deduplication and rejects a foreign job type sharing a dedupe key.
        let existing = db
            .queue
            .enqueue(
                send_email::job(SendEmail { to: "owner@example.com".into(), body: "first".into() })
                    .dedupe_key("typed-owner"),
            )
            .await
            .unwrap()
            .unwrap();
        let mut transaction = db.queue.pool().begin().await.unwrap();
        let duplicate = db
            .queue
            .enqueue_in(
                &mut transaction,
                send_email::job(SendEmail { to: "ignored@example.com".into(), body: "ignored".into() })
                    .dedupe_key("typed-owner"),
            )
            .await
            .unwrap();
        assert_eq!(duplicate.job_id(), existing.id());
        assert!(matches!(
            duplicate,
            EnqueueResult::Deduplicated(ref handle) if handle.id() == existing.id()
        ));
        transaction.rollback().await.unwrap();
        let error = db.queue.enqueue(cleanup::job(()).dedupe_key("typed-owner")).await.unwrap_err();
        assert!(error.to_string().contains("belongs to job"), "{error}");

        // Aborting a delete-immediately job resolves as a JobResult.
        let aborted = db.queue.enqueue(cleanup::job(())).await.unwrap().expect("enqueued");
        assert!(aborted.abort("not needed").await.unwrap());
        let error = aborted.wait_value(Some(Duration::from_secs(1))).await.unwrap_err();
        assert!(matches!(error, Error::Job(ref job) if job.kind == JobErrorKind::Aborted), "{error}");

        // Builder overrides attribute config.
        let overridden = db
            .queue
            .enqueue(
                send_email::job(SendEmail { to: "x".into(), body: "y".into() })
                    .max_attempts(9)
                    .timeout(Duration::from_secs(5))
                    .retention(JobRetention::Forever)
                    .retry_delay(Duration::from_millis(10))
                    .backoff(JobRetryBackoff::None)
                    .priority(4)
                    .meta(serde_json::json!({"req": 1})),
            )
            .await
            .unwrap()
            .unwrap();
        let row = overridden.fetch_job().await.unwrap();
        assert_eq!(row.max_attempts, 9);
        assert_eq!(row.timeout(), Some(Duration::from_secs(5)));
        assert_eq!(row.retention(), JobRetention::Forever);
        assert_eq!(row.retry_delay_ms, 10);
        assert_eq!(row.backoff, JobRetryBackoff::None);
        assert_eq!(row.priority, 4);
        assert_eq!(row.meta, serde_json::json!({"req": 1}));

        // `no_timeout()` removes the attribute's timeout while untouched enqueues keep it.
        let untimed = db
            .queue
            .enqueue(send_email::job(SendEmail { to: "x".into(), body: "y".into() }).no_timeout())
            .await
            .unwrap()
            .unwrap();
        let row = untimed.fetch_job().await.unwrap();
        assert_eq!(row.timeout(), None);
        assert_eq!(row.timeout_ms, None, "and no timeout is stored on the row");
        let timed =
            db.queue.enqueue(send_email::job(SendEmail { to: "x".into(), body: "y".into() })).await.unwrap().unwrap();
        assert_eq!(timed.fetch_job().await.unwrap().timeout(), Some(Duration::from_secs(30)));

        // Builder applies dedupe and relative/absolute scheduling.
        let first =
            db.queue.enqueue(cleanup::job(()).dedupe_key("cron:cleanup").delay(Duration::from_secs(60))).await.unwrap();
        assert!(first.is_some());
        let row = first.unwrap().fetch_job().await.unwrap();
        assert_eq!(
            row.scheduled_at.duration_since(row.enqueued_at).as_micros(),
            60_000_000,
            "relative delay and enqueue time must share the same database clock"
        );
        let second = db.queue.enqueue(cleanup::job(()).dedupe_key("cron:cleanup")).await.unwrap();
        assert!(second.is_none());
        let when = jiff::Timestamp::now() + jiff::SignedDuration::from_secs(120);
        let scheduled = db.queue.enqueue(cleanup::job(()).at(when)).await.unwrap().unwrap();
        let row = scheduled.fetch_job().await.unwrap();
        assert!(row.scheduled_at.duration_since(when).as_millis().abs() < 5);
        let error = db.queue.enqueue(cleanup::job(()).delay(Duration::MAX)).await.unwrap_err();
        assert!(matches!(error, Error::Config(_)), "{error}");

        // JobHandle aborts, refreshes, and formats Debug.
        let handle = db.queue.enqueue(cleanup::job(())).await.unwrap().unwrap();
        assert_ne!(handle.id(), uuid::Uuid::nil());
        assert!(handle.abort("changed my mind").await.unwrap());
        assert_eq!(handle.fetch_job().await.unwrap().status, JobStatus::Aborted);
        assert!(format!("{handle:?}").contains("JobHandle"));
    }
}

mod batch {
    //! `Queue::enqueue_batch`: one statement, one wakeup, typed handles in
    //! input order.

    use std::cell::Cell;
    use std::time::Duration;

    use pgqueue::{
        EnqueueResult, Error, JobBuilder, JobStatus, JobType, MAX_ENQUEUE_BATCH_BYTES, MAX_ENQUEUE_BATCH_JOBS, Worker,
    };
    use sqlx::PgPool;
    use tokio_util::sync::CancellationToken;

    use crate::{EnqueueResultTestExt, TestDb, hold_gate, install_statement_gate, stop_run, wait_for_advisory_waiter};

    /// The advisory namespace a test gate parks the batch insert on.
    const BATCH_INSERT_GATE: i32 = 7_401_002;

    #[pgqueue::job]
    async fn twice(args: u32) -> anyhow::Result<u32> {
        Ok(args * 2)
    }

    #[pgqueue::job]
    async fn other(args: u32) -> anyhow::Result<u32> {
        Ok(args)
    }

    #[pgqueue::job]
    async fn echo(args: String) -> anyhow::Result<usize> {
        Ok(args.len())
    }

    async fn queued(db: &TestDb) -> i64 {
        db.queue.counts().await.unwrap().queued
    }

    #[sqlx::test(migrations = "./migrations")]
    async fn test_enqueue_batch_inserts_every_job_in_order_with_one_wakeup(pool: PgPool) {
        let db = TestDb::new(pool.clone()).await;
        let channel = pgqueue::__test_support::notify_channel(db.queue.name());
        let mut wakeups = crate::listen(db.queue.pool(), &channel).await;

        let results = db.queue.enqueue_batch((0..5).map(twice::job)).await.unwrap();
        assert_eq!(results.len(), 5);
        for (n, result) in results.iter().enumerate() {
            assert!(result.is_enqueued());
            let row = result.job_handle().fetch_job().await.unwrap();
            assert_eq!(row.payload, serde_json::json!(n));
            assert_eq!(row.name, twice::NAME);
            assert_eq!(row.status, JobStatus::Queued);
        }
        // Ids are time-ordered, so the batch dequeues in input order.
        let ids = results.iter().map(|result| result.job_id()).collect::<Vec<_>>();
        let mut sorted = ids.clone();
        sorted.sort();
        assert_eq!(ids, sorted);
        assert_eq!(queued(&db).await, 5);
        crate::expect_notification(&mut wakeups, "a batch with due rows").await;
        crate::assert_no_notification_before_sentinel(
            &pool,
            &mut wakeups,
            &channel,
            "the rest of a batch that has notified",
        )
        .await;

        // The handles are the ordinary kind: a worker runs the jobs and each
        // handle yields its result.
        let worker = Worker::builder(db.queue.clone())
            .register_job(twice)
            .timers(crate::test_timers())
            .poll_interval(Duration::from_millis(50))
            .concurrency(4)
            .build()
            .unwrap();
        let shutdown = CancellationToken::new();
        let run = tokio::spawn(worker.run_until(shutdown.clone()));
        for (n, result) in results.into_iter().enumerate() {
            let value = result.into_job_handle().wait(Some(Duration::from_secs(10))).await.unwrap();
            assert_eq!(value, u32::try_from(n).unwrap() * 2);
        }
        stop_run(&shutdown, run).await;

        // An empty batch is a no-op, and a batch of delayed rows wakes nobody.
        assert!(db.queue.enqueue_batch(std::iter::empty::<JobBuilder<twice>>()).await.unwrap().is_empty());
        let delayed = (0..3).map(|n| twice::job(n).delay(Duration::from_secs(3600)));
        assert_eq!(db.queue.enqueue_batch(delayed).await.unwrap().len(), 3);
        crate::assert_no_notification_before_sentinel(&pool, &mut wakeups, &channel, "a batch of delayed rows").await;
    }

    #[sqlx::test(migrations = "./migrations")]
    async fn test_enqueue_batch_handles_dedupe_locks_foreign_types_and_limits(pool: PgPool) {
        let db = TestDb::new(pool.clone()).await;

        // Refuses oversized batches (by count and bytes) and invalid jobs before sending.
        for transactional in [false, true] {
            let mut transaction = pool.begin().await.unwrap();
            let consumed = Cell::new(0);
            let too_many_jobs = (0..MAX_ENQUEUE_BATCH_JOBS + 2).map(|_| {
                consumed.set(consumed.get() + 1);
                twice::job(1)
            });
            let error = if transactional {
                db.queue.enqueue_batch_in(&mut transaction, too_many_jobs).await.unwrap_err()
            } else {
                db.queue.enqueue_batch(too_many_jobs).await.unwrap_err()
            };
            assert!(matches!(error, Error::Config(_)), "{error}");
            assert!(error.to_string().contains(&MAX_ENQUEUE_BATCH_JOBS.to_string()), "{error}");
            assert_eq!(consumed.get(), MAX_ENQUEUE_BATCH_JOBS + 1, "stop reading when the count exceeds the limit");
            transaction.commit().await.unwrap();
        }
        let payload = "x".repeat(1_000_000);
        let fitting = MAX_ENQUEUE_BATCH_BYTES / payload.len();
        let consumed = Cell::new(0);
        let too_many_bytes = (0..fitting + 2).map(|_| {
            consumed.set(consumed.get() + 1);
            echo::job(payload.clone())
        });
        let error = db.queue.enqueue_batch(too_many_bytes).await.unwrap_err();
        assert!(matches!(error, Error::Config(_)), "{error}");
        assert!(error.to_string().contains("bytes"), "{error}");
        assert_eq!(consumed.get(), fitting + 1, "stop reading when the bytes exceed the limit");

        let error = db.queue.enqueue_batch([twice::job(1), twice::job(2).max_attempts(0)]).await.unwrap_err();
        assert!(matches!(error, Error::Config(_)), "{error}");
        assert_eq!(queued(&db).await, 0);

        // Takes the same dedupe lock as a single keyed enqueue so the two serialize.
        let namespace = pgqueue::__test_support::dedupe_enqueue_lock_key(&db.database);
        let mut single = pool.begin().await.unwrap();
        assert!(db.queue.enqueue_in(&mut single, twice::job(0).dedupe_key("shared")).await.unwrap().is_enqueued());
        let batch = tokio::spawn({
            let queue = db.queue.clone();
            async move { queue.enqueue_batch([twice::job(1).dedupe_key("shared"), twice::job(2)]).await }
        });
        wait_for_advisory_waiter(&pool, namespace, "the batch did not wait for the single enqueue's dedupe lock").await;
        assert!(!batch.is_finished(), "the batch must not decide the key while a single enqueue holds it");
        single.rollback().await.unwrap();
        let results = batch.await.unwrap().unwrap();
        assert!(results.iter().all(EnqueueResult::is_enqueued));

        // Deduplicates against live jobs and within itself, including inside a transaction.
        sqlx::query("DELETE FROM pgqueue.jobs").execute(&pool).await.unwrap();
        let live = db.queue.enqueue(twice::job(1).dedupe_key("k1")).await.unwrap().unwrap();
        let results = db
            .queue
            .enqueue_batch([
                twice::job(2).dedupe_key("k1"),
                twice::job(3).dedupe_key("k2"),
                twice::job(4).dedupe_key("k2"),
                twice::job(5),
                twice::job(6).dedupe_key("k1"),
            ])
            .await
            .unwrap();
        assert!(matches!(&results[0], EnqueueResult::Deduplicated(handle) if handle.id() == live.id()));
        let EnqueueResult::Enqueued(k2) = &results[1] else { panic!("k2's first job inserts") };
        assert!(matches!(&results[2], EnqueueResult::Deduplicated(handle) if handle.id() == k2.id()));
        assert!(results[3].is_enqueued());
        assert!(matches!(&results[4], EnqueueResult::Deduplicated(handle) if handle.id() == live.id()));
        assert_eq!(queued(&db).await, 3);

        let mut transaction = pool.begin().await.unwrap();
        let in_transaction =
            db.queue.enqueue_batch_in(&mut transaction, [twice::job(7).dedupe_key("k3"), twice::job(8)]).await.unwrap();
        assert!(in_transaction.iter().all(EnqueueResult::is_enqueued));
        assert_eq!(queued(&db).await, 3, "invisible before commit");
        transaction.commit().await.unwrap();
        assert_eq!(queued(&db).await, 5);

        // Refuses a key owned by another job type before inserting anything.
        sqlx::query("DELETE FROM pgqueue.jobs").execute(&pool).await.unwrap();
        db.queue.enqueue(other::job(1).dedupe_key("foreign-key")).await.unwrap();
        let error = db.queue.enqueue_batch([twice::job(1), twice::job(2).dedupe_key("foreign-key")]).await.unwrap_err();
        assert!(matches!(error, Error::Config(_)), "{error}");
        assert!(error.to_string().contains("foreign-key"), "{error}");
        assert_eq!(queued(&db).await, 1, "nothing from the refused batch was inserted");
    }

    /// Parks the batch's insert on the installed gate, and while it waits takes `dedupe_key`
    /// with a row that never took the enqueue lock, as a foreign SQL writer would.
    async fn insert_foreign_holder_during_batch(
        db: &TestDb,
        name: &str,
        dedupe_key: &str,
        batch: impl IntoIterator<Item = JobBuilder<twice>>,
    ) -> (uuid::Uuid, Result<Vec<EnqueueResult<pgqueue::JobHandle<twice>>>, Error>) {
        let gate = hold_gate(db.queue.pool(), BATCH_INSERT_GATE, &db.database).await;
        let batch = batch.into_iter().map(|job| job.meta(serde_json::json!({"gate": "batch"}))).collect::<Vec<_>>();
        let enqueue = tokio::spawn({
            let queue = db.queue.clone();
            async move { queue.enqueue_batch(batch).await }
        });
        crate::wait_for_lock_waiter(db, "%WITH input AS (%", "the batch did not reach its insert").await;
        let foreign = sqlx::query_scalar::<_, uuid::Uuid>(
            r#"INSERT INTO pgqueue.jobs (queue, name, payload, dedupe_key, status, max_attempts)
               VALUES ($1, $2, 'null'::jsonb, $3, 'queued', 1)
               RETURNING id"#,
        )
        .bind(db.queue.name())
        .bind(name)
        .bind(dedupe_key)
        .fetch_one(db.queue.pool())
        .await
        .unwrap();
        gate.rollback().await.unwrap();
        (foreign, enqueue.await.unwrap())
    }

    /// A racing foreign writer of the same job type remaps every batch duplicate onto the winner;
    /// one of another job type rolls the batch back so none of its rows are published.
    #[sqlx::test(migrations = "./migrations")]
    async fn test_enqueue_batch_handles_racing_foreign_holders(pool: PgPool) {
        let db = TestDb::new(pool.clone()).await;
        install_statement_gate(
            db.queue.pool(),
            "wait_at_batch_insert",
            BATCH_INSERT_GATE,
            "INSERT",
            "NEW.meta ->> 'gate' = 'batch'",
        )
        .await;

        let batch = [
            twice::job(1).dedupe_key("raced-same"),
            twice::job(2).dedupe_key("raced-same"),
            twice::job(3),
        ];
        let (foreign, results) = insert_foreign_holder_during_batch(&db, twice::NAME, "raced-same", batch).await;
        let results = results.unwrap();
        assert!(matches!(&results[0], EnqueueResult::Deduplicated(handle) if handle.id() == foreign));
        assert!(matches!(&results[1], EnqueueResult::Deduplicated(handle) if handle.id() == foreign));
        assert!(results[2].is_enqueued());
        for result in &results {
            result.job_handle().fetch_job().await.expect("every reported handle names a row that exists");
        }
        assert_eq!(queued(&db).await, 2);

        sqlx::query("DELETE FROM pgqueue.jobs").execute(&pool).await.unwrap();
        let batch = [twice::job(1), twice::job(2).dedupe_key("raced-other")];
        let (foreign, results) = insert_foreign_holder_during_batch(&db, other::NAME, "raced-other", batch).await;
        let error = results.unwrap_err();
        assert!(matches!(error, Error::Config(_)), "{error}");
        assert!(error.to_string().contains(other::NAME), "{error}");
        assert_eq!(queued(&db).await, 1, "only the foreign row remains");
        assert_eq!(db.queue.fetch_job(foreign).await.unwrap().unwrap().name, other::NAME);
    }

    /// The advisory locks this transaction holds, as the server counts them.
    async fn advisory_locks_held(transaction: &mut sqlx::PgTransaction<'_>) -> i64 {
        sqlx::query_scalar::<_, i64>(
            "SELECT count(*) FROM pg_locks WHERE locktype = 'advisory' AND pid = pg_backend_pid()",
        )
        .fetch_one(&mut **transaction)
        .await
        .unwrap()
    }

    /// Every distinct dedupe key a transaction publishes holds an entry of PostgreSQL's lock table until the
    /// transaction ends, and that table is one per server, sized for a few dozen locks per connection and shared by
    /// every database on it: about 14,900 entries at stock settings. A backfill publishing keyed jobs batch after batch
    /// in one transaction took a thousand more per batch, and held open near full it left every session on the server
    /// failing with `out of shared memory`, new connections included. A transaction now holds at most a budget of
    /// them. Past it a keyed publish is refused before it locks anything, and the transaction stays usable to commit
    /// what it has.
    #[sqlx::test(migrations = "./migrations")]
    async fn test_a_transaction_holds_a_bounded_number_of_dedupe_locks(pool: PgPool) {
        let db = TestDb::new(pool.clone()).await;
        // The shipped budget is half the lock table the server sizes for its connections, and at least a batch...
        let (per_transaction, connections) = sqlx::query_as::<_, (i64, i64)>(
            "SELECT current_setting('max_locks_per_transaction')::bigint, current_setting('max_connections')::bigint",
        )
        .fetch_one(&pool)
        .await
        .unwrap();
        assert_eq!(
            pgqueue::__test_support::dedupe_lock_budget(&db.queue),
            (per_transaction * connections / 2).max(MAX_ENQUEUE_BATCH_JOBS as i64)
        );
        // ...and this one keeps the test from taking thousands of locks on a server the suite shares.
        pgqueue::__test_support::set_dedupe_lock_budget(&db.queue, 2_500);
        let keyed = |numbers: std::ops::Range<u32>| numbers.map(|n| twice::job(n).dedupe_key(format!("budget:{n}")));

        let mut transaction = pool.begin().await.unwrap();
        db.queue.enqueue_batch_in(&mut transaction, keyed(0..1_000)).await.unwrap();
        db.queue.enqueue_batch_in(&mut transaction, keyed(1_000..2_000)).await.unwrap();
        assert_eq!(advisory_locks_held(&mut transaction).await, 2_000);
        // Keys the transaction already holds take no new lock, so they publish however near the budget it is.
        let again = db.queue.enqueue_batch_in(&mut transaction, keyed(0..1_000)).await.unwrap();
        assert!(again.iter().all(EnqueueResult::is_deduplicated));
        assert_eq!(advisory_locks_held(&mut transaction).await, 2_000);

        // A batch that would carry it past the budget is refused before it locks or inserts anything.
        let error = db.queue.enqueue_batch_in(&mut transaction, keyed(2_000..3_000)).await.unwrap_err();
        assert!(matches!(&error, Error::Config(message) if message.contains("2500")), "{error}");
        assert_eq!(advisory_locks_held(&mut transaction).await, 2_000);

        // A savepoint's locks go with it, and so does its share of the budget.
        sqlx::query("SAVEPOINT keyed").execute(&mut *transaction).await.unwrap();
        db.queue.enqueue_batch_in(&mut transaction, keyed(2_000..2_500)).await.unwrap();
        assert_eq!(advisory_locks_held(&mut transaction).await, 2_500);
        let error = db.queue.enqueue_in(&mut transaction, twice::job(0).dedupe_key("budget:last")).await.unwrap_err();
        assert!(matches!(error, Error::Config(_)), "{error}");
        sqlx::query("ROLLBACK TO SAVEPOINT keyed").execute(&mut *transaction).await.unwrap();
        assert_eq!(advisory_locks_held(&mut transaction).await, 2_000);
        let last = db.queue.enqueue_in(&mut transaction, twice::job(0).dedupe_key("budget:last")).await.unwrap();
        assert!(last.is_enqueued());
        assert_eq!(advisory_locks_held(&mut transaction).await, 2_001);

        // Neither refusal cost the transaction anything it had published.
        transaction.commit().await.unwrap();
        assert_eq!(queued(&db).await, 2_001);
    }
}

mod macros {
    //! Compile-fail diagnostic tests for `#[pgqueue::job]` and `#[pgqueue::cron]`.
    //!
    //! Keeping this `trybuild::TestCases` compile-fail-only lets `trybuild` check all cases in parallel via
    //! `cargo check --bins --keep-going` without linking; compile-pass cases live in `macro_pass_test.rs`.

    #[test]
    fn test_job_macro_cases_compile_as_expected() {
        let t = trybuild::TestCases::new();
        t.compile_fail("tests/macros/fail.rs");
        t.compile_fail("tests/macros/fail_bad_extractor.rs");
        t.compile_fail("tests/macros/fail_cron_payload.rs");
        t.compile_fail("tests/macros/fail_cron_unit_payload.rs");
        t.compile_fail("tests/macros/fail_emoji_name.rs");
        t.compile_fail("tests/macros/fail_deprecated.rs");
        t.compile_fail("tests/macros/fail_forbid.rs");
        t.compile_fail("tests/macros/fail_inner_lint_attrs.rs");
        t.compile_fail("tests/macros/fail_not_send.rs");
        t.compile_fail("tests/macros/fail_payload_serde.rs");
        t.compile_fail("tests/macros/fail_registration.rs");
        t.compile_fail("tests/macros/fail_return_type.rs");
        t.compile_fail("tests/macros/fail_timeout_range.rs");
    }
}

mod macro_telemetry {
    //! `#[tracing::instrument]` is the motivating example for leaving non-lint
    //! attributes on the hidden function, and it takes its span name from the
    //! identifier. Renaming that function to a private placeholder labelled
    //! every job's telemetry `__pgqueue_inner`, so the handler name was lost
    //! across all of it.

    use std::sync::{Arc, Mutex};

    use tracing_subscriber::layer::{Context, Layer, SubscriberExt};
    use tracing_subscriber::registry::Registry;

    /// Records the name of every span opened while it is the default.
    #[derive(Clone, Default)]
    struct RecordedSpans(Arc<Mutex<Vec<String>>>);

    impl<S: tracing::Subscriber> Layer<S> for RecordedSpans {
        fn on_new_span(&self, attrs: &tracing::span::Attributes<'_>, _id: &tracing::span::Id, _ctx: Context<'_, S>) {
            if let Ok(mut names) = self.0.lock() {
                names.push(attrs.metadata().name().to_string());
            }
        }
    }

    #[pgqueue::job(name = "instrumented_handler")]
    #[tracing::instrument]
    async fn instrumented_handler(_: ()) -> anyhow::Result<()> {
        Ok(())
    }

    #[test]
    fn test_instrumented_job_reports_the_handler_name_as_its_span() {
        let recorded = RecordedSpans::default();
        let runtime = tokio::runtime::Builder::new_current_thread().build().unwrap();
        // Thread-local, so it takes precedence over the suite's global
        // subscriber without disturbing tests running on other threads.
        tracing::subscriber::with_default(Registry::default().with(recorded.clone()), || {
            runtime.block_on(instrumented_handler::call(())).expect("handler");
        });

        let names = recorded.0.lock().expect("recorded spans").clone();
        assert!(
            names.iter().any(|name| name == "instrumented_handler"),
            "job telemetry lost the handler name: {names:?}"
        );
        assert!(
            !names.iter().any(|name| name.contains("pgqueue_inner")),
            "the expansion's private placeholder leaked into telemetry: {names:?}"
        );
    }
}

mod wait_without_notifications {
    use std::time::Duration;

    use pgqueue::{JobStatus, Queue};

    use crate::QueueProtocolTestExt;

    #[pgqueue::job(name = "wait_without_listener", max_attempts = 1)]
    async fn wait_without_listener(_: ()) -> anyhow::Result<u32> {
        Ok(42)
    }

    /// `wait` falls back to polling both when the LISTEN connection cannot connect and when the query pool
    /// itself loses connectivity during a database outage, resolving once the database returns.
    #[tokio::test]
    async fn test_wait_falls_back_to_polling_without_notifications_and_through_outages() {
        crate::init_tracing();
        let url = crate::fresh_database("wait_polling").await;
        let admin_queue = Queue::connect(&url).await.unwrap();
        let client_url = crate::limited_role_url(&url, -1).await;

        // A warm pool that can no longer open new connections: the caller can talk
        // to the database, but cannot start a LISTEN.
        let pool = sqlx::postgres::PgPoolOptions::new()
            .min_connections(2)
            .max_connections(2)
            .connect(&client_url)
            .await
            .unwrap();
        crate::revoke_connect(&url, &client_url).await;
        let client_queue = Queue::builder(&client_url).pool(pool).connect().await.unwrap();
        pgqueue::__test_support::set_wait_poll_intervals(
            &client_queue,
            Duration::from_millis(20),
            Duration::from_millis(50),
        );

        let waiting = tokio::spawn({
            let client_queue = client_queue.clone();
            async move { client_queue.enqueue_and_wait(wait_without_listener::job(()), Some(Duration::from_secs(30))).await }
        });
        let active = crate::wait_for_some(
            Duration::from_secs(5),
            Duration::from_millis(10),
            "enqueued job never became visible to admin",
            || async { admin_queue.dequeue(1, uuid::Uuid::now_v7()).await.unwrap().into_iter().next() },
        )
        .await;
        assert!(admin_queue.finish(&active, JobStatus::Complete, Some(serde_json::json!(42)), None).await.unwrap());
        let value = waiting.await.unwrap().expect("wait must poll instead of surfacing the listener failure");
        assert_eq!(value, 42);

        // Now sever the client completely: no new connections, and the warm ones terminated.
        // Every poll fails until connectivity returns, without abandoning the caller.
        let handle = client_queue
            .enqueue(wait_without_listener::job(()))
            .await
            .expect("enqueue before the outage")
            .into_job_handle();
        let id = handle.id();

        let role = crate::role_of(&client_url);
        sqlx::query(
            "SELECT pg_terminate_backend(pid) FROM pg_stat_activity
             WHERE datname = current_database() AND usename = $1",
        )
        .bind(role)
        .execute(admin_queue.pool())
        .await
        .unwrap();

        let (recorded, _recording) = crate::RecordedEvents::start("message");
        let waiting = tokio::spawn(async move { handle.wait(Some(Duration::from_secs(60))).await });

        crate::wait_until(
            Duration::from_secs(5),
            Duration::from_millis(10),
            "waiter never polled through the outage",
            || async { recorded.matching("job result poll failed; retrying").len() >= 2 },
        )
        .await;
        assert!(!waiting.is_finished(), "the wait ended on a transient database error");

        // The job runs and finishes while the caller cannot see the database.
        let active = admin_queue.dequeue(1, uuid::Uuid::now_v7()).await.unwrap().remove(0);
        assert_eq!(active.id, id);
        assert!(admin_queue.finish(&active, JobStatus::Complete, Some(serde_json::json!(42)), None).await.unwrap());

        // Restore the client, and the wait it never gave up on resolves.
        crate::grant_connect(&url, &client_url).await;

        let value = tokio::time::timeout(Duration::from_secs(60), waiting)
            .await
            .expect("the wait outlived its own deadline")
            .unwrap()
            .expect("the wait must resolve once the database is reachable again");
        assert_eq!(value, 42);
    }
}
