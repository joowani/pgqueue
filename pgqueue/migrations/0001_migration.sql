CREATE TABLE pgqueue.jobs (
    id             uuid PRIMARY KEY DEFAULT uuidv7(),
    -- 255 bytes is `MAX_INDEXED_KEY_BYTES`, the bound `JobRequest::validate`
    -- and `validate_queue_name` hold every Rust writer to (a cron name caps at
    -- 250 only because its derived dedupe key is `cron:{name}` — the stored
    -- columns share one limit). The database repeats it because foreign SQL
    -- writers exist by design (see the enqueue-lock fallback in `database.rs`),
    -- and without it the failure was deferred: the dedupe index is partial, so
    -- a terminal row carrying an oversized key landed silently, and the first
    -- `retry_job_occurrence` to copy that key onto a live row raised `54000`
    -- from inside the B-tree — permanently, for that job. `queue` and `name`
    -- sit in full indexes, so their oversized writes at least failed at
    -- insert, but only past the ~2704-byte tuple limit and with the same
    -- internals error. `octet_length`, not `length`: the Rust limits are byte
    -- lengths. `queue` and `name` must also be non-empty, exactly as the
    -- validators require; an empty dedupe key has no Rust-side rule, so it
    -- gets none here.
    dedupe_key     text
        CHECK (dedupe_key IS NULL OR octet_length(dedupe_key) <= 255),
    queue          text NOT NULL CHECK (octet_length(queue) BETWEEN 1 AND 255),
    name           text NOT NULL CHECK (octet_length(name) BETWEEN 1 AND 255),
    payload        jsonb NOT NULL DEFAULT 'null',
    status         text NOT NULL DEFAULT 'queued'
        CHECK (status IN ('queued', 'running', 'aborting', 'complete', 'failed', 'aborted')),
    priority       smallint NOT NULL DEFAULT 0,
    attempts       integer NOT NULL DEFAULT 0,
    max_attempts   integer NOT NULL DEFAULT 1,
    -- How many of `attempts` were refunded rather than spent, so `attempts - refunds` is the attempts actually spent.
    --
    -- A claim that never got to run its handler to an outcome — one a worker shutdown requeued, one a worker without
    -- the handler bounced during a rolling deploy, one whose dequeue COMMIT was never acknowledged — is given back by
    -- raising `max_attempts`, because `attempts` is what every guard fences a claim on and so can never be lowered.
    -- That keeps the *remaining* tries right, but whatever needs the attempts *spent* must not count refunded claims:
    -- the exponential retry backoff takes them as its exponent, so a job bounced a dozen times through a rolling
    -- deploy would otherwise wait up to its `max_backoff_ms` before its first real retry instead of its
    -- `retry_delay_ms`, and `JobContext::attempt`, documented as 1 on a job's first run, would report 13 on it.
    -- Every refund that raises `max_attempts` counts here.
    refunds        integer NOT NULL DEFAULT 0,
    -- NULL = no timeout. Zero and negative values have no encoding — the macro
    -- already reads `timeout_ms = 0` as "unlimited" — and `JobRow::timeout`
    -- would decode either as a zero-length deadline, which cancels every
    -- attempt before its handler runs a statement.
    --
    -- The upper bound is `MAX_DURATION_MS`, the same window `validate_duration`
    -- holds every Rust writer to. Unbounded, `pgqueue.job_is_stuck` computed
    -- `timeout_ms + grace_ms` in bigint over *every* active row of a queue, so
    -- one row near `bigint`'s ceiling raised `22003` and took stuck-job
    -- recovery down for that whole queue, permanently.
    timeout_ms     bigint
        CHECK (timeout_ms IS NULL OR timeout_ms BETWEEN 1 AND 3153600000000),
    -- The same window `timeout_ms` and `result_ttl_ms` carry, and for the same
    -- reason. Every Rust reader launders this column today — `retry_delay_for`
    -- clamps at zero and every backoff arm ends in `.min(MAX_DURATION)` — so a
    -- negative or near-`bigint` value is currently reinterpreted rather than
    -- raised. That is exactly the deferred failure the sibling bounds exist to
    -- remove: the value is accepted, silently means something else, and the
    -- first statement to compute `now() + retry_delay_ms * interval
    -- '1 millisecond'` in SQL — which the two batch requeues are one edit away
    -- from — raises `22003`/`22008` for the whole queue instead.
    retry_delay_ms bigint NOT NULL DEFAULT 0
        CHECK (retry_delay_ms BETWEEN 0 AND 3153600000000),
    -- The `JobRetryBackoff` tag. A value this build cannot decode is claimed
    -- and then dropped by `Decode` (see `job.rs`), because the dequeue
    -- statement has already committed by the time the client reads the row;
    -- refusing to store one keeps that fallback for rows a newer version wrote,
    -- rather than a way to write new ones.
    -- `COALESCE`, not a bare `IN`: `->>` answers NULL for a missing key and for
    -- every non-object, and a NULL predicate is not FALSE, so `{"delay":5}`
    -- and a bare `null` would both satisfy the check they are written to fail.
    backoff        jsonb NOT NULL DEFAULT '{"type":"none"}'
        CHECK (COALESCE(backoff ->> 'type', '') IN ('none', 'exponential')),
    -- NULL = keep forever, 0 = delete on finish. A negative value has no
    -- encoding, and `JobRetention::from_result_ttl_ms` would decode it as a
    -- live retention rather than an immediate delete. The upper bound is
    -- `MAX_DURATION_MS` for the same reason as `timeout_ms` above: finishing a
    -- row whose retention was near `bigint`'s ceiling raised `22008` from the
    -- `now() + (result_ttl_ms * interval '1 millisecond')` that finish and
    -- abort both compute.
    result_ttl_ms  bigint
        CHECK (result_ttl_ms IS NULL OR result_ttl_ms BETWEEN 0 AND 3153600000000),
    -- Retention for a row that finishes `failed` or `aborted`, with `result_ttl_ms`'s encoding and bounds. It is a
    -- separate clock because the two outcomes are read at different times: a result is collected within moments of
    -- the finish by whoever waited for it, while a failure is investigated by an operator after the fact, often a
    -- night later. One shared retention made the default that suits results (minutes) silently purge every failure
    -- before anyone looked, and `retry_job` then had no row left to retry.
    failed_ttl_ms  bigint
        CHECK (failed_ttl_ms IS NULL OR failed_ttl_ms BETWEEN 0 AND 3153600000000),
    scheduled_at   timestamptz NOT NULL DEFAULT clock_timestamp(),
    enqueued_at    timestamptz NOT NULL DEFAULT clock_timestamp(),
    started_at     timestamptz,
    touched_at     timestamptz,
    completed_at   timestamptz,
    expires_at     timestamptz,
    result         jsonb,
    error          text CHECK (octet_length(error) <= 1048576),
    meta           jsonb NOT NULL DEFAULT '{}',
    worker_id      uuid,
    kind           text NOT NULL DEFAULT 'job' CHECK (kind IN ('job', 'cron')),
    cron_expr      text,
    retried_at     timestamptz,
    -- Whether a caller is waiting on this job's completion channel. A finish
    -- emits its completion `NOTIFY` only for a row that carries this flag:
    -- PostgreSQL serializes every notifying commit cluster-wide behind one lock
    -- (`PreCommit_Notify`), so a notification nobody listens for costs every
    -- other committing writer, not just this one. `enqueue_and_wait` sets it
    -- with the insert; `JobHandle::wait` sets it before subscribing.
    awaited        boolean NOT NULL DEFAULT false,
    -- Bounds for the attempt counters, closing the last numeric column a foreign SQL writer could poison a
    -- queue through (foreign writers exist by design — see the enqueue-lock fallback in `database.rs` — and
    -- the text, duration, and timestamp columns carry their bounds elsewhere in this table). The dequeue claim
    -- computes `attempts + 1` in `integer` over whichever queued rows sort first, so one hand-written row with
    -- `attempts = 2147483647` raised `22003` from inside the claim, rolled back the whole batch, and — sitting
    -- at the front of the dequeue order — was selected again by every retry: all matching work behind it
    -- stopped until the row was repaired by hand.
    --
    -- The bounds mirror what every Rust writer already holds:
    --
    --   * `max_attempts` is 1..=2147483646 — `JobConfig::validate` refuses `i32::MAX`, and the shutdown
    --     requeue's attempt refund saturates at the same ceiling, so a claim of a row at the cap still writes
    --     `attempts + 1 <= 2147483647` without overflowing.
    --   * `attempts` is 0..=`max_attempts`, and strictly below it while the row is `queued`: every organic
    --     path into `queued` (enqueue, retry, refund, manual retry, cron publish) leaves at least one attempt
    --     to spend, which is exactly what makes the claim's increment safe. Terminal and running rows may sit
    --     at the maximum, because their last claim is the one that took them there.
    CONSTRAINT jobs_attempts_range_check CHECK (
        max_attempts BETWEEN 1 AND 2147483646
        AND attempts BETWEEN 0 AND max_attempts
        AND (status <> 'queued' OR attempts < max_attempts)
    ),
    -- Only a claim can be refunded, so refunds never outnumber the claims taken.
    CONSTRAINT jobs_refunds_range_check CHECK (refunds BETWEEN 0 AND attempts),
    -- The clock stuck-job recovery reads. `pgqueue.job_is_stuck` tests
    -- `started_at` on its timeout trigger and `COALESCE(touched_at, started_at)`
    -- on its liveness one, so an active row carrying neither answers the whole
    -- predicate NULL — and `WHERE NULL` is not TRUE, so the sweeper's scan never
    -- selects the row, phase one never marks it, and phase two never takes it.
    -- It stays `running` for ever, holding its dedupe key — which silently
    -- deduplicates every re-enqueue and every cron occurrence under it, so a
    -- schedule keyed on `cron:{name}` simply stops — with nothing on
    -- `WorkerComponent::Sweeper` to say so.
    --
    -- `started_at` has no default, so an ops script, a restore, or a
    -- half-finished backfill that writes a `running` row without naming the
    -- column lands exactly that. Every Rust writer already sets the pair with
    -- the status: the dequeue claim stamps `started_at` and `touched_at` in the
    -- statement that writes `running`, and every requeue clears `started_at` in
    -- the statement that writes `queued`. So this binds only the foreign SQL
    -- writers the rest of this table's checks exist for, and it fails at the
    -- write rather than at the recovery.
    CONSTRAINT jobs_active_started_at_check CHECK (
        status NOT IN ('running', 'aborting') OR started_at IS NOT NULL
    ),
    -- PostgreSQL accepts infinity and instants after Jiff's maximum.
    CONSTRAINT jobs_timestamps_jiff_range_check CHECK (
        isfinite(scheduled_at) AND scheduled_at < TIMESTAMPTZ '9999-12-30 22:00:01+00'
        AND isfinite(enqueued_at) AND enqueued_at < TIMESTAMPTZ '9999-12-30 22:00:01+00'
        AND (started_at IS NULL OR
             (isfinite(started_at) AND started_at < TIMESTAMPTZ '9999-12-30 22:00:01+00'))
        AND (touched_at IS NULL OR
             (isfinite(touched_at) AND touched_at < TIMESTAMPTZ '9999-12-30 22:00:01+00'))
        AND (completed_at IS NULL OR
             (isfinite(completed_at) AND completed_at < TIMESTAMPTZ '9999-12-30 22:00:01+00'))
        AND (expires_at IS NULL OR
             (isfinite(expires_at) AND expires_at < TIMESTAMPTZ '9999-12-30 22:00:01+00'))
        AND (retried_at IS NULL OR
             (isfinite(retried_at) AND retried_at < TIMESTAMPTZ '9999-12-30 22:00:01+00'))
    )
);

CREATE UNIQUE INDEX jobs_dedupe_key_idx ON pgqueue.jobs (queue, dedupe_key)
    WHERE dedupe_key IS NOT NULL AND status IN ('queued', 'running', 'aborting');
-- The only dequeue index, and deliberately so: with no name-leading dequeue
-- index, this ordered walk is the only *index-ordered* access path for the
-- claim, so a prepared statement settling into the generic plan has no rival
-- index to defect to. A sequential scan plus sort always exists in principle;
-- the claim's plan-shape test is what pins the planner to the walk. Workers
-- do not filter by job name — a worker handles every name enqueued on its
-- queue.
CREATE INDEX jobs_dequeue_idx ON pgqueue.jobs (queue, priority, scheduled_at, id)
    WHERE status = 'queued';
CREATE INDEX jobs_expires_idx ON pgqueue.jobs (queue, expires_at, id)
    WHERE expires_at IS NOT NULL;
CREATE INDEX jobs_page_idx ON pgqueue.jobs (queue, enqueued_at DESC, id DESC);
CREATE INDEX jobs_dashboard_status_page_idx ON pgqueue.jobs
    (queue, kind, status, enqueued_at DESC, id DESC);
CREATE INDEX jobs_dashboard_name_page_idx ON pgqueue.jobs
    (queue, kind, name, status, enqueued_at DESC, id DESC);
-- The job-name typeahead uses a loose index scan over case-folded names.
-- `text_pattern_ops` provides the `~>=~`/`~>~` comparison operators and `~<~`
-- ordering that let those parameterized prefix bounds remain index conditions
-- under a generic prepared-statement plan.
CREATE INDEX jobs_dashboard_name_prefix_idx ON pgqueue.jobs
    (queue, kind, status, lower(name) text_pattern_ops, enqueued_at DESC, id DESC);
CREATE INDEX jobs_dashboard_ready_idx ON pgqueue.jobs (queue, scheduled_at, id)
    WHERE status = 'queued';
CREATE INDEX jobs_dashboard_terminal_idx ON pgqueue.jobs
    (queue, status, completed_at DESC, id DESC) WHERE status IN ('failed', 'aborted');
-- Active jobs: the sweeper scans them per queue, the dashboard probes single
-- statuses. Both fit one partial index.
CREATE INDEX jobs_active_idx ON pgqueue.jobs (queue, status)
    WHERE status IN ('running', 'aborting');

-- Cron occurrence identity outlives the job row so result retention (including
-- immediate deletion) cannot make a completed or aborted occurrence eligible
-- for enqueue again. Claims only need to survive the scheduler's maximum
-- backfill grace, then the sweeper removes them.
-- The indexed text columns carry `pgqueue.jobs`'s bounds, for the reason that
-- table states them: foreign SQL writers exist by design, and `(queue,
-- dedupe_key, scheduled_at)` is this table's primary key, so an oversized pair
-- fails from inside the B-tree with an opaque `54000` — here on the *scheduler's*
-- insert rather than on the operator's, taking that cron down.
--
-- Exactly `pgqueue.jobs`'s bounds, including where they are *loose*:
-- `dedupe_key` has an upper bound and no lower one, because no Rust writer
-- refuses an empty key. `JobBuilder::dedupe_key("")` on a cron template is a
-- degenerate configuration, but it is one this crate accepts on `jobs`, and a
-- constraint only this table carried would fail it here as an `Error::Db` the
-- scheduler retries for ever — a permanently degraded worker where the same key
-- on a plain job simply works.
CREATE TABLE pgqueue.cron_occurrences (
    queue        text NOT NULL CHECK (octet_length(queue) BETWEEN 1 AND 255),
    dedupe_key   text NOT NULL CHECK (octet_length(dedupe_key) <= 255),
    scheduled_at timestamptz NOT NULL,
    expires_at   timestamptz NOT NULL,
    CONSTRAINT cron_occurrences_timestamps_jiff_range_check CHECK (
        isfinite(scheduled_at) AND scheduled_at < TIMESTAMPTZ '9999-12-30 22:00:01+00'
        AND isfinite(expires_at) AND expires_at < TIMESTAMPTZ '9999-12-30 22:00:01+00'
    ),
    PRIMARY KEY (queue, dedupe_key, scheduled_at)
);

CREATE INDEX cron_occurrences_expiry_idx
    ON pgqueue.cron_occurrences (queue, expires_at);

-- `queue`, `dedupe_key` and `name` are bounded for the reason given above
-- `pgqueue.cron_occurrences`; `(queue, dedupe_key)` is this table's primary key
-- too. `expression` is not indexed, so it needs no bound of its own.
CREATE TABLE pgqueue.cron_schedules (
    queue          text NOT NULL CHECK (octet_length(queue) BETWEEN 1 AND 255),
    dedupe_key     text NOT NULL CHECK (octet_length(dedupe_key) <= 255),
    name           text NOT NULL CHECK (octet_length(name) BETWEEN 1 AND 255),
    expression     text NOT NULL,
    definition     jsonb NOT NULL,
    revision       bigint NOT NULL CHECK (revision >= 0),
    misfire_policy text NOT NULL CHECK (misfire_policy IN ('skip', 'fire_once')),
    grace_ms       bigint CHECK (grace_ms IS NULL OR grace_ms >= 0),
    next_run_at    timestamptz NOT NULL,
    created_at     timestamptz NOT NULL DEFAULT now(),
    updated_at     timestamptz NOT NULL DEFAULT now(),
    -- When a run last succeeded, or NULL until the first success is recorded. It is kept here because nothing else
    -- lasting shows that a cron stopped succeeding: the scheduler moves `next_run_at` on whether or not it queues a
    -- run, and a finished job is deleted once its retention ends.
    last_success_at timestamptz CHECK (
        last_success_at IS NULL
        OR (isfinite(last_success_at) AND last_success_at < TIMESTAMPTZ '9999-12-30 22:00:01+00')
    ),
    -- When the cron was added or got its present expression, whichever came last. The next success is due at the first
    -- occurrence after the later of this and `last_success_at`, so neither makes a cron look overdue at once.
    tracked_since  timestamptz NOT NULL DEFAULT now() CHECK (
        isfinite(tracked_since) AND tracked_since < TIMESTAMPTZ '9999-12-30 22:00:01+00'
    ),
    CONSTRAINT cron_schedules_timestamps_jiff_range_check CHECK (
        isfinite(next_run_at) AND next_run_at < TIMESTAMPTZ '9999-12-30 22:00:01+00'
        AND isfinite(created_at) AND created_at < TIMESTAMPTZ '9999-12-30 22:00:01+00'
        AND isfinite(updated_at) AND updated_at < TIMESTAMPTZ '9999-12-30 22:00:01+00'
    ),
    PRIMARY KEY (queue, dedupe_key)
);

-- No due-time index: every access to this table is by its primary key
-- `(queue, dedupe_key)`, and the `next_run_at <= now()` test is a filter on an
-- already-located row. An index on `next_run_at` would only add write cost to
-- the two statements that advance it on every tick.

CREATE TABLE pgqueue.workers (
    id           uuid PRIMARY KEY,
    -- Bounded like every other indexed queue name: this one sits in
    -- `workers_queue_idx`, with the same exposure to a foreign SQL writer.
    queue        text NOT NULL CHECK (octet_length(queue) BETWEEN 1 AND 255),
    stats        jsonb NOT NULL DEFAULT '{}',
    metadata     jsonb,
    started_at   timestamptz NOT NULL DEFAULT now(),
    heartbeat_at timestamptz NOT NULL DEFAULT now(),
    expires_at   timestamptz NOT NULL,
    accepting    boolean NOT NULL DEFAULT true,
    CONSTRAINT workers_timestamps_jiff_range_check CHECK (
        isfinite(started_at) AND started_at < TIMESTAMPTZ '9999-12-30 22:00:01+00'
        AND isfinite(heartbeat_at) AND heartbeat_at < TIMESTAMPTZ '9999-12-30 22:00:01+00'
        AND isfinite(expires_at) AND expires_at < TIMESTAMPTZ '9999-12-30 22:00:01+00'
    )
);

CREATE INDEX workers_queue_idx ON pgqueue.workers (queue, expires_at, id);
CREATE INDEX workers_dashboard_page_idx ON pgqueue.workers (queue, started_at, id);

-- Two independent, *additive* reasons an attempt is recoverable:
--
--   1. Its configured timeout elapsed. This bounds an attempt even while its
--      worker is alive and healthy.
--   2. Its owner is provably gone — the `pgqueue.workers` lease that covered
--      the attempt lapsed, and has stayed lapsed for the liveness grace.
--
-- Gating (2) on the absence of a timeout made the two mutually exclusive, so
-- setting `timeout_ms` *weakened* crash recovery: a SIGKILLed worker's hour-long
-- attempt stayed `running` for the full hour, holding its dedupe key (which
-- silently deduplicates every re-enqueue and cron occurrence) and leaving
-- `abort_job` stranded in `aborting` with nobody alive to finish it.
--
-- The grace in (2) is measured from the *lease*, not from the attempt. Both
-- clocks are needed: `COALESCE(touched_at, started_at)` is the only one a
-- leaseless consumer has, but on its own it made a long attempt sweepable the
-- instant its owner missed one heartbeat window — a workers-row lock wait, a
-- pool stall, a GC pause or a failover was enough to cancel and re-run work
-- that was still in flight, where before it had the whole `timeout + grace`.
-- Waiting `grace_ms` past the lease's `expires_at` gives a stalled heartbeat the
-- same cushion a slow finish gets. `expires_at > now()` implies
-- `expires_at + grace_ms > now()` for a non-negative grace, so this single
-- predicate still carries the "no live lease" requirement; `sweep_grace` is
-- validated non-negative before it ever reaches here.
--
-- Worker rows are purged only once they have been expired for twice the grace
-- (see `Sweeper::purge_worker_leases`), so a lease that has just lapsed is
-- still on disk to be seen — a deleted row is indistinguishable from one that
-- lapsed an hour ago — and the second grace is its owner's cooperative abort
-- window.
--
-- This opens no double-execution hole: every caller re-checks for a live lease
-- and guards on `attempts`/`worker_id`, so a resurrected owner's `finish` is a
-- no-op.
--
-- The lease is a *parameter*, not a lookup inside the body. `inline_function`
-- refuses to inline any SQL function whose body has a sublink, and this one is
-- applied to every `running`/`aborting` row of a queue by
-- `Sweeper::recover_stuck_jobs` — unbounded by the sweep batch size, and with an
-- `ORDER BY` that forbids an early exit. As an opaque call it built the whole
-- `pgqueue.jobs` tuple as a composite datum per row and re-ran the lease lookup
-- per row: measured over 20,000 active rows and 50 leases at 180 ms / 20,484
-- buffers, against 6.6 ms / 460 for the same predicate inlined over a hashed
-- `LEFT JOIN`. `pgqueue.workers.id` is the primary key, so that join yields at
-- most one row and a NULL `lease_expires_at` is exactly `NOT EXISTS`.
--
-- `COALESCE(lease_expires_at, '-infinity')` rather than `IS NULL OR ...` so the
-- parameter is used once: `inline_function` declines when a parameter used more
-- than once is passed an expensive argument, and the callers that are already
-- keyed by id pass a correlated subquery (an UPDATE's target table cannot be
-- referenced from a join in its own FROM clause).
CREATE FUNCTION pgqueue.job_is_stuck(
    j                pgqueue.jobs,
    grace_ms         bigint,
    lease_expires_at timestamptz
)
RETURNS boolean
LANGUAGE sql
STABLE
AS $$
    SELECT (j.timeout_ms IS NOT NULL
            AND j.started_at + ((j.timeout_ms + grace_ms) * interval '1 millisecond') < now())
        OR (COALESCE(j.touched_at, j.started_at)
                + (grace_ms * interval '1 millisecond') < now()
            AND COALESCE(lease_expires_at, '-infinity')
                + (grace_ms * interval '1 millisecond') <= now())
$$;

-- The job listing's keyset pagination, newest first, in two functions rather
-- than one: per-status laterals riding `jobs_dashboard_status_page_idx` here,
-- and `jobs_dashboard_name_page_idx` in the `_by_name` variant below. Inlined by
-- the planner, so the caller keeps the index scan.
--
-- Two functions because one cannot serve both. A single
-- `(p_name IS NULL OR j.name = p_name)` is not an equality the planner can turn
-- into an index condition unless it folds the parameter into a constant, which
-- a generic plan — the plan sqlx's prepared statements settle into — never
-- does. Measured on PostgreSQL 18.4 over 350,000 retained rows, the dashboard's
-- six-status name-filtered page under `force_generic_plan`:
-- `Index Scan using jobs_dashboard_status_page_idx ...
-- Filter: (($4 IS NULL) OR (name = $4)) ... Rows Removed by Filter: 35556`,
-- 29,422 buffers and 105 ms, growing linearly with retention and unbounded under
-- `JobRetention::Forever` — against the pool the worker dequeues and finalizes
-- with. Split, the same page is an
-- `Index Only Scan using jobs_dashboard_name_page_idx` with the name in the
-- Index Cond: 374 buffers and 0.9 ms. Under `plan_cache_mode = auto` the custom
-- plan happened to cost less and held the fast path off the floor; an operator
-- setting `force_generic_plan` — a common cure for planning overhead — lost it.
--
-- `p_queue` and `p_kind` select the partition to page through and `p_statuses`
-- names the statuses to union, so all three are required: a NULL `p_statuses`
-- drives `unnest` to zero rows rather than skipping the filter. The cursor pair
-- is the optional one — pass NULL to skip it. `p_limit` bounds each status's
-- lateral; the caller re-applies it to the union.
--
-- The cursor is optional to the caller but never to the planner, for the same
-- reason the name is split out below: `(p_cursor_at IS NULL OR (enqueued_at,
-- id) < (p_cursor_at, p_cursor_id))` stays a `Filter` under a generic plan, and
-- every page then reads every row newer than its cursor before its own —
-- measured over 300,000 retained rows under `force_generic_plan`, a 50-row page
-- 250,000 rows deep was `Rows Removed by Filter: 250001`, 6,613 buffers and
-- 61 ms. So the comparison is unconditional and a missing cursor is a sentinel
-- that admits every row: `jobs_timestamps_jiff_range_check` keeps `enqueued_at`
-- finite, so every row sorts before `'infinity'`, and the cursor bounds the
-- index scan instead (5 buffers and 0.1 ms at any depth). A timestamp without
-- an id admits exactly what the `OR` form did, since no id sorts below the nil
-- UUID.
CREATE FUNCTION pgqueue.job_page_keys(
    p_queue     text,
    p_kind      text,
    p_statuses  text[],
    p_cursor_at timestamptz,
    p_cursor_id uuid,
    p_limit     bigint
)
RETURNS TABLE (enqueued_at timestamptz, id uuid)
LANGUAGE sql
STABLE
AS $$
    SELECT candidate.enqueued_at, candidate.id
    FROM unnest(p_statuses) AS requested(status)
    CROSS JOIN LATERAL (
        SELECT j.enqueued_at, j.id
        FROM pgqueue.jobs j
        WHERE j.queue = p_queue
          AND j.kind = p_kind
          AND j.status = requested.status
          AND (j.enqueued_at, j.id) < (COALESCE(p_cursor_at, 'infinity'),
                                       COALESCE(p_cursor_id, '00000000-0000-0000-0000-000000000000'))
        ORDER BY j.enqueued_at DESC, j.id DESC
        LIMIT p_limit
    ) candidate
$$;

-- The same page with the listing's `?name=` filter applied. `p_name` is
-- required and its comparison is unconditional, which is the whole point: it is
-- then an index condition on `jobs_dashboard_name_page_idx` under a generic plan
-- rather than a filter over every row the status index already had to read.
CREATE FUNCTION pgqueue.job_page_keys_by_name(
    p_queue     text,
    p_kind      text,
    p_statuses  text[],
    p_name      text,
    p_cursor_at timestamptz,
    p_cursor_id uuid,
    p_limit     bigint
)
RETURNS TABLE (enqueued_at timestamptz, id uuid)
LANGUAGE sql
STABLE
AS $$
    SELECT candidate.enqueued_at, candidate.id
    FROM unnest(p_statuses) AS requested(status)
    CROSS JOIN LATERAL (
        SELECT j.enqueued_at, j.id
        FROM pgqueue.jobs j
        WHERE j.queue = p_queue
          AND j.kind = p_kind
          AND j.name = p_name
          AND j.status = requested.status
          AND (j.enqueued_at, j.id) < (COALESCE(p_cursor_at, 'infinity'),
                                       COALESCE(p_cursor_id, '00000000-0000-0000-0000-000000000000'))
        ORDER BY j.enqueued_at DESC, j.id DESC
        LIMIT p_limit
    ) candidate
$$;

-- Single-round-trip routines for hot queue operations. Each routine runs as `SECURITY INVOKER`, using the caller's own
-- table privileges. `enqueue_keyed`, `enqueue_keyless`, `finish_batch`, and `job_outcome` accept an optional
-- `p_lock_timeout_ms` to tighten `lock_timeout` locally before touching `pgqueue.jobs`; the others leave `lock_timeout`
-- to their caller's transaction. Under `READ COMMITTED`, lock acquisition and the subsequent read execute as separate
-- statements, so the read always observes a fresh post-lock snapshot.
--
-- None of them may read all of `pgqueue.jobs` with a plan cached while the table was small. For a table of a page or
-- two PostgreSQL prefers a sequential scan to an index, and a generic plan keeps that choice until the next `ANALYZE`
-- of the table: some 7 ms a call over 100,000 rows, and more as the table grows. So `finish_batch`, `job_outcome`, and
-- the cron functions plan each call for the table as it is, a cost that a batch shares and that a waiter backs off to
-- paying every couple of seconds. The keyed enqueues keep their cached plan and rule out the sequential scan instead,
-- which is cheaper than planning each call: their one read of the table matches `jobs_dedupe_key_idx` exactly, however
-- small the table is.

CREATE FUNCTION pgqueue.enqueue_keyed(
    p_lock_ns         integer,
    p_queue           text,
    p_dedupe_key      text,
    p_budget          bigint,
    p_id              uuid,
    p_name            text,
    p_payload         jsonb,
    p_priority        smallint,
    p_max_attempts    integer,
    p_timeout_ms      bigint,
    p_retry_delay_ms  bigint,
    p_backoff         jsonb,
    p_result_ttl_ms   bigint,
    p_failed_ttl_ms   bigint,
    p_scheduled_at    timestamptz,
    p_delay_ms        bigint,
    p_meta            jsonb,
    p_awaited         boolean,
    p_notify          boolean,
    p_notify_channel  text,
    p_lock_timeout_ms integer
)
RETURNS TABLE (
    held                   bigint,
    admitted               boolean,
    inserted_id            uuid,
    existing_id            uuid,
    existing_name          text,
    existing_result_ttl_ms bigint,
    existing_failed_ttl_ms bigint
)
LANGUAGE plpgsql
VOLATILE
SET enable_seqscan = off
AS $$
DECLARE
    v_lock_id       integer := hashtext(length(p_queue)::text || ':' || p_queue || p_dedupe_key);
    v_counted       bigint;
    v_held          bigint;
    v_now           timestamptz;
    v_inserted_id   uuid;
    v_scheduled_at  timestamptz;
    v_existing_id   uuid;
    v_existing_name text;
    v_existing_res  bigint;
    v_existing_fail bigint;
BEGIN
    IF p_lock_timeout_ms IS NOT NULL THEN
        PERFORM set_config('lock_timeout', p_lock_timeout_ms::text || 'ms', true)
        WHERE current_setting('lock_timeout')::interval = interval '0'
           OR current_setting('lock_timeout')::interval > (p_lock_timeout_ms * interval '1 millisecond');
    END IF;

    v_counted := coalesce(nullif(current_setting('pgqueue.dedupe_locks', true), ''), '0')::bigint;
    IF v_counted + 1 <= p_budget THEN
        v_held := v_counted + 1;
    ELSE
        SELECT count(*) INTO v_held FROM (
            SELECT objid FROM pg_catalog.pg_locks
            WHERE locktype = 'advisory' AND pid = pg_backend_pid() AND objsubid = 2
              AND classid = (p_lock_ns::bigint & 4294967295)::oid
            UNION
            SELECT (v_lock_id::bigint & 4294967295)::oid
        ) AS locks;
    END IF;

    IF v_held > p_budget THEN
        RETURN QUERY SELECT v_held, false, NULL::uuid, NULL::uuid, NULL::text, NULL::bigint, NULL::bigint;
        RETURN;
    END IF;

    PERFORM set_config('pgqueue.dedupe_locks', v_held::text, true), pg_advisory_xact_lock(p_lock_ns, v_lock_id);

    SELECT j.id, j.name, j.result_ttl_ms, j.failed_ttl_ms
    INTO v_existing_id, v_existing_name, v_existing_res, v_existing_fail
    FROM pgqueue.jobs j
    WHERE j.queue = p_queue AND j.dedupe_key = p_dedupe_key
      AND j.status IN ('queued', 'running', 'aborting')
    LIMIT 1;

    IF FOUND THEN
        RETURN QUERY SELECT v_held, true, NULL::uuid, v_existing_id, v_existing_name, v_existing_res, v_existing_fail;
        RETURN;
    END IF;

    v_now := clock_timestamp();
    INSERT INTO pgqueue.jobs (
        id, queue, name, payload, dedupe_key, priority, max_attempts,
        timeout_ms, retry_delay_ms, backoff, result_ttl_ms, failed_ttl_ms,
        scheduled_at, enqueued_at, meta, kind, cron_expr, awaited
    )
    VALUES (
        COALESCE(p_id, uuidv7()), p_queue, p_name, p_payload, p_dedupe_key, p_priority, p_max_attempts,
        p_timeout_ms, p_retry_delay_ms, p_backoff, p_result_ttl_ms, p_failed_ttl_ms,
        COALESCE(
            p_scheduled_at,
            v_now + (p_delay_ms * interval '1 millisecond'),
            v_now
        ),
        v_now, p_meta, 'job', NULL, p_awaited
    )
    ON CONFLICT (queue, dedupe_key) WHERE dedupe_key IS NOT NULL
        AND status IN ('queued', 'running', 'aborting') DO NOTHING
    RETURNING pgqueue.jobs.id, pgqueue.jobs.scheduled_at INTO v_inserted_id, v_scheduled_at;

    IF v_inserted_id IS NOT NULL THEN
        IF p_notify AND v_scheduled_at <= v_now THEN
            PERFORM pg_notify(p_notify_channel, 'enqueue');
        END IF;
        RETURN QUERY SELECT v_held, true, v_inserted_id, NULL::uuid, NULL::text, NULL::bigint, NULL::bigint;
        RETURN;
    END IF;

    SELECT j.id, j.name, j.result_ttl_ms, j.failed_ttl_ms
    INTO v_existing_id, v_existing_name, v_existing_res, v_existing_fail
    FROM pgqueue.jobs j
    WHERE j.queue = p_queue AND j.dedupe_key = p_dedupe_key
      AND j.status IN ('queued', 'running', 'aborting')
    LIMIT 1;

    RETURN QUERY SELECT v_held, true, NULL::uuid, v_existing_id, v_existing_name, v_existing_res, v_existing_fail;
END;
$$;

CREATE FUNCTION pgqueue.enqueue_keyless(
    p_queue           text,
    p_id              uuid,
    p_name            text,
    p_payload         jsonb,
    p_priority        smallint,
    p_max_attempts    integer,
    p_timeout_ms      bigint,
    p_retry_delay_ms  bigint,
    p_backoff         jsonb,
    p_result_ttl_ms   bigint,
    p_failed_ttl_ms   bigint,
    p_scheduled_at    timestamptz,
    p_delay_ms        bigint,
    p_meta            jsonb,
    p_awaited         boolean,
    p_notify          boolean,
    p_notify_channel  text,
    p_lock_timeout_ms integer
)
RETURNS uuid
LANGUAGE plpgsql
VOLATILE
AS $$
DECLARE
    v_now          timestamptz;
    v_inserted_id  uuid;
    v_scheduled_at timestamptz;
BEGIN
    IF p_lock_timeout_ms IS NOT NULL THEN
        PERFORM set_config('lock_timeout', p_lock_timeout_ms::text || 'ms', true)
        WHERE current_setting('lock_timeout')::interval = interval '0'
           OR current_setting('lock_timeout')::interval > (p_lock_timeout_ms * interval '1 millisecond');
    END IF;

    v_now := clock_timestamp();
    INSERT INTO pgqueue.jobs (
        id, queue, name, payload, dedupe_key, priority, max_attempts,
        timeout_ms, retry_delay_ms, backoff, result_ttl_ms, failed_ttl_ms,
        scheduled_at, enqueued_at, meta, kind, cron_expr, awaited
    )
    VALUES (
        COALESCE(p_id, uuidv7()), p_queue, p_name, p_payload, NULL, p_priority, p_max_attempts,
        p_timeout_ms, p_retry_delay_ms, p_backoff, p_result_ttl_ms, p_failed_ttl_ms,
        COALESCE(
            p_scheduled_at,
            v_now + (p_delay_ms * interval '1 millisecond'),
            v_now
        ),
        v_now, p_meta, 'job', NULL, p_awaited
    )
    RETURNING pgqueue.jobs.id, pgqueue.jobs.scheduled_at INTO v_inserted_id, v_scheduled_at;

    IF v_inserted_id IS NOT NULL AND p_notify AND v_scheduled_at <= v_now THEN
        PERFORM pg_notify(p_notify_channel, 'enqueue');
    END IF;
    RETURN v_inserted_id;
END;
$$;

-- The holders are read one key at a time. As one `dedupe_key = ANY (p_keys)` the read has other indexes to choose from,
-- and statistics taken while the queue has no live jobs make an index on its status look cheapest: that reads every
-- live job and compares each with every key, while the batch holds all of its key locks.
CREATE FUNCTION pgqueue.lock_and_read_dedupe_holders(
    p_lock_ns integer,
    p_queue   text,
    p_keys    text[],
    p_budget  bigint
)
RETURNS TABLE (
    held          bigint,
    admitted      boolean,
    dedupe_key    text,
    id            uuid,
    name          text,
    result_ttl_ms bigint,
    failed_ttl_ms bigint
)
LANGUAGE plpgsql
VOLATILE
SET plan_cache_mode = force_generic_plan
SET enable_seqscan = off
AS $$
DECLARE
    v_counted bigint;
    v_wanted  bigint;
    v_held    bigint;
    v_lock_id integer;
BEGIN
    SELECT count(DISTINCT hashtext(length(p_queue)::text || ':' || p_queue || key))
    INTO v_wanted
    FROM unnest(p_keys) AS keys(key);

    v_counted := coalesce(nullif(current_setting('pgqueue.dedupe_locks', true), ''), '0')::bigint;
    IF v_counted + v_wanted <= p_budget THEN
        v_held := v_counted + v_wanted;
    ELSE
        SELECT count(*) INTO v_held FROM (
            SELECT objid FROM pg_catalog.pg_locks
            WHERE locktype = 'advisory' AND pid = pg_backend_pid() AND objsubid = 2
              AND classid = (p_lock_ns::bigint & 4294967295)::oid
            UNION
            SELECT (hashtext(length(p_queue)::text || ':' || p_queue || key)::bigint & 4294967295)::oid
            FROM unnest(p_keys) AS keys(key)
        ) AS locks;
    END IF;

    IF v_held > p_budget THEN
        RETURN QUERY SELECT v_held, false, NULL::text, NULL::uuid, NULL::text, NULL::bigint, NULL::bigint;
        RETURN;
    END IF;

    PERFORM set_config('pgqueue.dedupe_locks', v_held::text, true);

    FOR v_lock_id IN
        SELECT DISTINCT hashtext(length(p_queue)::text || ':' || p_queue || key) AS lock_id
        FROM unnest(p_keys) AS keys(key)
        ORDER BY lock_id
    LOOP
        PERFORM pg_advisory_xact_lock(p_lock_ns, v_lock_id);
    END LOOP;

    RETURN QUERY
    SELECT v_held, true, holder.*
    FROM unnest(p_keys) AS keys(key)
    CROSS JOIN LATERAL (
        SELECT j.dedupe_key, j.id, j.name, j.result_ttl_ms, j.failed_ttl_ms
        FROM pgqueue.jobs j
        WHERE j.queue = p_queue AND j.dedupe_key = keys.key
          AND j.status IN ('queued', 'running', 'aborting')
        LIMIT 1
    ) AS holder;

    IF NOT FOUND THEN
        RETURN QUERY SELECT v_held, true, NULL::text, NULL::uuid, NULL::text, NULL::bigint, NULL::bigint;
    END IF;
END;
$$;

-- Stamps the success of cron job `p_job_id` on its schedule, for a statement that has locked the job's row and is about
-- to complete it: before, since a row with no retention is deleted.
--
-- A scheduled run carries its schedule's key. A run retried by hand (`Queue::retry_job`) carries none, so it is matched
-- by what it runs instead: the name, expression, payload and meta its schedule published. Two schedules alike in all
-- four cannot be told apart, and then neither is credited.
--
-- The scheduler locks the schedule row before job rows, so waiting for it here, with the job locked, could deadlock.
-- When another transaction holds it, this writes nothing and returns false, and the caller must leave the job
-- unfinished for a later try, or the success would be lost. A role that may not write the schedule records nothing,
-- which must not keep it from finishing jobs.
CREATE FUNCTION pgqueue.record_cron_success(p_queue text, p_job_id uuid)
RETURNS boolean
LANGUAGE plpgsql
VOLATILE
SET plan_cache_mode = force_custom_plan
AS $$
DECLARE
    v_name       text;
    v_key        text;
    v_expression text;
    v_payload    jsonb;
    v_meta       jsonb;
BEGIN
    SELECT j.name, j.dedupe_key, j.cron_expr, j.payload, j.meta
    INTO v_name, v_key, v_expression, v_payload, v_meta
    FROM pgqueue.jobs j
    WHERE j.id = p_job_id;
    IF v_key IS NULL THEN
        SELECT min(s.dedupe_key) INTO v_key
        FROM pgqueue.cron_schedules s
        WHERE s.queue = p_queue AND s.name = v_name AND s.expression = v_expression
          AND s.definition -> 'payload' = v_payload AND s.definition -> 'meta' = v_meta
        HAVING count(*) = 1;
    END IF;

    -- Without a row there is nothing to record: no schedule matched, the cron was removed, or a policy keeps this role
    -- from writing it. `NOWAIT` tells that from a row somebody holds, which `SKIP LOCKED` would not.
    PERFORM 1 FROM pgqueue.cron_schedules s
    WHERE s.queue = p_queue AND s.dedupe_key = v_key
    FOR NO KEY UPDATE NOWAIT;
    IF FOUND THEN
        UPDATE pgqueue.cron_schedules s
        SET last_success_at = GREATEST(s.last_success_at, clock_timestamp())
        WHERE s.queue = p_queue AND s.dedupe_key = v_key;
    END IF;
    RETURN true;
EXCEPTION
    WHEN lock_not_available THEN
        RETURN false;
    WHEN insufficient_privilege THEN
        RETURN true;
END;
$$;

-- Finishes a batch of jobs, recording the successes of the cron jobs in it. A job whose row another transaction holds
-- is left out, and so is a cron job whose schedule row is held, which its worker then finishes with `finish_cron`. A
-- batch without a completed cron job never touches `pgqueue.cron_schedules`.
CREATE FUNCTION pgqueue.finish_batch(
    p_ids             uuid[],
    p_statuses        text[],
    p_results         text[],
    p_errors          text[],
    p_attempts        integer[],
    p_worker_id       uuid,
    p_queue           text,
    p_swept           text,
    p_swept_marker    jsonb,
    p_done_channel    text,
    p_lock_timeout_ms integer
)
RETURNS TABLE (id uuid, attempts integer, status text)
LANGUAGE plpgsql
VOLATILE
SET plan_cache_mode = force_custom_plan
AS $$
BEGIN
    IF p_lock_timeout_ms IS NOT NULL THEN
        PERFORM set_config('lock_timeout', p_lock_timeout_ms::text || 'ms', true)
        WHERE current_setting('lock_timeout')::interval = interval '0'
           OR current_setting('lock_timeout')::interval > (p_lock_timeout_ms * interval '1 millisecond');
    END IF;

    RETURN QUERY
    WITH requested AS (
        SELECT *
        FROM unnest(p_ids, p_statuses, p_results, p_errors, p_attempts)
            AS t(id, status, result_text, error, attempts)
    ),
    candidate AS (
        SELECT j.id, r.attempts, r.status, r.result_text, r.error,
               CASE WHEN r.status = 'complete' THEN j.result_ttl_ms ELSE j.failed_ttl_ms END AS ttl_ms,
               r.status = 'complete' AND j.kind = 'cron' AS cron_success
        FROM requested r
        JOIN pgqueue.jobs j ON j.id = r.id
        WHERE j.queue IS NOT DISTINCT FROM p_queue
          AND CASE j.status WHEN 'running' THEN true
                            WHEN 'aborting' THEN r.status = 'aborted'
                                                 OR (j.error = p_swept AND j.result = p_swept_marker)
                            ELSE false END
          AND j.attempts = r.attempts AND j.worker_id IS NOT DISTINCT FROM p_worker_id
        ORDER BY j.id
        FOR UPDATE OF j SKIP LOCKED
    ),
    -- Materialized, so that each success is recorded once although two statements below read this.
    finishing AS MATERIALIZED (
        SELECT c.*
        FROM candidate c
        WHERE CASE WHEN c.cron_success THEN pgqueue.record_cron_success(p_queue, c.id) ELSE true END
    ),
    deleted AS (
        DELETE FROM pgqueue.jobs j
        USING finishing c
        WHERE j.id = c.id AND c.ttl_ms = 0
        RETURNING j.id, c.attempts, j.awaited, c.status
    ),
    updated AS (
        UPDATE pgqueue.jobs j
        SET status = c.status,
            result = c.result_text::jsonb,
            error = CASE WHEN c.status = 'complete' THEN c.error ELSE COALESCE(c.error, j.error) END,
            completed_at = clock_timestamp(), touched_at = clock_timestamp(),
            expires_at = CASE WHEN c.ttl_ms IS NULL THEN NULL
                              ELSE clock_timestamp() + (c.ttl_ms * interval '1 millisecond') END
        FROM finishing c
        WHERE j.id = c.id AND c.ttl_ms IS DISTINCT FROM 0
        RETURNING j.id, c.attempts, j.awaited, c.status
    ),
    finished AS (
        SELECT d.id, d.attempts, d.awaited, d.status FROM deleted d
        UNION ALL
        SELECT u.id, u.attempts, u.awaited, u.status FROM updated u
    )
    SELECT finished.id, finished.attempts, finished.status
    FROM finished
    CROSS JOIN LATERAL (
        SELECT CASE WHEN finished.awaited
                    THEN pg_notify(
                        p_done_channel,
                        '{"id":"' || finished.id || '","status":"' || finished.status || '"}'
                    )
               END
    ) AS notified;
END;
$$;

-- Completes one cron job and records its success, waiting for the locks that `finish_batch` skips. It takes them in the
-- scheduler's order, the schedule before the job, so that neither can wait for the other in a circle. Returns false
-- when the job is no longer this attempt's to complete.
CREATE FUNCTION pgqueue.finish_cron(
    p_id           uuid,
    p_result       jsonb,
    p_error        text,
    p_attempts     integer,
    p_worker_id    uuid,
    p_queue        text,
    p_swept        text,
    p_swept_marker jsonb,
    p_done_channel text
)
RETURNS boolean
LANGUAGE plpgsql
VOLATILE
SET plan_cache_mode = force_custom_plan
AS $$
BEGIN
    BEGIN
        -- Waits for nothing when the job is no longer this attempt's, nor for a run retried by hand, which has no
        -- dedupe key: with no attempt to spare either, the sweeper can take that one from a live worker meanwhile.
        PERFORM 1 FROM pgqueue.cron_schedules s
        WHERE s.queue = p_queue AND s.dedupe_key = (
            SELECT j.dedupe_key FROM pgqueue.jobs j
            WHERE j.id = p_id AND j.queue IS NOT DISTINCT FROM p_queue
              AND j.attempts = p_attempts AND j.worker_id IS NOT DISTINCT FROM p_worker_id
              AND (j.status = 'running' OR (j.status = 'aborting' AND j.error = p_swept AND j.result = p_swept_marker))
        )
        FOR NO KEY UPDATE;
    EXCEPTION WHEN insufficient_privilege THEN
        -- `record_cron_success` will record nothing either, so there is no lock to take.
    END;
    PERFORM 1 FROM pgqueue.jobs j
    WHERE j.id = p_id AND j.queue IS NOT DISTINCT FROM p_queue
      AND j.attempts = p_attempts AND j.worker_id IS NOT DISTINCT FROM p_worker_id
      AND (j.status = 'running' OR (j.status = 'aborting' AND j.error = p_swept AND j.result = p_swept_marker))
    FOR UPDATE;
    IF NOT FOUND THEN
        RETURN false;
    END IF;

    -- Both rows are this transaction's now, so the batch does not skip the job.
    PERFORM 1 FROM pgqueue.finish_batch(
        ARRAY[p_id], ARRAY['complete'], ARRAY[p_result::text], ARRAY[p_error], ARRAY[p_attempts],
        p_worker_id, p_queue, p_swept, p_swept_marker, p_done_channel, NULL
    );
    -- Unless the first statement above did not wait for the schedule, or found none and one was added, and locked,
    -- since. False would report the job as lost to somebody else.
    IF NOT FOUND THEN
        RAISE EXCEPTION 'the schedule of cron job % is locked', p_id USING ERRCODE = 'lock_not_available';
    END IF;
    RETURN true;
END;
$$;

CREATE FUNCTION pgqueue.job_outcome(
    p_id              uuid,
    p_queue           text,
    p_for_waiter      boolean,
    p_lock_timeout_ms integer
)
RETURNS TABLE (
    status   text,
    attempts integer,
    awaited  boolean,
    result   jsonb,
    error    text
)
LANGUAGE plpgsql
VOLATILE
SET plan_cache_mode = force_custom_plan
AS $$
BEGIN
    IF p_lock_timeout_ms IS NOT NULL THEN
        PERFORM set_config('lock_timeout', p_lock_timeout_ms::text || 'ms', true)
        WHERE current_setting('lock_timeout')::interval = interval '0'
           OR current_setting('lock_timeout')::interval > (p_lock_timeout_ms * interval '1 millisecond');
    END IF;

    RETURN QUERY
    SELECT j.status, j.attempts, j.awaited,
           CASE WHEN p_for_waiter AND j.status = 'complete' THEN j.result END,
           CASE WHEN j.status = 'aborted' OR (p_for_waiter AND j.status = 'failed') THEN j.error END
    FROM pgqueue.jobs j
    WHERE j.id = p_id AND j.queue IS NOT DISTINCT FROM p_queue;
END;
$$;

-- Read access for the built-in monitoring role, so an operator's metrics exporter can watch queue depth, worker leases
-- and cron schedules, which is everything `Queue::counts` reads, without a custom grant per deployment. `pg_monitor` is
-- the role PostgreSQL ships for exactly this, and it carries no write privilege here.
--
-- Column by column, to leave out the documents applications store: job payloads, results, errors and metadata, dedupe
-- keys, cron definitions, and workers' stats and metadata can each hold whatever an application puts there, such as
-- tokens or personal data. Monitoring agents are routinely granted `pg_monitor`, and it reads no table data anywhere
-- else.
GRANT USAGE ON SCHEMA pgqueue TO pg_monitor;

GRANT SELECT (
    id, queue, name, status, priority, attempts, refunds, max_attempts, timeout_ms, retry_delay_ms, backoff,
    result_ttl_ms, failed_ttl_ms, scheduled_at, enqueued_at, started_at, touched_at, completed_at, expires_at,
    worker_id, kind, cron_expr, retried_at, awaited
) ON pgqueue.jobs TO pg_monitor;

GRANT SELECT (id, queue, started_at, heartbeat_at, expires_at, accepting) ON pgqueue.workers TO pg_monitor;

GRANT SELECT (
    queue, name, expression, revision, misfire_policy, grace_ms, next_run_at, created_at, updated_at, last_success_at,
    tracked_since
) ON pgqueue.cron_schedules TO pg_monitor;

GRANT SELECT (queue, scheduled_at, expires_at) ON pgqueue.cron_occurrences TO pg_monitor;

GRANT SELECT ON pgqueue.migrations TO pg_monitor;
