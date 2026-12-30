-- Replaces the functions whose SQL another role could take over. PostgreSQL prefers an operator or function whose types
-- match exactly, in any schema on the `search_path`, to a built-in that needs a cast or takes any type. A role that can
-- create objects in one of those schemas could so run its own code with the rights of whoever calls these functions.
-- Every call below matches a built-in exactly or names `pg_catalog`, as the module documentation of `database.rs` asks
-- of all SQL. That includes literals: `jsonb -> 'key'` first looks for an operator that takes two `jsonb`, and only
-- `'key'::text` rules that out. An `unnest` of several arrays is always the built-in, which has no qualified form.
--
-- The first migration explains how each function works. Only `record_cron_success` also behaves differently.

CREATE OR REPLACE FUNCTION pgqueue.job_is_stuck(
    j                pgqueue.jobs,
    grace_ms         bigint,
    lease_expires_at timestamptz
)
RETURNS boolean
LANGUAGE sql
STABLE
AS $$
    SELECT (j.timeout_ms IS NOT NULL
            AND j.started_at + ((j.timeout_ms + grace_ms)::float8 * interval '1 millisecond') < now())
        OR (COALESCE(j.touched_at, j.started_at)
                + (grace_ms::float8 * interval '1 millisecond') < now()
            AND COALESCE(lease_expires_at, '-infinity')
                + (grace_ms::float8 * interval '1 millisecond') <= now())
$$;

CREATE OR REPLACE FUNCTION pgqueue.job_page_keys(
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
    FROM pg_catalog.unnest(p_statuses) AS requested(status)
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

CREATE OR REPLACE FUNCTION pgqueue.job_page_keys_by_name(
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
    FROM pg_catalog.unnest(p_statuses) AS requested(status)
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

CREATE OR REPLACE FUNCTION pgqueue.enqueue_keyed(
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
           OR current_setting('lock_timeout')::interval > (p_lock_timeout_ms::float8 * interval '1 millisecond');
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
            v_now + (p_delay_ms::float8 * interval '1 millisecond'),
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

CREATE OR REPLACE FUNCTION pgqueue.enqueue_keyless(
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
           OR current_setting('lock_timeout')::interval > (p_lock_timeout_ms::float8 * interval '1 millisecond');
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
            v_now + (p_delay_ms::float8 * interval '1 millisecond'),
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

CREATE OR REPLACE FUNCTION pgqueue.lock_and_read_dedupe_holders(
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
    SELECT pg_catalog.count(DISTINCT hashtext(length(p_queue)::text || ':' || p_queue || key))
    INTO v_wanted
    FROM pg_catalog.unnest(p_keys) AS keys(key);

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
            FROM pg_catalog.unnest(p_keys) AS keys(key)
        ) AS locks;
    END IF;

    IF v_held > p_budget THEN
        RETURN QUERY SELECT v_held, false, NULL::text, NULL::uuid, NULL::text, NULL::bigint, NULL::bigint;
        RETURN;
    END IF;

    PERFORM set_config('pgqueue.dedupe_locks', v_held::text, true);

    FOR v_lock_id IN
        SELECT DISTINCT hashtext(length(p_queue)::text || ':' || p_queue || key) AS lock_id
        FROM pg_catalog.unnest(p_keys) AS keys(key)
        ORDER BY lock_id
    LOOP
        PERFORM pg_advisory_xact_lock(p_lock_ns, v_lock_id);
    END LOOP;

    RETURN QUERY
    SELECT v_held, true, holder.*
    FROM pg_catalog.unnest(p_keys) AS keys(key)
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

-- A run counts for a cron only if it carries out what the cron's schedule publishes: the same name, expression, payload
-- and meta. Its dedupe key alone used to be enough, so a role that may only insert jobs could pass any job off as a
-- success of a cron that keeps failing. A run still under way when a release changes one of the four does not count.
-- One retried by hand has no key, and counts if exactly one schedule matches.
CREATE OR REPLACE FUNCTION pgqueue.record_cron_success(p_queue text, p_job_id uuid)
RETURNS boolean
LANGUAGE plpgsql
VOLATILE
SET plan_cache_mode = force_custom_plan
AS $$
DECLARE
    v_key text;
BEGIN
    SELECT min(s.dedupe_key) INTO v_key
    FROM pgqueue.jobs j
    JOIN pgqueue.cron_schedules s ON s.name = j.name AND s.expression = j.cron_expr
        AND s.definition -> 'payload'::text = j.payload AND s.definition -> 'meta'::text = j.meta
    WHERE j.id = p_job_id AND s.queue = p_queue AND (j.dedupe_key IS NULL OR s.dedupe_key = j.dedupe_key)
    HAVING count(*) = 1;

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

CREATE OR REPLACE FUNCTION pgqueue.finish_batch(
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
           OR current_setting('lock_timeout')::interval > (p_lock_timeout_ms::float8 * interval '1 millisecond');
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
                              ELSE clock_timestamp() + (c.ttl_ms::float8 * interval '1 millisecond') END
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
                        '{"id":"' || finished.id::text || '","status":"' || finished.status || '"}'
                    )
               END
    ) AS notified;
END;
$$;

CREATE OR REPLACE FUNCTION pgqueue.job_outcome(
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
           OR current_setting('lock_timeout')::interval > (p_lock_timeout_ms::float8 * interval '1 millisecond');
    END IF;

    RETURN QUERY
    SELECT j.status, j.attempts, j.awaited,
           CASE WHEN p_for_waiter AND j.status = 'complete' THEN j.result END,
           CASE WHEN j.status = 'aborted' OR (p_for_waiter AND j.status = 'failed') THEN j.error END
    FROM pgqueue.jobs j
    WHERE j.id = p_id AND j.queue IS NOT DISTINCT FROM p_queue;
END;
$$;
