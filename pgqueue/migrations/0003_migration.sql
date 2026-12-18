-- Single-round-trip routines for hot queue operations. Each routine runs as
-- `SECURITY INVOKER` (using the caller's own table privileges). `enqueue_keyed`,
-- `enqueue_keyless`, `finish_batch`, and `job_outcome` accept an optional
-- `p_lock_timeout_ms` to tighten `lock_timeout` locally before touching
-- `pgqueue.jobs`, whereas `lock_and_read_dedupe_holders` intentionally leaves
-- `lock_timeout` to its caller's transaction. Under `READ COMMITTED`, lock
-- acquisition and the subsequent read execute as separate statements so the
-- read always observes a fresh post-lock snapshot.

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
    SELECT v_held, true, j.dedupe_key, j.id, j.name, j.result_ttl_ms, j.failed_ttl_ms
    FROM pgqueue.jobs j
    WHERE j.queue = p_queue AND j.dedupe_key = ANY(p_keys)
      AND j.status IN ('queued', 'running', 'aborting');

    IF NOT FOUND THEN
        RETURN QUERY SELECT v_held, true, NULL::text, NULL::uuid, NULL::text, NULL::bigint, NULL::bigint;
    END IF;
END;
$$;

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
SET plan_cache_mode = force_generic_plan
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
               CASE WHEN r.status = 'complete' THEN j.result_ttl_ms ELSE j.failed_ttl_ms END AS ttl_ms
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
    deleted AS (
        DELETE FROM pgqueue.jobs j
        USING candidate c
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
        FROM candidate c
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
