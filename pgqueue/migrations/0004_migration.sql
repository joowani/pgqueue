-- Stops a pooled connection from reading all of `pgqueue.jobs` with a plan it cached while the table was small.
--
-- For a table of a page or two PostgreSQL prefers a sequential scan to an index, and a generic plan keeps that choice
-- until the next `ANALYZE` of the table. So a burst into a queue that had been idle read the whole table for every
-- batch of finished jobs and every keyed batch enqueue, whose functions forced the generic plan, and for every keyed
-- enqueue and result read, whose functions settle on it after five calls: some 7 ms a call over 100,000 rows, and more
-- as the table grows.
--
-- `finish_batch` now plans each call for the table as it is, a cost the whole batch shares, and so does `job_outcome`,
-- which a waiter backs off to calling every couple of seconds. `enqueue_keyed` writes one job a call, so it keeps its
-- cached plan and rules out the sequential scan instead, which is cheaper than planning each call: its one read of the
-- table matches `jobs_dedupe_key_idx` exactly, however small the table is.

ALTER FUNCTION pgqueue.finish_batch(
    uuid[], text[], text[], text[], integer[], uuid, text, text, jsonb, text, integer
) SET plan_cache_mode = force_custom_plan;

ALTER FUNCTION pgqueue.job_outcome(uuid, text, boolean, integer) SET plan_cache_mode = force_custom_plan;

ALTER FUNCTION pgqueue.enqueue_keyed(
    integer, text, text, bigint, uuid, text, jsonb, smallint, integer, bigint, bigint, jsonb, bigint, bigint,
    timestamptz, bigint, jsonb, boolean, boolean, text, integer
) SET enable_seqscan = off;

-- The same for a keyed batch, whose holders are now read one key at a time. As one `dedupe_key = ANY (p_keys)` the read
-- had other indexes to choose from, and statistics taken while the queue had no live jobs made an index on its status
-- look cheapest: that read every live job and compared each with every key, while the batch held all of its key locks.
-- Only the options and the final read differ from migration 3.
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
