\set ON_ERROR_STOP on
\pset pager off
\pset format unaligned

CREATE EXTENSION pg_stat_query_plans;
SET client_min_messages = warning;
SELECT pg_stat_query_plans_reset();

-- Unique query texts fill most of the arena without reaching the 20,000-entry
-- limit.  Each is longer than max_query_len and is stored as plaintext.
\set ECHO none
\o /dev/null
SELECT 'SET application_name = ' ||
       quote_literal('pgqp_prefill_' || i || '_' || repeat(md5(i::text), 520)) || ';'
FROM generate_series(1, 900) AS g(i)
\gexec
\o
\set ECHO all

SELECT storage_offset > 14000000 AS arena_near_limit
FROM pg_stat_query_plans_info;
SELECT pg_stat_query_plans_reset();
SELECT storage_offset < 1024 AS reset_compacted
FROM pg_stat_query_plans_info;

-- Reuse enough entries to exhaust the stale high-water offset on an unpatched
-- build.  The fixed build has compacted and completes this refill.
\set ECHO none
\o /dev/null
SELECT 'SET application_name = ' ||
       quote_literal('pgqp_refill_' || i || '_' || repeat(md5(i::text), 520)) || ';'
FROM generate_series(1, 200) AS g(i)
\gexec
\o
\set ECHO all

SELECT storage_offset > 0 AS refill_completed
FROM pg_stat_query_plans_info;
\echo storage_arena_reset_complete
