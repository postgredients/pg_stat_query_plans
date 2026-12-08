--
-- Cursors
--

-- These tests require track_utility to be enabled.
SET pg_stat_query_plans.track_utility = TRUE;
SELECT pg_stat_query_plans_reset() IS NOT NULL AS t;

-- DECLARE
-- SELECT is normalized.
DECLARE cursor_stats_1 CURSOR WITH HOLD FOR SELECT 1;
CLOSE cursor_stats_1;
DECLARE cursor_stats_1 CURSOR WITH HOLD FOR SELECT 2;
CLOSE cursor_stats_1;

\pset format unaligned
SELECT calls, rows, query FROM pg_stat_query_plans_sql
  WHERE query LIKE 'DECLARE cursor_stats_%'
     OR query LIKE 'SELECT pg_stat_query_plans_reset()%'
  ORDER BY query COLLATE "C", calls, rows;
SELECT calls, rows, query FROM pg_stat_query_plans
  WHERE query LIKE 'DECLARE cursor_stats_%'
     OR query LIKE 'SELECT pg_stat_query_plans_reset()%'
  ORDER BY query COLLATE "C", calls, rows;
\pset format aligned
SELECT pg_stat_query_plans_reset() IS NOT NULL AS t;

-- FETCH
BEGIN;
DECLARE cursor_stats_1 CURSOR WITH HOLD FOR SELECT 2;
DECLARE cursor_stats_2 CURSOR WITH HOLD FOR SELECT 3;
FETCH 1 IN cursor_stats_1;
FETCH 1 IN cursor_stats_2;
CLOSE cursor_stats_1;
CLOSE cursor_stats_2;
COMMIT;

\pset format unaligned
SELECT calls, rows, query FROM pg_stat_query_plans_sql
  WHERE query LIKE 'DECLARE cursor_stats_%'
     OR query LIKE 'SELECT pg_stat_query_plans_reset()%'
  ORDER BY query COLLATE "C", calls, rows;
SELECT calls, rows, query FROM pg_stat_query_plans
  WHERE query LIKE 'DECLARE cursor_stats_%'
     OR query LIKE 'SELECT pg_stat_query_plans_reset()%'
  ORDER BY query COLLATE "C", calls, rows;
\pset format aligned
SELECT pg_stat_query_plans_reset() IS NOT NULL AS t;
