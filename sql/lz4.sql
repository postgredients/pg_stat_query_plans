-- Query text and example plans must survive an LZ4 round trip.
CREATE EXTENSION pg_stat_query_plans;
\pset format unaligned
\pset tuples_only on
SET pg_stat_query_plans.track = 'top';
SET pg_stat_query_plans.example_plan_format = 'text';
SET pg_stat_query_plans.pgqp_encoding = 'lz4';
SELECT pg_stat_query_plans_reset() IS NOT NULL AS t;

SELECT current_schema() AS lz4_round_trip;

SELECT query = 'SELECT current_schema() AS lz4_round_trip;' AS query_ok,
       length(query) = length('SELECT current_schema() AS lz4_round_trip;') AS query_length_ok,
       COALESCE(example_plan <> '', false) AS plan_not_empty,
       COALESCE(position('Result' in example_plan) > 0, false) AS plan_has_result
FROM pg_stat_query_plans
WHERE query LIKE '%lz4_round_trip%';
\q
