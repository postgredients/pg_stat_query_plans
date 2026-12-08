-- MERGE RETURNING in COPY, all-level tracking.
CREATE TABLE merge_returning_tab (x int);
SET pg_stat_query_plans.track = 'all';
SELECT pg_stat_query_plans_reset() IS NOT NULL AS t;
COPY (MERGE INTO merge_returning_tab USING (SELECT 1 id) AS merge_source ON x = id
  WHEN MATCHED THEN UPDATE SET x = id
  WHEN NOT MATCHED THEN INSERT (x) VALUES (id) RETURNING x) TO stdout;
SELECT toplevel, calls, query FROM pg_stat_query_plans
  ORDER BY query COLLATE "C";

-- MERGE RETURNING in COPY, top-level tracking.
SET pg_stat_query_plans.track = 'top';
SELECT pg_stat_query_plans_reset() IS NOT NULL AS t;
COPY (MERGE INTO merge_returning_tab USING (SELECT 1 id) AS merge_source ON x = id
  WHEN MATCHED THEN UPDATE SET x = id
  WHEN NOT MATCHED THEN INSERT (x) VALUES (id) RETURNING x) TO stdout;
SELECT toplevel, calls, query FROM pg_stat_query_plans
  ORDER BY query COLLATE "C";
