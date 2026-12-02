-- Tested on PostgreSQL 9.4.26 and 18.7.
-- Resource accounting must retain the original division-by-zero error.
SET pg_stat_kcache.track = 'all';
SET pg_stat_statements.track = 'all';

-- Test case 1. Preconditions are track_portals = off and track_errors = off.
-- Expect no statistics row for the failed statement.
SET pg_stat_kcache.track_portals = off;
SET pg_stat_kcache.track_errors = off;
SET pg_stat_kcache.track = 'none';
SELECT pg_stat_kcache_reset();
SET pg_stat_kcache.track = 'all';

-- The denominator becomes zero only after all MD5 calls have completed.
SELECT 1 / (sum(length(md5(i::text))) - 64000000) AS failing_work
FROM generate_series(1, 2000000) AS g(i);

SELECT count(*) = 0 AS failed_query_ignored
FROM pg_stat_kcache() k
JOIN pg_database d ON d.oid = k.dbid
WHERE d.datname = current_database()
  AND k.top;

-- Test case 2. Preconditions are track_portals = off and track_errors = on.
-- Expect one statistics row with positive CPU time for the failed statement.
SET pg_stat_kcache.track_errors = on;
SET pg_stat_kcache.track = 'none';
SELECT pg_stat_kcache_reset();
SET pg_stat_kcache.track = 'all';

-- The denominator becomes zero only after all MD5 calls have completed.
SELECT 1 / (sum(length(md5(i::text))) - 64000000) AS failing_work
FROM generate_series(1, 2000000) AS g(i);

SELECT count(*) = 1
       AND min(k.exec_user_time + k.exec_system_time) > 0 AS failed_query_counted
FROM pg_stat_kcache() k
JOIN pg_database d ON d.oid = k.dbid
WHERE d.datname = current_database()
  AND k.top;

-- Test case 3. Preconditions are track_portals = off and track_errors = on.
-- Expect only the intervening SELECT; the cursor no longer owns its slot.
SET pg_stat_kcache.track_portals = off;
SET pg_stat_kcache.track_errors = on;
SET pg_stat_kcache.track = 'none';
SELECT pg_stat_kcache_reset();
SET pg_stat_kcache.track = 'all';

BEGIN;
DECLARE failing_cursor CURSOR FOR
SELECT CASE WHEN i = 2 THEN 1 / (i - i) ELSE i END AS portal_work
FROM generate_series(1, 2) AS g(i);
FETCH NEXT FROM failing_cursor;

-- This SELECT replaces the cursor's static slot when portal tracking is off.
SELECT sum(i::bigint * i) AS intervening_work
FROM generate_series(1, 10000) AS g(i);

-- Fail on the second row, after the unrelated SELECT has completed.
FETCH NEXT FROM failing_cursor;
ROLLBACK;

SELECT count(*) = 1
       AND min(k.exec_user_time + k.exec_system_time) > 0 AS portal_error_untracked
FROM pg_stat_kcache() k
JOIN pg_database d ON d.oid = k.dbid
WHERE d.datname = current_database()
  AND k.top;

-- Test case 4. Preconditions are track_portals = on and track_errors = on.
-- Expect both the intervening SELECT and the failed cursor.
SET pg_stat_kcache.track_portals = on;
SET pg_stat_kcache.track_errors = on;
SET pg_stat_kcache.track = 'none';
SELECT pg_stat_kcache_reset();
SET pg_stat_kcache.track = 'all';

BEGIN;
DECLARE failing_cursor CURSOR FOR
SELECT CASE WHEN i = 2 THEN 1 / (i - i) ELSE i END AS portal_work
FROM generate_series(1, 2) AS g(i);
FETCH NEXT FROM failing_cursor;

-- This SELECT replaces the cursor's static slot when portal tracking is off.
SELECT sum(i::bigint * i) AS intervening_work
FROM generate_series(1, 10000) AS g(i);

-- Fail on the second row, after the unrelated SELECT has completed.
FETCH NEXT FROM failing_cursor;
ROLLBACK;

SELECT count(*) = 2
       AND min(k.exec_user_time + k.exec_system_time) > 0 AS portal_error_tracked
FROM pg_stat_kcache() k
JOIN pg_database d ON d.oid = k.dbid
WHERE d.datname = current_database()
  AND k.top;

RESET pg_stat_kcache.track_errors;
RESET pg_stat_kcache.track_portals;
RESET pg_stat_kcache.track;
RESET pg_stat_statements.track;
