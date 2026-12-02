-- Tested on PostgreSQL 9.4.26 and 18.7.
-- Compare CPU consumption, independently of the short-query timing correction.
SET pg_stat_kcache.linux_hz = 1000000000;
SET pg_stat_kcache.track = 'all';
SET pg_stat_statements.track = 'all';

-- Legacy accounting attributes the intervening query's CPU to the cursor.
SET pg_stat_kcache.track_portals = off;
SET pg_stat_kcache.track = 'none';
SELECT pg_stat_kcache_reset();
SET pg_stat_kcache.track = 'all';

BEGIN;
DECLARE c CURSOR FOR
SELECT sum(i::bigint * i) AS cursor_work
FROM generate_series(1, 10000) AS g(i);
FETCH ALL FROM c;

SELECT sum(length(md5(i::text))) AS load_work
FROM generate_series(1, 2000000) AS g(i);
CLOSE c;
COMMIT;

WITH measured AS (
    SELECT k.exec_user_time + k.exec_system_time AS cpu
    FROM pg_stat_kcache() k
    JOIN pg_database d ON d.oid = k.dbid
    WHERE d.datname = current_database()
      AND k.top
)
SELECT count(*) = 2
       AND min(cpu) > 0
       -- The bug charges the heavy SELECT's CPU usage to the short cursor too,
       -- making their CPU values similar; allow a factor of two for variation.
       AND min(cpu) > 0.5 * max(cpu)
       AS reproduces_bug
FROM measured;

-- Per-cursor accounting retains only the cursor's own execution intervals.
SET pg_stat_kcache.track_portals = on;
SET pg_stat_kcache.track = 'none';
SELECT pg_stat_kcache_reset();
SET pg_stat_kcache.track = 'all';

BEGIN;
DECLARE c CURSOR FOR
SELECT sum(i::bigint * i) AS cursor_work
FROM generate_series(1, 10000) AS g(i);
FETCH ALL FROM c;

SELECT sum(length(md5(i::text))) AS load_work
FROM generate_series(1, 2000000) AS g(i);
CLOSE c;
COMMIT;

WITH measured AS (
    SELECT k.exec_user_time + k.exec_system_time AS cpu
    FROM pg_stat_kcache() k
    JOIN pg_database d ON d.oid = k.dbid
    WHERE d.datname = current_database()
      AND k.top
)
SELECT count(*) = 2
       AND min(cpu) > 0
       -- The short cursor should use less than one tenth of the heavy query's CPU time.
       AND min(cpu) < 0.1 * max(cpu)
       AS cursor_cpu_isolated
FROM measured;

RESET pg_stat_kcache.track_portals;
RESET pg_stat_kcache.linux_hz;
RESET pg_stat_kcache.track;
RESET pg_stat_statements.track;
