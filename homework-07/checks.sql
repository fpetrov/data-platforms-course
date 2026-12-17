\set ON_ERROR_STOP on
BEGIN READ ONLY;

\echo 'Trip totals and distribution key'
SELECT count(*) AS trips,
       count(DISTINCT pickup_at) AS unique_pickup_times,
       round(sum(amount_cents)::numeric / 100, 2) AS total_usd,
       round(avg(amount_cents) / 100, 2) AS avg_usd
FROM team30.team30_taxi;

SELECT pg_get_table_distributedby('team30.team30_taxi'::regclass) AS taxi_distribution,
       pg_get_table_distributedby('team30.team30_daily'::regclass) AS daily_distribution;

SELECT gp_segment_id AS segment, count(*) AS trips
FROM team30.team30_taxi
GROUP BY gp_segment_id
ORDER BY segment;

\echo 'Table sizes in bytes, including indexes and auxiliary storage'
SELECT pg_total_relation_size('team30.team30_taxi'::regclass) AS taxi_bytes,
       pg_total_relation_size('team30.team30_daily'::regclass) AS daily_bytes;

\echo 'Taxi zones joined without changing the trip count'
SELECT count(*) AS dataset_rows,
       count(z.location_id) AS matched_zones,
       count(*) FILTER (WHERE z.location_id IS NULL) AS unmatched_zones
FROM team30.team30_taxi AS t
LEFT JOIN public.taxi_zones AS z ON z.location_id = t.pickup_zone_id;

\echo 'Daily totals from the taxi dataset'
SELECT pickup_day, count(*) AS trips, round(sum(amount_cents)::numeric / 100, 2) AS revenue_usd
FROM team30.team30_taxi
GROUP BY pickup_day
ORDER BY pickup_day;

\echo 'Peak pickup hours'
SELECT extract(hour FROM pickup_at)::integer AS pickup_hour, count(*) AS trips
FROM team30.team30_taxi
GROUP BY 1
ORDER BY trips DESC, pickup_hour
LIMIT 3;

\echo 'Top pickup zones'
SELECT coalesce(nullif(btrim(z.zone), ''), 'Unknown') AS zone, count(*) AS trips
FROM team30.team30_taxi AS t
LEFT JOIN public.taxi_zones AS z ON z.location_id = t.pickup_zone_id
GROUP BY 1
ORDER BY trips DESC, zone
LIMIT 10;

\echo 'Revenue by borough'
SELECT coalesce(nullif(btrim(z.borough), ''), 'Unknown') AS borough,
       round(sum(t.amount_cents)::numeric / 100, 2) AS revenue_usd
FROM team30.team30_taxi AS t
LEFT JOIN public.taxi_zones AS z ON z.location_id = t.pickup_zone_id
GROUP BY 1
ORDER BY revenue_usd DESC, borough;

\echo 'Compare the dashboard source with the daily table from homework 06'
WITH expected AS (
    SELECT pickup_day, count(*) AS trips, round(sum(amount_cents)::numeric / 100, 2) AS revenue_usd
    FROM team30.team30_taxi
    GROUP BY pickup_day
)
SELECT NOT EXISTS (
    SELECT 1
    FROM expected AS e
    FULL JOIN team30.team30_daily AS d ON e.pickup_day = d.pickup_day
    WHERE e.trips IS DISTINCT FROM d.trips
       OR e.revenue_usd IS DISTINCT FROM d.revenue_usd
) AS daily_totals_match;

ROLLBACK;
