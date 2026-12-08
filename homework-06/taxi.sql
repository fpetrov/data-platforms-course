SET LOCAL search_path TO team30;
SELECT current_user, current_database();

CREATE EXTERNAL TABLE team30_ext (
    pickup_day date,
    pickup_zone_id integer,
    passenger_count numeric,
    trip_distance numeric,
    amount_cents integer,
    vendor_id integer,
    pickup_at timestamp,
    dropoff_at timestamp
) LOCATION (:'uri') FORMAT 'CSV' (HEADER);

SELECT count(*) AS ext_rows FROM team30_ext \gset
CREATE TABLE IF NOT EXISTS team30_taxi (LIKE team30_ext) DISTRIBUTED BY (pickup_at);
TRUNCATE team30_taxi;
INSERT INTO team30_taxi SELECT * FROM team30_ext;
DROP EXTERNAL TABLE team30_ext;
ANALYZE team30_taxi;

SELECT count(*) AS stored_rows,
       count(*) FILTER (WHERE gp_segment_id = 0) AS seg0,
       count(*) FILTER (WHERE gp_segment_id = 1) AS seg1
FROM team30_taxi \gset
\echo Строк в CSV / внешней / внутренней таблице: :csv_rows / :ext_rows / :stored_rows
\echo Строк на сегментах 0 / 1: :seg0 / :seg1

SELECT :csv_rows <> :ext_rows OR :ext_rows <> :stored_rows
       OR :seg0 + :seg1 <> :stored_rows OR least(:seg0, :seg1) = 0
       OR greatest(:seg0, :seg1) > 2 * least(:seg0, :seg1) AS bad_load \gset
\if :bad_load
    DO $$ BEGIN RAISE EXCEPTION 'Проверьте число строк и распределение по сегментам'; END $$;
\endif

SELECT vendor_id, count(*) AS trips, round(avg(amount_cents) / 100, 2) AS avg_usd
FROM team30_taxi
GROUP BY vendor_id
ORDER BY vendor_id;

SELECT z.zone, count(*) AS trips
FROM team30_taxi AS t
JOIN public.taxi_zones AS z ON z.location_id = t.pickup_zone_id
GROUP BY z.location_id, z.zone
ORDER BY trips DESC, z.location_id
LIMIT 3;

DROP TABLE IF EXISTS team30_daily;
CREATE TABLE team30_daily AS
SELECT pickup_day, count(*) AS trips, round(sum(amount_cents)::numeric / 100, 2) AS revenue_usd,
       round(avg(trip_distance), 2) AS avg_distance_mi
FROM team30_taxi
GROUP BY pickup_day
DISTRIBUTED BY (pickup_day);
ANALYZE team30_daily;

SELECT * FROM team30_daily ORDER BY pickup_day;
SELECT pg_total_relation_size('team30_taxi') AS taxi_bytes,
       pg_total_relation_size('team30_daily') AS daily_bytes;
