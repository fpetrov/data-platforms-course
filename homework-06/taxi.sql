SET LOCAL search_path TO team30;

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

CREATE TABLE IF NOT EXISTS team30_taxi (LIKE team30_ext) DISTRIBUTED BY (pickup_at);
TRUNCATE team30_taxi;
INSERT INTO team30_taxi SELECT * FROM team30_ext;
DROP EXTERNAL TABLE team30_ext;
ANALYZE team30_taxi;

DROP TABLE IF EXISTS team30_daily;
CREATE TABLE team30_daily AS
SELECT pickup_day, count(*) AS trips, round(sum(amount_cents)::numeric / 100, 2) AS revenue_usd,
       round(avg(trip_distance), 2) AS avg_distance_mi
FROM team30_taxi
GROUP BY pickup_day
DISTRIBUTED BY (pickup_day);
ANALYZE team30_daily;
