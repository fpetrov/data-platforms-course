SELECT
    trips.pickup_day,
    EXTRACT(HOUR FROM trips.pickup_at)::integer AS pickup_hour,
    COALESCE(NULLIF(TRIM(zones.zone), ''), 'Unknown') AS zone,
    COALESCE(NULLIF(TRIM(zones.borough), ''), 'Unknown') AS borough,
    trips.vendor_id,
    trips.amount_cents / 100.0 AS amount_usd,
    trips.trip_distance
FROM team30.team30_taxi AS trips
LEFT JOIN public.taxi_zones AS zones
    ON zones.location_id = trips.pickup_zone_id
