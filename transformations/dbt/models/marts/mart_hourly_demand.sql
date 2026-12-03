{{
  config(
    materialized='incremental',
    unique_key=['pickup_hour', 'pu_location_id'],
    incremental_strategy='merge',
    views_enabled=false
  )
}}

WITH silver AS (
    SELECT * FROM {{ source('silver', 'taxi_trips_clean') }}
)
{% if is_incremental() %}
, changed_hours AS (
    SELECT DISTINCT pickup_hour, pu_location_id
    FROM silver
    WHERE silver_processed_at >= (
        SELECT COALESCE(MAX(source_processed_at), TIMESTAMP '1970-01-01 00:00:00 UTC')
        FROM {{ this }}
    )
)
{% endif %}
SELECT
    s.pickup_hour,
    s.trip_date,
    s.pu_location_id,
    MAX(s.pu_borough) AS pu_borough,
    MAX(s.pu_zone) AS pu_zone,
    MAX(s.weather_condition) AS weather_condition,
    COUNT(*) AS trip_count,
    ROUND(SUM(s.total_amount), 2) AS total_revenue,
    ROUND(AVG(s.fare_amount), 2) AS avg_fare,
    ROUND(AVG(s.trip_distance_miles), 2) AS avg_distance_miles,
    ROUND(AVG(s.trip_duration_minutes), 2) AS avg_duration_minutes,
    ROUND(AVG(s.tip_pct), 2) AS avg_tip_pct,
    MAX(s.silver_processed_at) AS source_processed_at,
    CURRENT_TIMESTAMP(6) AS dbt_updated_at
FROM silver s
{% if is_incremental() %}
JOIN changed_hours h ON s.pickup_hour = h.pickup_hour AND s.pu_location_id = h.pu_location_id
{% endif %}
GROUP BY s.pickup_hour, s.trip_date, s.pu_location_id
