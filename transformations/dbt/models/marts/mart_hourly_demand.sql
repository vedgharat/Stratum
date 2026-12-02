{{
  config(
    materialized='incremental',
    unique_key=['pickup_hour', 'pu_location_id'],
    incremental_strategy='merge'
  )
}}

SELECT
    pickup_hour,
    trip_date,
    pu_location_id,
    MAX(pu_borough) AS pu_borough,
    MAX(pu_zone) AS pu_zone,
    MAX(weather_condition) AS weather_condition,
    COUNT(*) AS trip_count,
    ROUND(SUM(total_amount), 2) AS total_revenue,
    ROUND(AVG(fare_amount), 2) AS avg_fare,
    ROUND(AVG(trip_distance_miles), 2) AS avg_distance_miles,
    ROUND(AVG(trip_duration_minutes), 2) AS avg_duration_minutes,
    ROUND(AVG(tip_pct), 2) AS avg_tip_pct,
    CURRENT_TIMESTAMP AS dbt_updated_at
FROM {{ source('silver', 'taxi_trips_clean') }}
{% if is_incremental() %}
WHERE pickup_hour >= (SELECT COALESCE(MAX(pickup_hour), TIMESTAMP '1970-01-01 00:00:00') - INTERVAL '2' HOUR FROM {{ this }})
{% endif %}
GROUP BY pickup_hour, trip_date, pu_location_id
