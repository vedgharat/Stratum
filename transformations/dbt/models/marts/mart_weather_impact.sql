{{
  config(materialized='table')
}}

SELECT
    trip_date,
    weather_condition,
    CASE
        WHEN temperature_c IS NULL THEN 'Unknown'
        WHEN temperature_c < 0 THEN 'Below 0C'
        WHEN temperature_c < 10 THEN '0-10C'
        WHEN temperature_c < 20 THEN '10-20C'
        ELSE '20C+'
    END AS temp_bucket,
    COUNT(*) AS trip_count,
    ROUND(SUM(total_amount), 2) AS total_revenue,
    ROUND(AVG(fare_amount), 2) AS avg_fare,
    ROUND(AVG(avg_speed_mph), 2) AS avg_speed_mph,
    ROUND(AVG(tip_pct), 2) AS avg_tip_pct
FROM {{ source('silver', 'taxi_trips_clean') }}
GROUP BY 1, 2, 3
