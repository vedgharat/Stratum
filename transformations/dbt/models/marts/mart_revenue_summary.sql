{{
  config(materialized='table')
}}

SELECT
    trip_date,
    payment_method_name,
    is_airport_trip,
    COUNT(*) AS trip_count,
    SUM(passenger_count) AS total_passengers,
    ROUND(SUM(fare_amount), 2) AS total_fare_amount,
    ROUND(SUM(tip_amount), 2) AS total_tip_amount,
    ROUND(SUM(tolls_amount), 2) AS total_tolls_amount,
    ROUND(SUM(total_amount), 2) AS total_revenue,
    ROUND(AVG(fare_amount), 2) AS avg_fare,
    ROUND(AVG(tip_pct), 2) AS avg_tip_pct
FROM {{ source('silver', 'taxi_trips_clean') }}
GROUP BY trip_date, payment_method_name, is_airport_trip
