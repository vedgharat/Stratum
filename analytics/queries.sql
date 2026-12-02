-- ==============================================================================
-- Stratum Distributed Lakehouse — Sample Analytical & Governance SQL (Trino)
-- ==============================================================================

-- 1. Cross-schema Medallion reconciliation (Bronze -> Silver -> Gold)
SELECT
    (SELECT COUNT(*) FROM nessie.bronze.taxi_trips_raw) AS bronze_rows,
    (SELECT COUNT(*) FROM nessie.silver.taxi_trips_clean) AS silver_rows,
    (SELECT COUNT(*) FROM nessie.gold.fact_trips) AS gold_fact_rows,
    (SELECT COUNT(*) FROM nessie.quarantine.records) AS quarantined_rows;

-- 2. Revenue & tip analysis by payment method (Gold)
SELECT
    payment_method_name,
    SUM(trip_count) AS total_trips,
    ROUND(SUM(total_revenue), 2) AS total_revenue_usd,
    ROUND(AVG(avg_fare), 2) AS avg_fare_usd,
    ROUND(AVG(avg_tip_pct), 2) AS avg_tip_pct
FROM nessie.gold.agg_daily_revenue
GROUP BY payment_method_name
ORDER BY total_revenue_usd DESC;

-- 3. Top 10 pickup zones by revenue with window ranking (Star Schema join)
SELECT
    z.borough,
    z.zone,
    COUNT(*) AS trips,
    ROUND(SUM(f.total_amount), 2) AS revenue_usd,
    RANK() OVER (ORDER BY SUM(f.total_amount) DESC) AS revenue_rank
FROM nessie.gold.fact_trips f
JOIN nessie.gold.dim_zone z ON f.pu_location_id = z.location_id
GROUP BY z.borough, z.zone
ORDER BY revenue_rank
LIMIT 10;

-- 4. Airport trip analysis (JFK, LaGuardia, Newark)
SELECT
    airport_zone,
    direction,
    SUM(trip_count) AS trips,
    ROUND(SUM(total_revenue), 2) AS total_revenue,
    ROUND(AVG(avg_fare), 2) AS avg_fare,
    ROUND(AVG(avg_duration_minutes), 2) AS avg_duration_min
FROM nessie.gold.agg_airport_metrics
GROUP BY airport_zone, direction
ORDER BY total_revenue DESC;

-- 5. Weather and demand correlation
SELECT
    weather_condition,
    temp_bucket,
    SUM(total_trips) AS trips,
    ROUND(AVG(avg_trips_per_hour), 2) AS avg_hourly_trips,
    ROUND(AVG(avg_speed_mph), 2) AS avg_speed_mph,
    ROUND(AVG(avg_tip_pct), 2) AS avg_tip_pct
FROM nessie.gold.agg_weather_demand_correlation
GROUP BY weather_condition, temp_bucket
ORDER BY trips DESC;

-- 6. Hourly demand rolling 3-hour moving average (Window Function)
SELECT
    pickup_hour,
    SUM(trip_count) AS hourly_trips,
    ROUND(
        AVG(SUM(trip_count)) OVER (
            ORDER BY pickup_hour
            ROWS BETWEEN 2 PRECEDING AND CURRENT ROW
        ), 2
    ) AS rolling_3h_avg_trips
FROM nessie.gold.agg_hourly_demand
GROUP BY pickup_hour
ORDER BY pickup_hour DESC
LIMIT 24;
