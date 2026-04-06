-- ============================================================
-- analytics.sql
-- NYC Taxi Analytics — Athena / SparkSQL / HiveQL Queries
-- Run these in Amazon Athena against: nyc_taxi_analytics.taxi_trips
-- ============================================================


-- ── Query 1: Peak Demand Hours ─────────────────────────────────────────────
-- Business Question: Which hours have the highest trip volume?
-- Use: Helps optimize driver dispatch and surge pricing

SELECT
    pickup_hour                                     AS hour_of_day,
    COUNT(*)                                        AS total_trips,
    ROUND(AVG(fare_amount), 2)                     AS avg_fare_usd,
    ROUND(AVG(trip_duration_mins), 2)              AS avg_duration_mins,
    ROUND(COUNT(*) * 100.0 / SUM(COUNT(*)) OVER(), 2) AS pct_of_daily_trips
FROM nyc_taxi_analytics.taxi_trips
WHERE year = 2023 AND month = 1
GROUP BY pickup_hour
ORDER BY total_trips DESC;

-- Expected: Rush hours (8-9 AM, 5-7 PM) will top the chart


-- ── Query 2: Revenue by Payment Type ──────────────────────────────────────
-- Business Question: Which payment methods drive the most revenue?
-- Use: Informs partnership strategy with credit card networks

SELECT
    payment_type_label,
    COUNT(*)                             AS total_trips,
    ROUND(SUM(total_amount), 2)         AS total_revenue_usd,
    ROUND(AVG(total_amount), 2)         AS avg_fare_usd,
    ROUND(AVG(tip_amount), 2)           AS avg_tip_usd,
    ROUND(SUM(tip_amount) /
          NULLIF(SUM(fare_amount), 0) * 100, 2) AS tip_rate_pct
FROM nyc_taxi_analytics.taxi_trips
WHERE year = 2023 AND month = 1
GROUP BY payment_type_label
ORDER BY total_revenue_usd DESC;


-- ── Query 3: Weekday vs Weekend Patterns ───────────────────────────────────
-- Business Question: How does trip behaviour differ on weekends?
-- Use: Staffing and pricing strategy

SELECT
    CASE WHEN is_weekend THEN 'Weekend' ELSE 'Weekday' END AS day_type,
    COUNT(*)                                AS total_trips,
    ROUND(AVG(trip_distance), 2)           AS avg_distance_miles,
    ROUND(AVG(fare_amount), 2)             AS avg_fare_usd,
    ROUND(AVG(trip_duration_mins), 2)      AS avg_duration_mins,
    ROUND(AVG(speed_mph), 2)              AS avg_speed_mph,
    ROUND(SUM(total_amount), 2)           AS total_revenue_usd
FROM nyc_taxi_analytics.taxi_trips
WHERE year = 2023 AND month = 1
GROUP BY is_weekend
ORDER BY day_type;


-- ── Query 4: Top 10 Busiest Pickup Zones ───────────────────────────────────
-- Business Question: Where do most trips originate?
-- Use: Driver positioning, infrastructure investment decisions

SELECT
    PULocationID                          AS pickup_zone_id,
    COUNT(*)                              AS total_pickups,
    ROUND(AVG(fare_amount), 2)           AS avg_fare_usd,
    ROUND(AVG(trip_distance), 2)         AS avg_distance_miles,
    ROUND(SUM(total_amount), 2)          AS zone_total_revenue
FROM nyc_taxi_analytics.taxi_trips
WHERE year = 2023 AND month = 1
GROUP BY PULocationID
ORDER BY total_pickups DESC
LIMIT 10;


-- ── Query 5: Hourly Revenue Trend (Time Series) ────────────────────────────
-- Business Question: What is the revenue pattern across hours and days?
-- Use: Dynamic pricing model input, executive KPI dashboard

SELECT
    pickup_date,
    pickup_hour,
    COUNT(*)                              AS trip_count,
    ROUND(SUM(total_amount), 2)          AS hourly_revenue,
    ROUND(AVG(fare_amount), 2)           AS avg_fare,
    ROUND(AVG(trip_distance), 2)         AS avg_distance,
    -- 7-day rolling average using window function
    ROUND(AVG(SUM(total_amount)) OVER (
        ORDER BY pickup_date, pickup_hour
        ROWS BETWEEN 167 PRECEDING AND CURRENT ROW   -- 7 days * 24 hours
    ), 2)                                            AS rolling_7d_avg_revenue
FROM nyc_taxi_analytics.taxi_trips
WHERE year = 2023 AND month = 1
GROUP BY pickup_date, pickup_hour
ORDER BY pickup_date, pickup_hour;


-- ── Query 6: Data Quality Check ────────────────────────────────────────────
-- Validates pipeline output for anomalies

SELECT
    COUNT(*)                                           AS total_records,
    SUM(CASE WHEN fare_amount <= 0     THEN 1 ELSE 0 END) AS invalid_fares,
    SUM(CASE WHEN trip_distance <= 0   THEN 1 ELSE 0 END) AS invalid_distances,
    SUM(CASE WHEN speed_mph > 100      THEN 1 ELSE 0 END) AS unrealistic_speeds,
    SUM(CASE WHEN trip_duration_mins <= 0 THEN 1 ELSE 0 END) AS invalid_durations,
    ROUND(MIN(fare_amount), 2)   AS min_fare,
    ROUND(MAX(fare_amount), 2)   AS max_fare,
    ROUND(MIN(trip_distance), 2) AS min_distance,
    ROUND(MAX(trip_distance), 2) AS max_distance
FROM nyc_taxi_analytics.taxi_trips
WHERE year = 2023 AND month = 1;


-- ── Query 7: Fare Efficiency by Trip Distance Bucket ───────────────────────
-- Business Question: Are short or long trips more profitable per mile?
-- Use: Pricing optimization

SELECT
    CASE
        WHEN trip_distance < 1   THEN '< 1 mile'
        WHEN trip_distance < 3   THEN '1-3 miles'
        WHEN trip_distance < 5   THEN '3-5 miles'
        WHEN trip_distance < 10  THEN '5-10 miles'
        ELSE '10+ miles'
    END                                     AS distance_bucket,
    COUNT(*)                                AS trip_count,
    ROUND(AVG(fare_amount), 2)             AS avg_fare_usd,
    ROUND(AVG(fare_per_mile), 2)           AS avg_fare_per_mile,
    ROUND(AVG(trip_duration_mins), 2)      AS avg_duration_mins,
    ROUND(AVG(tip_amount), 2)              AS avg_tip_usd
FROM nyc_taxi_analytics.taxi_trips
WHERE year = 2023 AND month = 1
GROUP BY 1
ORDER BY avg_fare_per_mile DESC;
