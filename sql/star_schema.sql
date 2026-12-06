-- =====================================================================
-- NYC Yellow Taxi Analytical Warehouse — Star Schema (DuckDB)
-- =====================================================================
-- Fact Table:
--   fact_trips (grain: 1 row = 1 validated & cleaned taxi trip)
-- Dimension Tables:
--   dim_date
--   dim_location (from official NYC TLC taxi_zone_lookup.csv)
--   dim_payment_type
--   dim_rate_code
-- Analytical View:
--   vw_trip_analytics
-- =====================================================================

CREATE OR REPLACE TABLE dim_payment_type AS
SELECT * FROM (
    VALUES
        (1, 'Credit card'),
        (2, 'Cash'),
        (3, 'No charge'),
        (4, 'Dispute'),
        (5, 'Unknown'),
        (6, 'Voided trip')
) AS t(payment_type_id, payment_type_name);

CREATE OR REPLACE TABLE dim_rate_code AS
SELECT * FROM (
    VALUES
        (1, 'Standard rate'),
        (2, 'JFK'),
        (3, 'Newark'),
        (4, 'Nassau or Westchester'),
        (5, 'Negotiated fare'),
        (6, 'Group ride'),
        (99, 'Unknown')
) AS t(rate_code_id, rate_code_name);

CREATE OR REPLACE VIEW vw_trip_analytics AS
SELECT
    f.trip_id,
    f.pickup_datetime,
    f.dropoff_datetime,
    d.date_key,
    d.day_name,
    d.is_weekend,
    f.pickup_hour,
    f.is_rush_hour,
    f.passenger_count,
    f.trip_distance,
    f.trip_duration_minutes,
    f.speed_mph,
    f.fare_amount,
    f.tip_amount,
    f.tip_percentage,
    f.total_amount,
    f.pu_location_id,
    pu.borough AS pickup_borough,
    pu.zone_name AS pickup_zone,
    f.do_location_id,
    do_loc.borough AS dropoff_borough,
    do_loc.zone_name AS dropoff_zone,
    p.payment_type_name,
    f.rate_code_id,
    r.rate_code_name
FROM fact_trips f
LEFT JOIN dim_date d ON f.date_key = d.date_key
LEFT JOIN dim_location pu ON f.pu_location_id = pu.location_id
LEFT JOIN dim_location do_loc ON f.do_location_id = do_loc.location_id
LEFT JOIN dim_payment_type p ON f.payment_type_id = p.payment_type_id
LEFT JOIN dim_rate_code r ON f.rate_code_id = r.rate_code_id;
