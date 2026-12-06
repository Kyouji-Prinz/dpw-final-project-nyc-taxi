"""Build DuckDB Star Schema analytical warehouse idempotently."""

import json
import logging
from pathlib import Path

import duckdb

from src.config import (
    RAW_ZONES_FILE,
    SQL_DIR,
    TRANSFORMED_TRIPS_FILE,
    WAREHOUSE_DB_FILE,
    ensure_runtime_dirs,
)

logger = logging.getLogger(__name__)


def build_star_schema(
    transformed_trips: Path = TRANSFORMED_TRIPS_FILE,
    zones_csv: Path = RAW_ZONES_FILE,
    db_path: Path = WAREHOUSE_DB_FILE,
) -> dict:
    """Load transformed Parquet & zone lookup CSV into DuckDB Star Schema."""
    ensure_runtime_dirs()
    if not transformed_trips.exists():
        raise FileNotFoundError(f"Transformed trips not found: {transformed_trips}")
    if not zones_csv.exists():
        raise FileNotFoundError(f"Zones CSV not found: {zones_csv}")

    trips_posix = transformed_trips.as_posix()
    zones_posix = zones_csv.as_posix()

    db_path.parent.mkdir(parents=True, exist_ok=True)
    con = duckdb.connect(str(db_path))
    try:
        # 1. Dimension: Location (official NYC TLC taxi_zone_lookup.csv)
        con.execute(
            f"""
            CREATE OR REPLACE TABLE dim_location AS
            SELECT
                CAST(LocationID AS INTEGER) AS location_id,
                COALESCE(Borough, 'Unknown') AS borough,
                COALESCE(Zone, 'Unknown') AS zone_name,
                COALESCE(service_zone, 'Unknown') AS service_zone
            FROM read_csv_auto('{zones_posix}', header=True)
            """
        )

        # 2. Dimension: Date
        con.execute(
            f"""
            CREATE OR REPLACE TABLE dim_date AS
            SELECT DISTINCT
                CAST(STRFTIME(tpep_pickup_datetime, '%Y%m%d') AS INTEGER) AS date_key,
                CAST(tpep_pickup_datetime AS DATE) AS full_date,
                EXTRACT(YEAR FROM tpep_pickup_datetime)::INTEGER AS year,
                EXTRACT(MONTH FROM tpep_pickup_datetime)::INTEGER AS month,
                EXTRACT(DAY FROM tpep_pickup_datetime)::INTEGER AS day,
                DAYNAME(tpep_pickup_datetime) AS day_name,
                CASE
                    WHEN DAYOFWEEK(tpep_pickup_datetime) IN (0, 6) THEN 1
                    ELSE 0
                END AS is_weekend
            FROM read_parquet('{trips_posix}')
            ORDER BY date_key
            """
        )

        # 3. Fact Table: fact_trips
        con.execute(
            f"""
            CREATE OR REPLACE TABLE fact_trips AS
            SELECT
                CAST(trip_id AS BIGINT) AS trip_id,
                CAST(VendorID AS INTEGER) AS vendor_id,
                CAST(STRFTIME(tpep_pickup_datetime, '%Y%m%d') AS INTEGER) AS date_key,
                tpep_pickup_datetime AS pickup_datetime,
                tpep_dropoff_datetime AS dropoff_datetime,
                CAST(PULocationID AS INTEGER) AS pu_location_id,
                CAST(DOLocationID AS INTEGER) AS do_location_id,
                CAST(payment_type AS INTEGER) AS payment_type_id,
                CAST(RatecodeID AS INTEGER) AS rate_code_id,
                CAST(pickup_hour AS INTEGER) AS pickup_hour,
                CAST(pickup_dayofweek AS INTEGER) AS pickup_dayofweek,
                CAST(is_weekend AS INTEGER) AS is_weekend,
                CAST(is_rush_hour AS INTEGER) AS is_rush_hour,
                CAST(passenger_count AS INTEGER) AS passenger_count,
                CAST(trip_distance AS DOUBLE) AS trip_distance,
                CAST(trip_duration_minutes AS DOUBLE) AS trip_duration_minutes,
                CAST(speed_mph AS DOUBLE) AS speed_mph,
                CAST(fare_amount AS DOUBLE) AS fare_amount,
                CAST(tip_amount AS DOUBLE) AS tip_amount,
                CAST(tip_percentage AS DOUBLE) AS tip_percentage,
                CAST(total_amount AS DOUBLE) AS total_amount
            FROM read_parquet('{trips_posix}')
            """
        )

        # 4. Static dimensions & analytical view from SQL file
        schema_sql = (SQL_DIR / "star_schema.sql").read_text(encoding="utf-8")
        con.execute(schema_sql)

        counts = {}
        for table in [
            "fact_trips",
            "dim_date",
            "dim_location",
            "dim_payment_type",
            "dim_rate_code",
        ]:
            counts[table] = int(
                con.execute(f"SELECT COUNT(*) FROM {table}").fetchone()[0]
            )
    finally:
        con.close()

    summary = {"database_path": str(db_path), "table_row_counts": counts}
    logger.info("DuckDB Star Schema built: %s", json.dumps(counts))
    return summary


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    print(json.dumps(build_star_schema(), indent=2))
