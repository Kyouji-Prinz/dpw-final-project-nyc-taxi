"""Unit tests for ingestion, transformation, and DuckDB Star Schema modeling."""

import pandas as pd

from src.ingestion.ingest_nyc_taxi import ingest_nyc_taxi_data
from src.modeling.build_warehouse import build_star_schema
from src.transformation.transform_trips import (
    compute_cleaning_impact,
    transform_dataframe,
)


def _sample_valid_df() -> pd.DataFrame:
    return pd.DataFrame(
        [
            {
                "VendorID": 1,
                "tpep_pickup_datetime": "2024-01-10 08:00:00",
                "tpep_dropoff_datetime": "2024-01-10 08:15:00",
                "passenger_count": 2.0,
                "trip_distance": 3.0,
                "RatecodeID": 1.0,
                "PULocationID": 161,
                "DOLocationID": 236,
                "payment_type": 1,
                "fare_amount": 16.0,
                "tip_amount": 3.2,
                "total_amount": 22.5,
            },
            # Exact duplicate of row 0 to test deduplication
            {
                "VendorID": 1,
                "tpep_pickup_datetime": "2024-01-10 08:00:00",
                "tpep_dropoff_datetime": "2024-01-10 08:15:00",
                "passenger_count": 2.0,
                "trip_distance": 3.0,
                "RatecodeID": 1.0,
                "PULocationID": 161,
                "DOLocationID": 236,
                "payment_type": 1,
                "fare_amount": 16.0,
                "tip_amount": 3.2,
                "total_amount": 22.5,
            },
            # Physically impossible speed (>80 mph: 50 miles in 10 minutes = 300 mph)
            {
                "VendorID": 2,
                "tpep_pickup_datetime": "2024-01-10 18:00:00",
                "tpep_dropoff_datetime": "2024-01-10 18:10:00",
                "passenger_count": 1.0,
                "trip_distance": 50.0,
                "RatecodeID": 1.0,
                "PULocationID": 132,
                "DOLocationID": 161,
                "payment_type": 2,
                "fare_amount": 70.0,
                "tip_amount": 0.0,
                "total_amount": 75.0,
            },
        ]
    )


def test_ingestion_idempotency(tmp_path):
    src_trips = tmp_path / "src_trips.parquet"
    src_zones = tmp_path / "zones.csv"
    raw_trips = tmp_path / "raw_trips.parquet"
    raw_zones = tmp_path / "raw_zones.csv"
    watermark = tmp_path / "watermark.json"

    _sample_valid_df().to_parquet(src_trips, index=False)
    src_zones.write_text(
        "LocationID,Borough,Zone,service_zone\n"
        "161,Manhattan,Midtown Center,Yellow Zone\n"
        "236,Manhattan,Upper East Side North,Yellow Zone\n",
        encoding="utf-8",
    )

    first = ingest_nyc_taxi_data(
        source_trips=src_trips,
        source_zones=src_zones,
        raw_trips=raw_trips,
        raw_zones=raw_zones,
        watermark_path=watermark,
    )
    assert first["status"] == "ingested"
    assert first["rows_ingested"] == 3

    second = ingest_nyc_taxi_data(
        source_trips=src_trips,
        source_zones=src_zones,
        raw_trips=raw_trips,
        raw_zones=raw_zones,
        watermark_path=watermark,
    )
    assert second["status"] == "skipped_idempotent"
    assert second["rows_ingested"] == 3


def test_transformation_dedup_and_features():
    raw_df = _sample_valid_df()
    clean_df, stats = transform_dataframe(raw_df)

    assert stats["duplicates_removed"] == 1
    assert stats["speed_outliers_removed"] == 1
    assert stats["final_transformed_rows"] == 1

    row = clean_df.iloc[0]
    assert row["trip_duration_minutes"] == 15.0
    assert row["speed_mph"] == 12.0
    assert row["pickup_hour"] == 8
    assert row["is_rush_hour"] == 1
    assert row["tip_percentage"] == 20.0

    impact = compute_cleaning_impact(raw_df, clean_df)
    assert impact["raw_row_count"] == 3
    assert impact["clean_row_count"] == 1


def test_build_star_schema_duckdb(tmp_path):
    clean_df, _ = transform_dataframe(_sample_valid_df())
    transformed_file = tmp_path / "transformed.parquet"
    zones_file = tmp_path / "zones.csv"
    db_file = tmp_path / "test_warehouse.duckdb"

    clean_df.to_parquet(transformed_file, index=False)
    zones_file.write_text(
        "LocationID,Borough,Zone,service_zone\n"
        "161,Manhattan,Midtown Center,Yellow Zone\n"
        "236,Manhattan,Upper East Side North,Yellow Zone\n",
        encoding="utf-8",
    )

    res = build_star_schema(
        transformed_trips=transformed_file,
        zones_csv=zones_file,
        db_path=db_file,
    )
    assert res["table_row_counts"]["fact_trips"] == 1
    assert res["table_row_counts"]["dim_location"] == 2
    assert res["table_row_counts"]["dim_date"] == 1
    assert res["table_row_counts"]["dim_payment_type"] == 6
    assert res["table_row_counts"]["dim_rate_code"] == 7
