"""Automated Data Quality & Data Contract tests."""

import pandas as pd
import pytest

from src.validation.data_contract import validate_dataframe


def test_missing_required_columns_raises():
    bad_df = pd.DataFrame([{"VendorID": 1, "fare_amount": 10.0}])
    with pytest.raises(ValueError, match="missing columns"):
        validate_dataframe(bad_df)


def test_data_contract_separates_valid_and_quarantine():
    df = pd.DataFrame(
        [
            # Valid row
            {
                "VendorID": 1,
                "tpep_pickup_datetime": "2024-01-15 09:00:00",
                "tpep_dropoff_datetime": "2024-01-15 09:20:00",
                "passenger_count": 1,
                "trip_distance": 4.2,
                "RatecodeID": 1,
                "PULocationID": 161,
                "DOLocationID": 236,
                "payment_type": 1,
                "fare_amount": 20.0,
                "tip_amount": 4.0,
                "total_amount": 27.5,
            },
            # Invalid: distance = 0 and negative fare
            {
                "VendorID": 2,
                "tpep_pickup_datetime": "2024-01-15 10:00:00",
                "tpep_dropoff_datetime": "2024-01-15 10:10:00",
                "passenger_count": 1,
                "trip_distance": 0.0,
                "RatecodeID": 1,
                "PULocationID": 161,
                "DOLocationID": 236,
                "payment_type": 2,
                "fare_amount": -10.0,
                "tip_amount": 0.0,
                "total_amount": -10.0,
            },
            # Invalid: dropoff before pickup and passenger_count = 0
            {
                "VendorID": 2,
                "tpep_pickup_datetime": "2024-01-15 11:20:00",
                "tpep_dropoff_datetime": "2024-01-15 11:00:00",
                "passenger_count": 0,
                "trip_distance": 2.5,
                "RatecodeID": 1,
                "PULocationID": 161,
                "DOLocationID": 236,
                "payment_type": 1,
                "fare_amount": 12.0,
                "tip_amount": 2.0,
                "total_amount": 16.0,
            },
        ]
    )

    valid_df, rejected_df, metrics = validate_dataframe(df)

    assert len(valid_df) == 1
    assert len(rejected_df) == 2
    assert metrics["pass_rate_pct"] == 33.33
    assert "reject_reason" in rejected_df.columns
    assert "invalid_trip_distance" in rejected_df.iloc[0]["reject_reason"]
    assert "invalid_fare_amount" in rejected_df.iloc[0]["reject_reason"]
    assert "invalid_duration" in rejected_df.iloc[1]["reject_reason"]
    assert "invalid_passenger_count" in rejected_df.iloc[1]["reject_reason"]
