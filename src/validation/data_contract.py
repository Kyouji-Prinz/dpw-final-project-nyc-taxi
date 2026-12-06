"""Explicit Data Contract validation & quarantine for NYC Yellow Taxi trips."""

import json
import logging
from datetime import datetime, timezone
from pathlib import Path
from typing import Tuple

import pandas as pd

from src.config import (
    DQ_REPORT_FILE,
    RAW_TRIPS_FILE,
    REJECTED_TRIPS_FILE,
    VALID_TRIPS_FILE,
    ensure_runtime_dirs,
)

logger = logging.getLogger(__name__)

# Explicit Data Contract Specification
REQUIRED_COLUMNS = [
    "VendorID",
    "tpep_pickup_datetime",
    "tpep_dropoff_datetime",
    "passenger_count",
    "trip_distance",
    "RatecodeID",
    "PULocationID",
    "DOLocationID",
    "payment_type",
    "fare_amount",
    "tip_amount",
    "total_amount",
]

CONTRACT_RULES = {
    "min_passenger_count": 1,
    "max_passenger_count": 6,
    "min_trip_distance_miles": 0.1,
    "max_trip_distance_miles": 100.0,
    "min_fare_amount_usd": 2.5,
    "max_fare_amount_usd": 500.0,
    "min_total_amount_usd": 2.5,
    "max_total_amount_usd": 1000.0,
    "min_duration_minutes": 1.0,
    "max_duration_minutes": 180.0,
    "min_location_id": 1,
    "max_location_id": 265,
}


def validate_dataframe(df: pd.DataFrame) -> Tuple[pd.DataFrame, pd.DataFrame, dict]:
    """Validate a trips DataFrame against the explicit Data Contract.

    Returns (valid_df, rejected_df_with_reason, quality_metrics_dict).
    """
    missing_cols = [c for c in REQUIRED_COLUMNS if c not in df.columns]
    if missing_cols:
        raise ValueError(f"Data Contract violation — missing columns: {missing_cols}")

    work = df.copy()
    pickup = pd.to_datetime(work["tpep_pickup_datetime"], errors="coerce")
    dropoff = pd.to_datetime(work["tpep_dropoff_datetime"], errors="coerce")
    duration_min = (dropoff - pickup).dt.total_seconds() / 60.0

    # Boolean masks for each contract rule (True = violation)
    violations = {
        "null_timestamp": pickup.isna() | dropoff.isna(),
        "invalid_duration": (
            duration_min.isna()
            | (duration_min < CONTRACT_RULES["min_duration_minutes"])
            | (duration_min > CONTRACT_RULES["max_duration_minutes"])
        ),
        "invalid_passenger_count": (
            work["passenger_count"].isna()
            | (work["passenger_count"] < CONTRACT_RULES["min_passenger_count"])
            | (work["passenger_count"] > CONTRACT_RULES["max_passenger_count"])
        ),
        "invalid_trip_distance": (
            work["trip_distance"].isna()
            | (work["trip_distance"] < CONTRACT_RULES["min_trip_distance_miles"])
            | (work["trip_distance"] > CONTRACT_RULES["max_trip_distance_miles"])
        ),
        "invalid_fare_amount": (
            work["fare_amount"].isna()
            | (work["fare_amount"] < CONTRACT_RULES["min_fare_amount_usd"])
            | (work["fare_amount"] > CONTRACT_RULES["max_fare_amount_usd"])
        ),
        "invalid_total_amount": (
            work["total_amount"].isna()
            | (work["total_amount"] < CONTRACT_RULES["min_total_amount_usd"])
            | (work["total_amount"] > CONTRACT_RULES["max_total_amount_usd"])
        ),
        "invalid_location_id": (
            work["PULocationID"].isna()
            | work["DOLocationID"].isna()
            | (work["PULocationID"] < CONTRACT_RULES["min_location_id"])
            | (work["PULocationID"] > CONTRACT_RULES["max_location_id"])
            | (work["DOLocationID"] < CONTRACT_RULES["min_location_id"])
            | (work["DOLocationID"] > CONTRACT_RULES["max_location_id"])
        ),
    }

    reasons = pd.Series([""] * len(work), index=work.index)
    rule_counts = {}
    for rule_name, mask in violations.items():
        count = int(mask.sum())
        rule_counts[rule_name] = count
        reasons = reasons.where(~mask, reasons + rule_name + ";")

    reasons = reasons.str.rstrip(";")
    is_rejected = reasons != ""

    valid_df = work.loc[~is_rejected].copy()
    rejected_df = work.loc[is_rejected].copy()
    rejected_df["reject_reason"] = reasons.loc[is_rejected]

    total_rows = len(work)
    valid_rows = len(valid_df)
    rejected_rows = len(rejected_df)
    pass_rate = round((valid_rows / total_rows * 100.0), 2) if total_rows else 0.0

    metrics = {
        "validated_at_utc": datetime.now(timezone.utc).isoformat(),
        "total_rows": total_rows,
        "valid_rows": valid_rows,
        "rejected_rows": rejected_rows,
        "pass_rate_pct": pass_rate,
        "violation_counts": rule_counts,
        "contract_rules": CONTRACT_RULES,
    }
    return valid_df, rejected_df, metrics


def run_validation(
    raw_trips: Path = RAW_TRIPS_FILE,
    valid_out: Path = VALID_TRIPS_FILE,
    rejected_out: Path = REJECTED_TRIPS_FILE,
    report_out: Path = DQ_REPORT_FILE,
) -> dict:
    """Execute Data Contract validation on raw Parquet and quarantine bad rows."""
    ensure_runtime_dirs()
    if not raw_trips.exists():
        raise FileNotFoundError(f"Raw trips file not found: {raw_trips}")

    df = pd.read_parquet(raw_trips)
    valid_df, rejected_df, metrics = validate_dataframe(df)

    valid_out.parent.mkdir(parents=True, exist_ok=True)
    rejected_out.parent.mkdir(parents=True, exist_ok=True)
    report_out.parent.mkdir(parents=True, exist_ok=True)

    valid_df.to_parquet(valid_out, index=False)
    rejected_df.to_parquet(rejected_out, index=False)
    report_out.write_text(json.dumps(metrics, indent=2), encoding="utf-8")

    logger.info(
        "Validation complete: %d valid, %d quarantined (%.2f%% pass rate).",
        metrics["valid_rows"],
        metrics["rejected_rows"],
        metrics["pass_rate_pct"],
    )
    return metrics


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    print(json.dumps(run_validation(), indent=2))
