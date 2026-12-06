"""Data cleaning, deduplication, feature engineering & cleaning impact analysis."""

import json
import logging
from datetime import datetime, timezone
from pathlib import Path
from typing import Tuple

import numpy as np
import pandas as pd

from src.config import (
    CLEANING_IMPACT_FILE,
    RAW_TRIPS_FILE,
    TRANSFORMED_TRIPS_FILE,
    VALID_TRIPS_FILE,
    ensure_runtime_dirs,
)

logger = logging.getLogger(__name__)


def transform_dataframe(df: pd.DataFrame) -> Tuple[pd.DataFrame, dict]:
    """Deduplicate, standardize types, filter speed outliers & engineer features."""
    work = df.copy()
    initial_rows = len(work)

    # 1. Parse timestamps & deduplicate on natural trip key
    work["tpep_pickup_datetime"] = pd.to_datetime(work["tpep_pickup_datetime"])
    work["tpep_dropoff_datetime"] = pd.to_datetime(work["tpep_dropoff_datetime"])
    dedup_cols = [
        "VendorID",
        "tpep_pickup_datetime",
        "tpep_dropoff_datetime",
        "PULocationID",
        "DOLocationID",
        "fare_amount",
    ]
    work = work.drop_duplicates(subset=dedup_cols, keep="first")
    duplicates_removed = initial_rows - len(work)

    # 2. Standardize numeric types & fill optional null surcharge fields
    work["passenger_count"] = work["passenger_count"].astype(int)
    work["RatecodeID"] = work["RatecodeID"].fillna(1).astype(int)
    work["payment_type"] = work["payment_type"].fillna(5).astype(int)
    work["PULocationID"] = work["PULocationID"].astype(int)
    work["DOLocationID"] = work["DOLocationID"].astype(int)
    work["tip_amount"] = work["tip_amount"].fillna(0.0).clip(lower=0.0)

    # 3. Feature engineering
    work["trip_duration_minutes"] = (
        (
            work["tpep_dropoff_datetime"] - work["tpep_pickup_datetime"]
        ).dt.total_seconds()
        / 60.0
    ).round(2)

    work["speed_mph"] = (
        work["trip_distance"] / (work["trip_duration_minutes"] / 60.0)
    ).round(2)

    # Filter physically impossible speeds (> 80 mph in NYC urban traffic)
    speed_outlier_mask = (work["speed_mph"] <= 0.5) | (work["speed_mph"] > 80.0)
    speed_outliers_removed = int(speed_outlier_mask.sum())
    work = work.loc[~speed_outlier_mask].copy()

    work["pickup_date"] = work["tpep_pickup_datetime"].dt.date
    work["pickup_hour"] = work["tpep_pickup_datetime"].dt.hour.astype(int)
    work["pickup_dayofweek"] = work["tpep_pickup_datetime"].dt.dayofweek.astype(int)
    work["is_weekend"] = work["pickup_dayofweek"].isin([5, 6]).astype(int)
    work["is_rush_hour"] = (
        work["pickup_hour"].isin([7, 8, 9, 16, 17, 18, 19]) & (work["is_weekend"] == 0)
    ).astype(int)

    work["tip_percentage"] = np.where(
        work["fare_amount"] > 0,
        (work["tip_amount"] / work["fare_amount"] * 100.0).round(2),
        0.0,
    )

    # Deterministic surrogate key for fact table idempotency
    work = work.reset_index(drop=True)
    work["trip_id"] = work.index + 1

    stats = {
        "input_valid_rows": initial_rows,
        "duplicates_removed": int(duplicates_removed),
        "speed_outliers_removed": speed_outliers_removed,
        "final_transformed_rows": int(len(work)),
    }
    return work, stats


def compute_cleaning_impact(raw_df: pd.DataFrame, clean_df: pd.DataFrame) -> dict:
    """Compare raw vs cleaned summary statistics to explain cleaning impact."""
    raw_pickup = pd.to_datetime(raw_df["tpep_pickup_datetime"], errors="coerce")
    raw_dropoff = pd.to_datetime(raw_df["tpep_dropoff_datetime"], errors="coerce")
    raw_dur = (raw_dropoff - raw_pickup).dt.total_seconds() / 60.0

    def _stats(series: pd.Series) -> dict:
        s = series.dropna()
        return {
            "mean": round(float(s.mean()), 2) if len(s) else 0.0,
            "median": round(float(s.median()), 2) if len(s) else 0.0,
            "std": round(float(s.std()), 2) if len(s) else 0.0,
            "min": round(float(s.min()), 2) if len(s) else 0.0,
            "max": round(float(s.max()), 2) if len(s) else 0.0,
        }

    return {
        "computed_at_utc": datetime.now(timezone.utc).isoformat(),
        "raw_row_count": int(len(raw_df)),
        "clean_row_count": int(len(clean_df)),
        "rows_removed_total": int(len(raw_df) - len(clean_df)),
        "retention_rate_pct": (
            round(len(clean_df) / len(raw_df) * 100.0, 2) if len(raw_df) else 0.0
        ),
        "trip_duration_minutes": {
            "before_cleaning": _stats(raw_dur),
            "after_cleaning": _stats(clean_df["trip_duration_minutes"]),
        },
        "trip_distance_miles": {
            "before_cleaning": _stats(raw_df["trip_distance"]),
            "after_cleaning": _stats(clean_df["trip_distance"]),
        },
        "fare_amount_usd": {
            "before_cleaning": _stats(raw_df["fare_amount"]),
            "after_cleaning": _stats(clean_df["fare_amount"]),
        },
    }


def run_transformation(
    valid_trips: Path = VALID_TRIPS_FILE,
    raw_trips: Path = RAW_TRIPS_FILE,
    transformed_out: Path = TRANSFORMED_TRIPS_FILE,
    impact_out: Path = CLEANING_IMPACT_FILE,
) -> dict:
    """Run cleaning, feature engineering, and save cleaning impact report."""
    ensure_runtime_dirs()
    if not valid_trips.exists():
        raise FileNotFoundError(f"Valid trips file not found: {valid_trips}")

    valid_df = pd.read_parquet(valid_trips)
    clean_df, stats = transform_dataframe(valid_df)

    transformed_out.parent.mkdir(parents=True, exist_ok=True)
    clean_df.to_parquet(transformed_out, index=False)

    if raw_trips.exists():
        raw_df = pd.read_parquet(raw_trips)
        impact = compute_cleaning_impact(raw_df, clean_df)
        impact.update(stats)
    else:
        impact = stats

    impact_out.parent.mkdir(parents=True, exist_ok=True)
    impact_out.write_text(json.dumps(impact, indent=2), encoding="utf-8")

    logger.info(
        "Transformation complete: %d rows saved to %s.",
        len(clean_df),
        transformed_out,
    )
    return impact


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    print(json.dumps(run_transformation(), indent=2))
