"""Central configuration and path management for NYC Taxi pipeline."""

import os
from pathlib import Path

PROJECT_ROOT = Path(
    os.getenv("NYC_TAXI_PROJECT_ROOT", Path(__file__).resolve().parents[1])
)

DATA_DIR = PROJECT_ROOT / "data"
SAMPLE_DIR = DATA_DIR / "sample"
RAW_DIR = DATA_DIR / "raw"
PROCESSED_DIR = DATA_DIR / "processed"
QUARANTINE_DIR = DATA_DIR / "quarantine"
WAREHOUSE_DIR = DATA_DIR / "warehouse"
STATE_DIR = DATA_DIR / "state"

SQL_DIR = PROJECT_ROOT / "sql"
REPORTS_DIR = PROJECT_ROOT / "reports"
FIGURES_DIR = REPORTS_DIR / "figures"

SAMPLE_TRIPS_FILE = SAMPLE_DIR / "yellow_tripdata_sample.parquet"
SAMPLE_ZONES_FILE = SAMPLE_DIR / "taxi_zone_lookup.csv"

RAW_TRIPS_FILE = RAW_DIR / "yellow_tripdata_raw.parquet"
RAW_ZONES_FILE = RAW_DIR / "taxi_zone_lookup.csv"
WATERMARK_FILE = STATE_DIR / "watermark.json"

VALID_TRIPS_FILE = PROCESSED_DIR / "valid_trips.parquet"
REJECTED_TRIPS_FILE = QUARANTINE_DIR / "rejected_trips.parquet"
TRANSFORMED_TRIPS_FILE = PROCESSED_DIR / "transformed_trips.parquet"

WAREHOUSE_DB_FILE = WAREHOUSE_DIR / "nyc_taxi.duckdb"

DQ_REPORT_FILE = REPORTS_DIR / "data_quality_report.json"
CLEANING_IMPACT_FILE = REPORTS_DIR / "cleaning_impact.json"
ANALYTICS_SUMMARY_FILE = REPORTS_DIR / "analytics_summary.json"
DASHBOARD_HTML_FILE = REPORTS_DIR / "dashboard.html"
ANOMALIES_FILE = PROCESSED_DIR / "detected_anomalies.csv"


def ensure_runtime_dirs() -> None:
    """Create all required runtime directories idempotently."""
    for d in [
        RAW_DIR,
        PROCESSED_DIR,
        QUARANTINE_DIR,
        WAREHOUSE_DIR,
        STATE_DIR,
        REPORTS_DIR,
        FIGURES_DIR,
    ]:
        d.mkdir(parents=True, exist_ok=True)
