"""Modular, idempotent ingestion for NYC Yellow Taxi dataset with watermarking."""

import hashlib
import json
import logging
import shutil
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Optional

import pandas as pd
import requests

from src.config import (
    RAW_TRIPS_FILE,
    RAW_ZONES_FILE,
    SAMPLE_TRIPS_FILE,
    SAMPLE_ZONES_FILE,
    WATERMARK_FILE,
    ensure_runtime_dirs,
)

logger = logging.getLogger(__name__)


def download_with_retry(
    url: str,
    dest_path: Path,
    timeout: int = 30,
    max_retries: int = 3,
    backoff_seconds: float = 2.0,
) -> Path:
    """Download a public file with timeout and exponential backoff retry."""
    last_exc: Optional[Exception] = None
    for attempt in range(1, max_retries + 1):
        try:
            logger.info("Downloading %s (attempt %d/%d)...", url, attempt, max_retries)
            resp = requests.get(
                url,
                headers={"User-Agent": "nyc-taxi-workflow/1.0"},
                timeout=timeout,
            )
            if resp.status_code == 429:
                wait = backoff_seconds * (2 ** (attempt - 1))
                logger.warning("Rate limited (HTTP 429). Sleeping %.1fs...", wait)
                time.sleep(wait)
                continue
            resp.raise_for_status()
            dest_path.parent.mkdir(parents=True, exist_ok=True)
            dest_path.write_bytes(resp.content)
            logger.info("Saved %s (%d bytes).", dest_path, dest_path.stat().st_size)
            return dest_path
        except requests.RequestException as exc:
            last_exc = exc
            wait = backoff_seconds * (2 ** (attempt - 1))
            logger.warning(
                "Download failed on attempt %d/%d (%s). Retrying in %.1fs...",
                attempt,
                max_retries,
                exc,
                wait,
            )
            if attempt < max_retries:
                time.sleep(wait)
    raise RuntimeError(f"Failed to download {url}: {last_exc}")


def compute_file_sha256(path: Path) -> str:
    """Compute SHA-256 checksum for idempotency tracking."""
    hasher = hashlib.sha256()
    with path.open("rb") as f:
        for chunk in iter(lambda: f.read(65536), b""):
            hasher.update(chunk)
    return hasher.hexdigest()


def load_watermark(watermark_path: Path = WATERMARK_FILE) -> dict:
    """Load persisted watermark state if present."""
    if watermark_path.exists():
        return json.loads(watermark_path.read_text(encoding="utf-8"))
    return {
        "last_ingested_sha256": None,
        "max_pickup_datetime": None,
        "total_rows_ingested": 0,
        "updated_at_utc": None,
    }


def save_watermark(state: dict, watermark_path: Path = WATERMARK_FILE) -> None:
    """Persist watermark state atomically."""
    watermark_path.parent.mkdir(parents=True, exist_ok=True)
    tmp_path = watermark_path.with_suffix(".tmp")
    tmp_path.write_text(json.dumps(state, indent=2), encoding="utf-8")
    tmp_path.replace(watermark_path)


def ingest_nyc_taxi_data(
    source_trips: Path = SAMPLE_TRIPS_FILE,
    source_zones: Path = SAMPLE_ZONES_FILE,
    raw_trips: Path = RAW_TRIPS_FILE,
    raw_zones: Path = RAW_ZONES_FILE,
    watermark_path: Path = WATERMARK_FILE,
    force_reload: bool = False,
) -> dict:
    """Ingest NYC Yellow Taxi Parquet and Zone Lookup CSV idempotently.

    Uses SHA-256 checksum and max tpep_pickup_datetime watermarking so
    re-running the task on identical source data does not duplicate rows.
    """
    ensure_runtime_dirs()

    if not source_trips.exists():
        raise FileNotFoundError(f"Source trips file not found: {source_trips}")
    if not source_zones.exists():
        raise FileNotFoundError(f"Source zones file not found: {source_zones}")

    source_hash = compute_file_sha256(source_trips)
    watermark = load_watermark(watermark_path)

    if (
        not force_reload
        and raw_trips.exists()
        and raw_zones.exists()
        and watermark.get("last_ingested_sha256") == source_hash
    ):
        logger.info(
            "Idempotency check: source file unchanged (sha256=%s...). "
            "Skipping duplicate ingestion.",
            source_hash[:12],
        )
        return {
            "status": "skipped_idempotent",
            "rows_ingested": watermark.get("total_rows_ingested", 0),
            "max_pickup_datetime": watermark.get("max_pickup_datetime"),
            "raw_trips_path": str(raw_trips),
            "raw_zones_path": str(raw_zones),
        }

    df = pd.read_parquet(source_trips)
    if df.empty:
        raise ValueError("Source trips dataset is empty")

    # Add ingestion lineage metadata
    ingested_at = datetime.now(timezone.utc).isoformat()
    df["ingested_at_utc"] = ingested_at
    df["source_file_sha256"] = source_hash[:16]

    raw_trips.parent.mkdir(parents=True, exist_ok=True)
    df.to_parquet(raw_trips, index=False)
    shutil.copy2(source_zones, raw_zones)

    max_pickup = pd.to_datetime(df["tpep_pickup_datetime"]).max()
    new_watermark = {
        "last_ingested_sha256": source_hash,
        "max_pickup_datetime": max_pickup.isoformat() if pd.notna(max_pickup) else None,
        "total_rows_ingested": int(len(df)),
        "updated_at_utc": ingested_at,
    }
    save_watermark(new_watermark, watermark_path)

    logger.info(
        "Ingested %d rows to %s (max_pickup=%s).",
        len(df),
        raw_trips,
        new_watermark["max_pickup_datetime"],
    )
    return {
        "status": "ingested",
        "rows_ingested": int(len(df)),
        "max_pickup_datetime": new_watermark["max_pickup_datetime"],
        "raw_trips_path": str(raw_trips),
        "raw_zones_path": str(raw_zones),
    }


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    print(json.dumps(ingest_nyc_taxi_data(), indent=2))
