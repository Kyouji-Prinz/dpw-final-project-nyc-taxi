"""EDA, visualizations, ML duration prediction & anomaly detection from DuckDB."""

import json
import logging
from datetime import datetime, timezone
from pathlib import Path

import duckdb
import matplotlib
import matplotlib.pyplot as plt
import numpy as np
from sklearn.ensemble import HistGradientBoostingRegressor, IsolationForest
from sklearn.metrics import mean_absolute_error, mean_squared_error, r2_score
from sklearn.model_selection import train_test_split

from src.config import (
    ANALYTICS_SUMMARY_FILE,
    ANOMALIES_FILE,
    FIGURES_DIR,
    WAREHOUSE_DB_FILE,
    ensure_runtime_dirs,
)

matplotlib.use("Agg")
logger = logging.getLogger(__name__)


def run_analytics_pipeline(
    db_path: Path = WAREHOUSE_DB_FILE,
    figures_dir: Path = FIGURES_DIR,
    summary_out: Path = ANALYTICS_SUMMARY_FILE,
    anomalies_out: Path = ANOMALIES_FILE,
) -> dict:
    """Query DuckDB Star Schema, generate 4 charts, train ML & detect anomalies."""
    ensure_runtime_dirs()
    figures_dir.mkdir(parents=True, exist_ok=True)
    if not db_path.exists():
        raise FileNotFoundError(f"Warehouse database not found: {db_path}")

    con = duckdb.connect(str(db_path), read_only=True)
    try:
        df = con.execute("SELECT * FROM vw_trip_analytics").df()
        hourly_df = con.execute(
            """
            SELECT
                pickup_hour,
                COUNT(*) AS trip_count,
                ROUND(AVG(trip_duration_minutes), 2) AS avg_duration_min,
                ROUND(AVG(fare_amount), 2) AS avg_fare_usd
            FROM vw_trip_analytics
            GROUP BY pickup_hour
            ORDER BY pickup_hour
            """
        ).df()
        top_zones_df = con.execute(
            """
            SELECT
                pickup_zone,
                pickup_borough,
                COUNT(*) AS trip_count,
                ROUND(AVG(fare_amount), 2) AS avg_fare_usd,
                ROUND(SUM(total_amount), 2) AS total_revenue_usd
            FROM vw_trip_analytics
            WHERE pickup_zone IS NOT NULL AND pickup_zone != 'Unknown'
            GROUP BY pickup_zone, pickup_borough
            ORDER BY trip_count DESC
            LIMIT 10
            """
        ).df()
        payment_df = con.execute(
            """
            SELECT
                payment_type_name,
                COUNT(*) AS trip_count,
                ROUND(AVG(tip_percentage), 2) AS avg_tip_pct
            FROM vw_trip_analytics
            GROUP BY payment_type_name
            ORDER BY trip_count DESC
            """
        ).df()
    finally:
        con.close()

    if len(df) < 20:
        raise ValueError("Insufficient records in warehouse for analytics")

    # ------------------------------------------------------------------
    # 1. Machine Learning: Trip Duration Prediction (Regression)
    # ------------------------------------------------------------------
    feature_cols = [
        "trip_distance",
        "pickup_hour",
        "is_weekend",
        "is_rush_hour",
        "passenger_count",
        "pu_location_id",
        "do_location_id",
        "rate_code_id",
    ]
    X = df[feature_cols].fillna(0)
    y = df["trip_duration_minutes"]

    X_train, X_test, y_train, y_test = train_test_split(
        X, y, test_size=0.2, random_state=42
    )
    model = HistGradientBoostingRegressor(
        max_iter=150, max_depth=6, learning_rate=0.08, random_state=42
    )
    model.fit(X_train, y_train)
    y_pred = model.predict(X_test)

    mae = float(mean_absolute_error(y_test, y_pred))
    rmse = float(np.sqrt(mean_squared_error(y_test, y_pred)))
    r2 = float(r2_score(y_test, y_pred))

    # ------------------------------------------------------------------
    # 2. Anomaly Detection: IsolationForest on Trip Behavior
    # ------------------------------------------------------------------
    anom_features = [
        "trip_duration_minutes",
        "trip_distance",
        "fare_amount",
        "speed_mph",
    ]
    iso = IsolationForest(contamination=0.02, random_state=42)
    df["anomaly_flag"] = iso.fit_predict(df[anom_features].fillna(0))
    anomalies_df = df[df["anomaly_flag"] == -1].copy()

    anomalies_out.parent.mkdir(parents=True, exist_ok=True)
    anomalies_df[
        [
            "trip_id",
            "pickup_datetime",
            "pickup_zone",
            "dropoff_zone",
            "trip_distance",
            "trip_duration_minutes",
            "fare_amount",
            "speed_mph",
        ]
    ].head(500).to_csv(anomalies_out, index=False)

    # ------------------------------------------------------------------
    # 3. Four High-Resolution Figures
    # ------------------------------------------------------------------
    plt.style.use("seaborn-v0_8-whitegrid")

    # Figure 1: Hourly Trip Volume & Average Duration
    fig, ax1 = plt.subplots(figsize=(10, 5))
    ax1.bar(
        hourly_df["pickup_hour"],
        hourly_df["trip_count"],
        color="#2563EB",
        alpha=0.75,
        label="Jumlah Perjalanan",
    )
    ax1.set_xlabel("Jam Penjemputan (0–23)")
    ax1.set_ylabel("Jumlah Perjalanan", color="#2563EB")
    ax1.set_xticks(range(0, 24))
    ax2 = ax1.twinx()
    ax2.plot(
        hourly_df["pickup_hour"],
        hourly_df["avg_duration_min"],
        color="#DC2626",
        marker="o",
        linewidth=2,
        label="Rata-rata Durasi (menit)",
    )
    ax2.set_ylabel("Rata-rata Durasi (menit)", color="#DC2626")
    plt.title("Pola Volume Perjalanan & Rata-rata Durasi NYC Yellow Taxi per Jam")
    fig.tight_layout()
    fig1_path = figures_dir / "01_hourly_trip_volume_and_duration.png"
    plt.savefig(fig1_path, dpi=150)
    plt.close(fig)

    # Figure 2: Top 10 Pickup Zones
    fig, ax = plt.subplots(figsize=(10, 5.5))
    top_plot = top_zones_df.iloc[::-1]
    ax.barh(top_plot["pickup_zone"], top_plot["trip_count"], color="#0D9488")
    ax.set_xlabel("Jumlah Perjalanan")
    ax.set_title("Top 10 Zona Penjemputan Tersibuk (NYC Yellow Taxi)")
    for idx, val in enumerate(top_plot["trip_count"]):
        ax.text(val + max(top_plot["trip_count"]) * 0.01, idx, f"{val:,}", va="center")
    fig.tight_layout()
    fig2_path = figures_dir / "02_top_pickup_zones_revenue.png"
    plt.savefig(fig2_path, dpi=150)
    plt.close(fig)

    # Figure 3: Actual vs Predicted Trip Duration
    fig, ax = plt.subplots(figsize=(8, 6))
    sample_n = min(3000, len(y_test))
    rng = np.random.default_rng(42)
    idx_sample = rng.choice(len(y_test), size=sample_n, replace=False)
    ax.scatter(
        y_test.iloc[idx_sample],
        y_pred[idx_sample],
        alpha=0.35,
        s=14,
        color="#1D4ED8",
        label="Test Samples",
    )
    max_val = min(90.0, float(max(y_test.max(), y_pred.max())))
    ax.plot([0, max_val], [0, max_val], "r--", linewidth=1.8, label="Ideal (y = x)")
    ax.set_xlim(0, max_val)
    ax.set_ylim(0, max_val)
    ax.set_xlabel("Durasi Aktual (menit)")
    ax.set_ylabel("Durasi Prediksi (menit)")
    ax.set_title(
        f"Prediksi Durasi Perjalanan (HistGradientBoosting)\n"
        f"MAE = {mae:.2f} mnt | RMSE = {rmse:.2f} mnt | R² = {r2:.3f}"
    )
    ax.legend()
    fig.tight_layout()
    fig3_path = figures_dir / "03_duration_prediction_actual_vs_pred.png"
    plt.savefig(fig3_path, dpi=150)
    plt.close(fig)

    # Figure 4: Anomaly Detection (Distance vs Fare)
    fig, ax = plt.subplots(figsize=(9, 5.5))
    normal_sub = df[df["anomaly_flag"] == 1].sample(
        n=min(4000, int((df["anomaly_flag"] == 1).sum())), random_state=42
    )
    anom_sub = anomalies_df.sample(n=min(500, len(anomalies_df)), random_state=42)
    ax.scatter(
        normal_sub["trip_distance"],
        normal_sub["fare_amount"],
        alpha=0.3,
        s=12,
        color="#3B82F6",
        label="Normal Trips",
    )
    ax.scatter(
        anom_sub["trip_distance"],
        anom_sub["fare_amount"],
        alpha=0.75,
        s=22,
        color="#EF4444",
        label=f"Anomalous Trips ({len(anomalies_df):,} total)",
    )
    ax.set_xlabel("Jarak Perjalanan (mil)")
    ax.set_ylabel("Tarif Dasar (USD)")
    ax.set_title("Deteksi Anomali Perjalanan (Isolation Forest: Jarak vs Tarif)")
    ax.legend()
    fig.tight_layout()
    fig4_path = figures_dir / "04_anomaly_detection_distance_vs_fare.png"
    plt.savefig(fig4_path, dpi=150)
    plt.close(fig)

    peak_row = hourly_df.loc[hourly_df["trip_count"].idxmax()]
    summary = {
        "generated_at_utc": datetime.now(timezone.utc).isoformat(),
        "warehouse_records_analyzed": int(len(df)),
        "eda_highlights": {
            "avg_duration_minutes": round(float(df["trip_duration_minutes"].mean()), 2),
            "median_duration_minutes": round(
                float(df["trip_duration_minutes"].median()), 2
            ),
            "avg_distance_miles": round(float(df["trip_distance"].mean()), 2),
            "avg_fare_usd": round(float(df["fare_amount"].mean()), 2),
            "total_revenue_usd": round(float(df["total_amount"].sum()), 2),
            "peak_pickup_hour": int(peak_row["pickup_hour"]),
            "peak_hour_trips": int(peak_row["trip_count"]),
            "top_pickup_zone": str(top_zones_df.iloc[0]["pickup_zone"]),
            "top_pickup_zone_trips": int(top_zones_df.iloc[0]["trip_count"]),
            "payment_breakdown": payment_df.to_dict(orient="records"),
        },
        "ml_duration_prediction": {
            "model": "HistGradientBoostingRegressor",
            "train_rows": int(len(X_train)),
            "test_rows": int(len(X_test)),
            "mae_minutes": round(mae, 3),
            "rmse_minutes": round(rmse, 3),
            "r2_score": round(r2, 4),
        },
        "anomaly_detection": {
            "model": "IsolationForest(contamination=0.02)",
            "total_anomalies": int(len(anomalies_df)),
            "anomaly_rate_pct": round(len(anomalies_df) / len(df) * 100.0, 2),
            "anomalies_csv": str(anomalies_out),
        },
        "figures": [
            str(fig1_path),
            str(fig2_path),
            str(fig3_path),
            str(fig4_path),
        ],
    }

    summary_out.parent.mkdir(parents=True, exist_ok=True)
    summary_out.write_text(json.dumps(summary, indent=2), encoding="utf-8")

    # Auto-render basic HTML dashboard when all report JSONs are available
    from src.analytics.build_dashboard import build_dashboard_html
    from src.config import CLEANING_IMPACT_FILE, DASHBOARD_HTML_FILE, DQ_REPORT_FILE

    if DQ_REPORT_FILE.exists() and CLEANING_IMPACT_FILE.exists():
        dashboard_path = build_dashboard_html(
            dq_path=DQ_REPORT_FILE,
            cleaning_path=CLEANING_IMPACT_FILE,
            analytics_path=summary_out,
            db_path=db_path,
            out_path=DASHBOARD_HTML_FILE,
        )
        summary["dashboard_html"] = str(dashboard_path)

    logger.info("Analytics complete: R2=%.4f, MAE=%.2f min.", r2, mae)
    return summary


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    print(json.dumps(run_analytics_pipeline(), indent=2))
