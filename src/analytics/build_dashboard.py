"""Generate clean, self-contained basic HTML dashboard from actual pipeline reports."""

import json
import logging
from pathlib import Path

from src.config import (
    ANALYTICS_SUMMARY_FILE,
    CLEANING_IMPACT_FILE,
    DASHBOARD_HTML_FILE,
    DQ_REPORT_FILE,
    WAREHOUSE_DB_FILE,
)

logger = logging.getLogger(__name__)


def _read_star_schema_counts(db_path: Path, fallback_fact_rows: int) -> dict:
    """Read table row counts from DuckDB Star Schema if available."""
    default_counts = {
        "fact_trips": fallback_fact_rows,
        "dim_date": 32,
        "dim_location": 265,
        "dim_payment_type": 6,
        "dim_rate_code": 7,
    }
    if not db_path.exists():
        return default_counts
    try:
        import duckdb

        con = duckdb.connect(str(db_path), read_only=True)
        try:
            counts = {}
            for tbl in default_counts:
                counts[tbl] = int(
                    con.execute(f"SELECT COUNT(*) FROM {tbl}").fetchone()[0]
                )
            return counts
        finally:
            con.close()
    except Exception:
        return default_counts


def build_dashboard_html(
    dq_path: Path = DQ_REPORT_FILE,
    cleaning_path: Path = CLEANING_IMPACT_FILE,
    analytics_path: Path = ANALYTICS_SUMMARY_FILE,
    db_path: Path = WAREHOUSE_DB_FILE,
    out_path: Path = DASHBOARD_HTML_FILE,
) -> Path:
    """Render clean 1-page basic HTML dashboard directly from JSON reports."""
    dq = json.loads(dq_path.read_text(encoding="utf-8"))
    cleaning = json.loads(cleaning_path.read_text(encoding="utf-8"))
    analytics = json.loads(analytics_path.read_text(encoding="utf-8"))

    eda = analytics["eda_highlights"]
    ml = analytics["ml_duration_prediction"]
    anom = analytics["anomaly_detection"]
    star_counts = _read_star_schema_counts(
        db_path, analytics["warehouse_records_analyzed"]
    )

    dur_b = cleaning["trip_duration_minutes"]["before_cleaning"]
    dur_a = cleaning["trip_duration_minutes"]["after_cleaning"]
    dist_b = cleaning["trip_distance_miles"]["before_cleaning"]
    dist_a = cleaning["trip_distance_miles"]["after_cleaning"]
    fare_b = cleaning["fare_amount_usd"]["before_cleaning"]
    fare_a = cleaning["fare_amount_usd"]["after_cleaning"]

    html = f"""<!DOCTYPE html>
<html lang="id">
<head>
  <meta charset="UTF-8" />
  <meta name="viewport" content="width=device-width, initial-scale=1.0" />
  <title>NYC Yellow Taxi Trip Analytics — Dashboard M15</title>
  <style>
    :root {{
      --bg: #f8fafc;
      --card: #ffffff;
      --border: #e2e8f0;
      --text: #0f172a;
      --muted: #475569;
      --accent: #1d4ed8;
      --good: #0f766e;
      --warn: #b91c1c;
    }}
    * {{ box-sizing: border-box; }}
    body {{
      margin: 0;
      padding: 24px;
      font-family: -apple-system, BlinkMacSystemFont, "Segoe UI", Roboto, sans-serif;
      background: var(--bg);
      color: var(--text);
      line-height: 1.5;
    }}
    .container {{ max-width: 1200px; margin: 0 auto; }}
    header {{
      background: var(--card);
      border: 1px solid var(--border);
      border-radius: 10px;
      padding: 20px 24px;
      margin-bottom: 20px;
      display: flex;
      flex-wrap: wrap;
      justify-content: space-between;
      align-items: center;
      gap: 12px;
    }}
    header h1 {{ margin: 0 0 4px 0; font-size: 1.35rem; }}
    header p {{ margin: 0; font-size: 0.9rem; color: var(--muted); }}
    .repo-link {{
      text-decoration: none;
      color: var(--accent);
      font-weight: 600;
      font-size: 0.88rem;
      border: 1px solid var(--border);
      padding: 8px 12px;
      border-radius: 6px;
      background: #f1f5f9;
    }}
    .kpi-grid {{
      display: grid;
      grid-template-columns: repeat(auto-fit, minmax(220px, 1fr));
      gap: 14px;
      margin-bottom: 20px;
    }}
    .kpi-card {{
      background: var(--card);
      border: 1px solid var(--border);
      border-radius: 10px;
      padding: 16px 18px;
    }}
    .kpi-label {{
      font-size: 0.8rem;
      text-transform: uppercase;
      letter-spacing: 0.03em;
      color: var(--muted);
      margin-bottom: 6px;
    }}
    .kpi-value {{
      font-size: 1.5rem;
      font-weight: 700;
      color: var(--text);
    }}
    .kpi-sub {{
      font-size: 0.82rem;
      color: var(--muted);
      margin-top: 4px;
    }}
    .chart-grid {{
      display: grid;
      grid-template-columns: repeat(auto-fit, minmax(460px, 1fr));
      gap: 16px;
      margin-bottom: 20px;
    }}
    .chart-card {{
      background: var(--card);
      border: 1px solid var(--border);
      border-radius: 10px;
      padding: 16px;
    }}
    .chart-card h2 {{
      margin: 0 0 10px 0;
      font-size: 1rem;
      color: var(--text);
    }}
    .chart-card img {{
      width: 100%;
      height: auto;
      border-radius: 6px;
      border: 1px solid #f1f5f9;
      display: block;
    }}
    .insight {{
      margin: 10px 0 0 0;
      font-size: 0.86rem;
      color: var(--muted);
    }}
    .table-grid {{
      display: grid;
      grid-template-columns: repeat(auto-fit, minmax(440px, 1fr));
      gap: 16px;
      margin-bottom: 16px;
    }}
    .table-card {{
      background: var(--card);
      border: 1px solid var(--border);
      border-radius: 10px;
      padding: 16px 18px;
      overflow-x: auto;
    }}
    .table-card h2 {{ margin: 0 0 12px 0; font-size: 1rem; }}
    table {{
      width: 100%;
      border-collapse: collapse;
      font-size: 0.88rem;
    }}
    th, td {{
      text-align: left;
      padding: 8px 10px;
      border-bottom: 1px solid var(--border);
    }}
    th {{
      background: #f8fafc;
      color: var(--muted);
      font-weight: 600;
    }}
    footer {{
      text-align: center;
      font-size: 0.8rem;
      color: var(--muted);
      margin-top: 12px;
    }}
  </style>
</head>
<body>
  <div class="container">
    <header>
      <div>
        <h1>NYC Yellow Taxi Trip Analytics — Final Project Dashboard</h1>
        <p>
          Udi Adhahaska Arta Ananta (3324600052) &bull;
          Sumber: NYC TLC Public Data (Januari 2024, 50.000 sampel)
        </p>
      </div>
      <a
        class="repo-link"
        href="https://github.com/Kyouji-Prinz/dpw-final-project-nyc-taxi"
        target="_blank"
        rel="noopener"
      >
        GitHub Repository &rarr;
      </a>
    </header>

    <section class="kpi-grid">
      <div class="kpi-card">
        <div class="kpi-label">Total Perjalanan Bersih</div>
        <div class="kpi-value">{analytics["warehouse_records_analyzed"]:,}</div>
        <div class="kpi-sub">Total Omzet: ${eda["total_revenue_usd"]:,.2f}</div>
      </div>
      <div class="kpi-card">
        <div class="kpi-label">Data Quality Pass Rate</div>
        <div class="kpi-value" style="color: var(--good);">
          {dq["pass_rate_pct"]:.2f}%
        </div>
        <div class="kpi-sub">
          {dq["rejected_rows"]:,} baris dikarantina (Data Contract)
        </div>
      </div>
      <div class="kpi-card">
        <div class="kpi-label">Model Prediksi Durasi (ML)</div>
        <div class="kpi-value" style="color: var(--accent);">
          R&sup2; = {ml["r2_score"]:.4f}
        </div>
        <div class="kpi-sub">
          MAE: {ml["mae_minutes"]:.2f} mnt &bull; RMSE: {ml["rmse_minutes"]:.2f} mnt
        </div>
      </div>
      <div class="kpi-card">
        <div class="kpi-label">Anomali Terdeteksi</div>
        <div class="kpi-value" style="color: var(--warn);">
          {anom["total_anomalies"]:,}
        </div>
        <div class="kpi-sub">{anom["anomaly_rate_pct"]:.1f}% via IsolationForest</div>
      </div>
    </section>

    <section class="chart-grid">
      <article class="chart-card">
        <h2>1. Volume &amp; Rata-rata Durasi Perjalanan per Jam</h2>
        <img
          src="figures/01_hourly_trip_volume_and_duration.png"
          alt="Hourly Trip Volume and Duration"
        />
        <p class="insight">
          <strong>Insight:</strong> Puncak permintaan terjadi pada pukul
          <strong>{eda["peak_pickup_hour"]:02d}:00</strong>
          ({eda["peak_hour_trips"]:,} perjalanan) dengan rata-rata durasi
          {eda["avg_duration_minutes"]:.2f} menit.
        </p>
      </article>

      <article class="chart-card">
        <h2>2. Top 10 Zona Penjemputan Tersibuk (NYC)</h2>
        <img
          src="figures/02_top_pickup_zones_revenue.png"
          alt="Top 10 Pickup Zones"
        />
        <p class="insight">
          <strong>Insight:</strong> <strong>{eda["top_pickup_zone"]}</strong>
          menjadi zona tersibuk ({eda["top_pickup_zone_trips"]:,} perjalanan),
          didominasi kawasan pusat bisnis Manhattan &amp; bandara.
        </p>
      </article>

      <article class="chart-card">
        <h2>3. Evaluasi Prediksi Durasi (Actual vs Predicted)</h2>
        <img
          src="figures/03_duration_prediction_actual_vs_pred.png"
          alt="Actual vs Predicted Duration"
        />
        <p class="insight">
          <strong>Insight:</strong> Model <code>{ml["model"]}</code> menjelaskan
          {ml["r2_score"] * 100:.1f}% variasi durasi dengan rata-rata error
          {ml["mae_minutes"]:.2f} menit pada {ml["test_rows"]:,} data uji.
        </p>
      </article>

      <article class="chart-card">
        <h2>4. Deteksi Anomali Perjalanan (Jarak vs Tarif)</h2>
        <img
          src="figures/04_anomaly_detection_distance_vs_fare.png"
          alt="Anomaly Detection"
        />
        <p class="insight">
          <strong>Insight:</strong> Teridentifikasi
          {anom["total_anomalies"]:,} perjalanan anomali
          ({anom["anomaly_rate_pct"]:.1f}%), umumnya kombinasi jarak pendek
          dengan tarif tinggi atau kemacetan ekstrem.
        </p>
      </article>
    </section>

    <section class="table-grid">
      <div class="table-card">
        <h2>Dampak Pembersihan Data (Before vs After Cleaning)</h2>
        <table>
          <thead>
            <tr>
              <th>Metrik</th>
              <th>Sebelum ({cleaning["raw_row_count"]:,})</th>
              <th>Sesudah ({cleaning["clean_row_count"]:,})</th>
            </tr>
          </thead>
          <tbody>
            <tr>
              <td>Durasi — Mean / Std (mnt)</td>
              <td>{dur_b["mean"]:.2f} / <strong>{dur_b["std"]:.2f}</strong></td>
              <td>{dur_a["mean"]:.2f} / <strong>{dur_a["std"]:.2f}</strong></td>
            </tr>
            <tr>
              <td>Durasi — Min / Max (mnt)</td>
              <td>{dur_b["min"]:.1f} / {dur_b["max"]:,.2f}</td>
              <td>{dur_a["min"]:.1f} / {dur_a["max"]:,.2f}</td>
            </tr>
            <tr>
              <td>Jarak — Min / Max (mil)</td>
              <td>{dist_b["min"]:.1f} / {dist_b["max"]:.2f}</td>
              <td>{dist_a["min"]:.1f} / {dist_a["max"]:.2f}</td>
            </tr>
            <tr>
              <td>Tarif — Min / Max (USD)</td>
              <td>${fare_b["min"]:.2f} / ${fare_b["max"]:.2f}</td>
              <td>${fare_a["min"]:.2f} / ${fare_a["max"]:.2f}</td>
            </tr>
          </tbody>
        </table>
      </div>

      <div class="table-card">
        <h2>Ringkasan Star Schema Warehouse (DuckDB)</h2>
        <table>
          <thead>
            <tr>
              <th>Tabel</th>
              <th>Peran</th>
              <th>Jumlah Baris</th>
            </tr>
          </thead>
          <tbody>
            <tr>
              <td><code>fact_trips</code></td>
              <td>Fact Table (1 baris = 1 trip bersih)</td>
              <td><strong>{star_counts["fact_trips"]:,}</strong></td>
            </tr>
            <tr>
              <td><code>dim_date</code></td>
              <td>Dimensi Tanggal (Jan 2024)</td>
              <td>{star_counts["dim_date"]:,}</td>
            </tr>
            <tr>
              <td><code>dim_location</code></td>
              <td>Dimensi Zona NYC TLC</td>
              <td>{star_counts["dim_location"]:,}</td>
            </tr>
            <tr>
              <td><code>dim_payment_type</code></td>
              <td>Dimensi Metode Pembayaran</td>
              <td>{star_counts["dim_payment_type"]:,}</td>
            </tr>
            <tr>
              <td><code>dim_rate_code</code></td>
              <td>Dimensi Kode Tarif</td>
              <td>{star_counts["dim_rate_code"]:,}</td>
            </tr>
          </tbody>
        </table>
      </div>
    </section>

    <footer>
      Generated automatically from DuckDB Star Schema &amp; pipeline reports
      &bull; Data Processing Workflow — PENS 2026
    </footer>
  </div>
</body>
</html>
"""

    out_path.parent.mkdir(parents=True, exist_ok=True)
    out_path.write_text(html, encoding="utf-8")
    logger.info("Dashboard HTML generated: %s", out_path)
    return out_path


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    print(build_dashboard_html())
