# Final Project — Data Processing Workflow (M15)
## NYC Yellow Taxi Trip Analytics: Prediksi Durasi Perjalanan & Deteksi Anomali

**Mahasiswa:** Udi Adhahaska Arta Ananta  
**NRP:** 3324600052  
**Kelas:** 3 Sains Data Terapan B  
**Dosen Pengampu:** Isbat Uzzin Nadhori, S.Kom., M.T.  
**Politeknik Elektronika Negeri Surabaya (PENS)**  
**Link Video Demo:** https://drive.google.com/drive/folders/14mS8_Te-QVIk7zVDeVhQoE_CI1VEzAse?usp=sharing  

---

## 1. Rumusan Masalah & Tujuan
Perjalanan taksi perkotaan di New York City menghasilkan jutaan rekaman setiap bulan yang penuh dengan anomali operasional (jarak `0 mil`, tarif negatif, durasi hingga 24 jam, dan jumlah penumpang tidak valid). Tanpa pipeline data yang tervalidasi, model prediksi waktu tempuh dan laporan pendapatan akan terdistorsi secara signifikan.

Proyek ini membangun **Data Processing Workflow end-to-end** yang mencakup:
1. **Modular & Idempotent Ingestion** berbasis Parquet dengan *watermarking* (`tpep_pickup_datetime`) dan SHA-256 checksum.
2. **Explicit Data Contract & Quarantine** untuk memisahkan data valid dari data cacat (`data/quarantine/rejected_trips.parquet`) lengkap dengan kolom `reject_reason`.
3. **Cleaning, Feature Engineering & Cleaning Impact Analysis** (perbandingan distribusi data sebelum vs sesudah pembersihan).
4. **Analytical Warehouse (DuckDB — Star Schema)** dengan tabel `fact_trips`, `dim_date`, `dim_location`, `dim_payment_type`, `dim_rate_code`, dan view `vw_trip_analytics`.
5. **Workflow Orchestration (Apache Airflow 2.10.5)** via Docker Compose dengan jadwal `@daily`, manual trigger, dan simulasi kegagalan aman (`simulate_failure`).
6. **Monitoring & Alerting** via structured logging + **Discord Webhook** (`on_retry_callback`, `on_failure_callback`, dan summary alert).
7. **Automated Testing & CI/CD** (`pytest` untuk unit, data quality, & DAG integrity + GitHub Actions `black`, `flake8`, `pytest`).
8. **Data Science Analytics**: EDA, 4 visualisasi resolusi tinggi, model regresi **Prediksi Durasi Perjalanan** (`HistGradientBoostingRegressor`), dan **Deteksi Anomali Perjalanan** (`IsolationForest`) langsung dari DuckDB Star Schema.

---

## 2. Dokumentasi Dataset Publik Resmi
* **Nama Dataset:** NYC TLC Trip Record Data — Yellow Taxi Trip Records & Taxi Zone Lookup Table
* **Penerbit / Pemilik:** New York City Taxi and Limousine Commission (NYC TLC)
* **Tautan Sumber Resmi:**
  - Trip Data (Januari 2024, Parquet): https://d37ci6vzurychx.cloudfront.net/trip-data/yellow_tripdata_2024-01.parquet
  - Taxi Zone Lookup (CSV): https://d37ci6vzurychx.cloudfront.net/misc/taxi_zone_lookup.csv
  - Halaman Portal Resmi: https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page
* **Lisensi & Ketentuan Penggunaan:** Data publik Pemerintah Kota New York (*NYC Open Data Terms of Use* — bebas digunakan untuk penelitian, pendidikan, dan analitik publik tanpa informasi identitas pribadi/PII).
* **Tanggal Akses / Unduh:** 6 Desember 2026
* **Periode & Versi Data:** Januari 2024 (2.964.624 baris asli; sampel deterministik terukur `random_state=42` sebanyak **50.000 baris** disimpan di `data/sample/yellow_tripdata_sample.parquet` untuk reproduksibilitas repositori).
* **Unit Observasi:** 1 baris = 1 perjalanan taksi kuning (*Yellow Medallion Taxi trip*).
* **Keterbatasan Dataset:** Tip tunai (*Cash*) tidak tercatat otomatis di sistem argometer (`avg_tip_pct = 0%`), terdapat sebagian baris tanpa `passenger_count`, dan tidak mencakup data cuaca/kemacetan lalu lintas eksternal.

---

## 3. Arsitektur & Teknologi
Lihat diagram lengkap pada [`docs/architecture.md`](docs/architecture.md) dan kamus data pada [`docs/data_dictionary.md`](docs/data_dictionary.md).

| Lapisan | Teknologi |
|---|---|
| Ingestion & Storage | Python 3.11, Pandas, PyArrow (Parquet) |
| Validation & Quality | Custom Data Contract + Quarantine Parquet + JSON Report |
| Analytical Warehouse | DuckDB 1.1.3 (Star Schema + SQL View) |
| Orchestration | Apache Airflow 2.10.5 (`LocalExecutor`, PostgreSQL 13) |
| Monitoring & Alerting | Airflow Callbacks + Discord Incoming Webhook |
| Machine Learning & EDA | Scikit-Learn (`HistGradientBoostingRegressor`, `IsolationForest`), Matplotlib |
| Testing & CI/CD | Pytest, Black, Flake8, GitHub Actions, Docker Compose |

---

## 4. Cara Instalasi & Menjalankan

### A. Menjalankan Pipeline & Test Secara Lokal (Python)
```powershell
python -m venv .venv
.\.venv\Scripts\Activate.ps1
pip install -r requirements.txt

# Jalankan pipeline end-to-end
python -m src.ingestion.ingest_nyc_taxi
python -m src.validation.data_contract
python -m src.transformation.transform_trips
python -m src.modeling.build_warehouse
python -m src.analytics.run_analytics

# Jalankan formatting, linting, dan seluruh test suite
black --check src tests dags
flake8 src tests dags
pytest -v
```

### B. Menjalankan Orkestrasi Apache Airflow via Docker Compose
```powershell
Copy-Item .env.example .env
# (Opsional) isi DISCORD_WEBHOOK_URL di file .env untuk notifikasi real-time

docker compose build
docker compose up airflow-init
docker compose up -d
```
Akses **Airflow UI** di `http://localhost:8080` (Username: `airflow`, Password: `airflow`):
* **Manual Trigger:** Unpause DAG `nyc_taxi_end_to_end_pipeline` $\rightarrow$ klik **Trigger DAG**.
* **Jadwal Otomatis:** Terkonfigurasi dengan `schedule_interval="@daily"`.
* **Demo Skenario Gagal & Recovery:** Set Airflow Variable `simulate_failure = true` $\rightarrow$ trigger DAG (task `validate_data` masuk `up_for_retry` lalu `failed` dan mengirim alert Discord) $\rightarrow$ ubah `simulate_failure = false` $\rightarrow$ trigger ulang hingga seluruh task `success`.

---

## 5. Ringkasan Hasil Utama
* **Data Quality Pass Rate:** **91,25%** (45.625 valid, **4.375 dikarantina** karena passenger count, jarak, tarif, atau durasi tidak valid).
* **Dampak Cleaning:** Standar deviasi durasi perjalanan turun drastis dari **27,15 menit** (maks 1.437,83 menit) menjadi **11,90 menit** (maks 169,73 menit); tarif negatif (-$170) berhasil dibersihkan.
* **DuckDB Star Schema:** `fact_trips` (**45.620** baris), `dim_date` (32), `dim_location` (265), `dim_payment_type` (6), `dim_rate_code` (7).
* **Model Prediksi Durasi (`HistGradientBoostingRegressor`):** **R² = 0,8059**, **MAE = 3,294 menit**, **RMSE = 5,290 menit** (pada 9.124 data uji).
* **Deteksi Anomali (`IsolationForest`):** **913 perjalanan anomali (2,0%)** teridentifikasi.
* **Insight Bisnis:** Jam tersibuk pukul **18:00** (3.253 perjalanan), zona penjemputan tersibuk **Midtown Center** (2.318 perjalanan), total omzet teranalisis **$1.245.183,64**.

Laporan lengkap tersedia di [`reports/final_report.md`](reports/final_report.md), dashboard ringkas 1 halaman di [`reports/dashboard.html`](reports/dashboard.html) (cukup double-click untuk dibuka di browser), dan panduan perekaman video demo di [`docs/panduan_demo_video.md`](docs/panduan_demo_video.md).
