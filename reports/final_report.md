# LAPORAN AKHIR FINAL PROJECT
# Pipeline Data End-to-End NYC Yellow Taxi Trip Analytics: Prediksi Durasi Perjalanan & Deteksi Anomali

**Mata Kuliah:** Praktikum Data Processing Workflow  
**Dosen Pengampu:** Isbat Uzzin Nadhori, S.Kom., M.T.  
**Mahasiswa:** Udi Adhahaska Arta Ananta (NRP: `3324600052`)  
**Kelas:** 3 Sains Data Terapan B — PENS  
**Repository GitHub:** https://github.com/Kyouji-Prinz/dpw-final-project-nyc-taxi  
**Link Video Demo:** https://drive.google.com/drive/folders/14mS8_Te-QVIk7zVDeVhQoE_CI1VEzAse?usp=sharing  

---

## 1. Latar Belakang & Rumusan Pertanyaan Analitik
Sistem transportasi perkotaan seperti NYC Yellow Taxi menghasilkan jutaan rekaman perjalanan setiap bulan. Data mentah dari argometer kendaraan mengandung berbagai anomali operasional (jarak tempuh `0 mil`, tarif negatif, durasi hingga 24 jam, serta jumlah penumpang `0` atau `NaN`). Proyek ini membangun workflow pemrosesan data terotomasi dari hulu ke hilir untuk menjawab tiga pertanyaan analitik utama:

1. Bagaimana pola permintaan perjalanan dan rata-rata durasi perjalanan berdasarkan jam dan zona penjemputan di New York City?
2. Seberapa besar dampak keputusan pembersihan (*data contract & cleaning*) terhadap stabilitas distribusi data sebelum pemodelan Machine Learning?
3. Seberapa akurat durasi perjalanan dapat diprediksi dari jarak, lokasi, dan konteks waktu, serta perjalanan anomali apa saja yang terdeteksi secara otomatis?

---

## 2. Ringkasan Arsitektur & Workflow End-to-End
Pipeline diorkestrasi menggunakan **Apache Airflow 2.10.5** dalam stack **Docker Compose** (`nyc-taxi-final-project`) dengan 5 task berurutan yang seluruhnya bersifat *idempotent*:
`ingest_data` $\rightarrow$ `validate_data` $\rightarrow$ `transform_data` $\rightarrow$ `load_warehouse` $\rightarrow$ `run_analytics`.

* **Ingestion (`src/ingestion/ingest_nyc_taxi.py`):** Menyalin dan memberi stempel lineage (*SHA-256 checksum* & *watermark* `max_pickup_datetime`) pada 50.000 baris sampel resmi NYC TLC Januari 2024 (`yellow_tripdata_sample.parquet`) dan 265 zona (`taxi_zone_lookup.csv`). Pemanggilan ulang pada file identik otomatis mengembalikan status `skipped_idempotent`.
* **Data Contract & Quarantine (`src/validation/data_contract.py`):** Menerapkan 7 aturan validasi ketat dan mengarantina baris pelanggar ke `data/quarantine/rejected_trips.parquet` lengkap dengan kolom `reject_reason`.
* **Transformation (`src/transformation/transform_trips.py`):** Melakukan deduplikasi, standardisasi tipe data, filter outlier kecepatan fisik (`0.5 < speed_mph <= 80`), dan rekayasa fitur (`trip_duration_minutes`, `speed_mph`, `is_weekend`, `is_rush_hour`, `tip_percentage`).
* **Warehouse (`src/modeling/build_warehouse.py` + `sql/star_schema.sql`):** Membangun **Star Schema** pada **DuckDB** (`fact_trips`, `dim_date`, `dim_location`, `dim_payment_type`, `dim_rate_code`, dan view `vw_trip_analytics`).
* **Monitoring & Alerting (`src/utils/alerts.py`):** Mengirim notifikasi real-time ke **Discord Webhook** saat retry (`WARNING`), kegagalan permanen (`CRITICAL`), dan ringkasan sukses (`INFO`) tanpa mencetak URL rahasia ke log.

---

## 3. Hasil Validasi Kualitas Data & Dampak Cleaning

### 3.1 Metrik Data Contract (`reports/data_quality_report.json`)
Dari **50.000 baris** mentah resmi NYC TLC Januari 2024:
* **Lolos Validasi (Valid):** **45.625 baris (91,25%)**
* **Dikarantina (Rejected):** **4.375 baris (8,75%)**

Rincian pelanggaran kontrak data (satu baris dapat melanggar lebih dari satu aturan):
| Aturan Kontrak Data | Jumlah Pelanggaran |
|---|---:|
| `invalid_passenger_count` (null, 0, atau > 6) | 2.947 |
| `invalid_trip_distance` (< 0.1 atau > 100 mil) | 1.162 |
| `invalid_fare_amount` (< $2.50 atau > $500) | 721 |
| `invalid_total_amount` (< $2.50 atau > $1,000) | 665 |
| `invalid_duration` (< 1 menit atau > 180 menit) | 658 |
| `null_timestamp` / `invalid_location_id` | 0 |

Pada tahap transformasi, ditemukan tambahan **5 outlier kecepatan fisik** (> 80 mph atau <= 0.5 mph), sehingga jumlah akhir data bersih yang dimuat ke `fact_trips` DuckDB adalah **45.620 baris (retensi 91,24%)**.

### 3.2 Dampak Keputusan Cleaning terhadap Hasil Analisis (`reports/cleaning_impact.json`)

| Metrik | Sebelum Cleaning (50.000 baris) | Sesudah Cleaning (45.620 baris) | Dampak Analitik |
|---|---:|---:|---|
| **Durasi — Mean / Std** | 15,24 / **27,15** mnt | 14,95 / **11,90** mnt | Variansi durasi turun **56%**, menghilangkan bias ekstrem |
| **Durasi — Min / Max** | 0,0 / **1.437,83** mnt | 1,0 / 169,73 mnt | Perjalanan rusak 24 jam berhasil dibersihkan |
| **Jarak — Min / Max** | 0,0 / 56,22 mil | 0,1 / 56,22 mil | Perjalanan fiktif jarak 0 mil dieliminasi |
| **Tarif — Min / Max** | **-$170,00** / $577,96 | $3,00 / $325,00 | Transaksi refund/negatif tidak lagi merusak agregasi omzet |

Tanpa karantina data ini, model regresi durasi perjalanan akan meleset jauh karena terpengaruh target ekstrem hingga 1.437 menit (~24 jam).

---

## 4. Hasil Pemodelan Warehouse & Analisis Sains Data

### 4.1 Tabel Star Schema DuckDB (`data/warehouse/nyc_taxi.duckdb`)
* `fact_trips`: **45.620** baris
* `dim_date`: **32** baris
* `dim_location`: **265** zona resmi NYC TLC
* `dim_payment_type`: **6** kategori pembayaran
* `dim_rate_code`: **7** kategori tarif

### 4.2 Temuan Eksploratif (EDA)
* **Total Pendapatan Teranalisis:** **$1.245.183,64** (rata-rata tarif dasar **$18,34**, rata-rata jarak **3,28 mil**, rata-rata durasi **14,95 menit**).
* **Jam Tersibuk:** Pukul **18:00** (**3.253 perjalanan**), mencerminkan lonjakan arus pulang kerja (*evening rush hour*).
* **Zona Penjemputan Tersibuk:** **Midtown Center** (**2.318 perjalanan**).
* **Pola Pembayaran & Tip:** Kartu kredit mendominasi (**38.140 perjalanan**, rata-rata tip **25,34%**), sedangkan tunai (**7.000 perjalanan**) tercatat tip 0% karena tidak dicatat sistem argometer.

![Pola Volume dan Durasi per Jam](figures/01_hourly_trip_volume_and_duration.png)
![Top 10 Zona Penjemputan](figures/02_top_pickup_zones_revenue.png)

### 4.3 Evaluasi Model Prediksi Durasi & Deteksi Anomali
1. **Prediksi Durasi Perjalanan (`HistGradientBoostingRegressor`):**
   - Data latih: **36.496 baris** (80%) | Data uji: **9.124 baris** (20%).
   - **R² Score:** **0,8059** (model menjelaskan 80,59% variasi durasi perjalanan).
   - **MAE:** **3,294 menit** | **RMSE:** **5,290 menit**.
2. **Deteksi Anomali Perjalanan (`IsolationForest`, `contamination=0.02`):**
   - Terdeteksi **913 perjalanan anomali (2,0%)** yang memiliki kombinasi tidak wajar antara jarak, durasi, tarif, dan kecepatan (misal jarak pendek namun tarif tinggi akibat kemacetan ekstrem atau tarif flat bandara). Daftar anomali tersimpan di `data/processed/detected_anomalies.csv`.

![Prediksi Durasi Aktual vs Prediksi](figures/03_duration_prediction_actual_vs_pred.png)
![Deteksi Anomali Isolation Forest](figures/04_anomaly_detection_distance_vs_fare.png)

---

## 5. Pengujian, Monitoring, dan CI/CD
* **Automated Testing (`pytest -v`):** **7/7 test PASSED** mencakup unit test idempotency/transformasi/DuckDB (`tests/unit/`), pengujian kontrak data & karantina (`tests/data_quality/`), dan integritas struktur DAG (`tests/dags/`).
* **Code Quality:** Lolos **100%** `black --check src tests dags` dan `flake8 src tests dags` (0 error) baik lokal maupun di **GitHub Actions** (`.github/workflows/ci.yml`).
* **Demonstrasi Kegagalan & Pemulihan:** Penyetelan Airflow Variable `simulate_failure = true` memicu kegagalan aman pada `validate_data`, menembakkan alert `WARNING` (retry) dan `CRITICAL` (failed) ke Discord, serta menandai task downstream sebagai `upstream_failed`. Mengembalikan `simulate_failure = false` memulihkan pipeline hingga seluruh task kembali `success`.

---

## 6. Keterbatasan & Rekomendasi Pengembangan
* **Keterbatasan:** (1) Evaluasi berbasis sampel 50.000 baris dari periode Januari 2024 sehingga belum menangkap variasi musiman antarbulan; (2) Fitur cuaca dan kemacetan lalu lintas eksternal belum diintegrasikan; (3) Tip pembayaran tunai tidak tercatat pada sumber data asli.
* **Rekomendasi:** (1) Mengintegrasikan API cuaca historis/real-time (misal Open-Meteo) untuk meningkatkan akurasi prediksi durasi (menurunkan MAE di bawah 2,5 menit); (2) Menambahkan pemrosesan multi-bulan secara incremental berdasarkan partisi bulan; (3) Menerapkan penyimpanan objek (*MinIO/S3*) untuk lapisan data lake pada skala produksi.
