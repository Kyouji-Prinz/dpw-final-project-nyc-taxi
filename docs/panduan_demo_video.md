# Panduan & Naskah Demo Video (Camera ON) — Final Project M15

Sesuai **Bagian 7** panduan dosen (`final_project_data_processing_workflow.md`), video demo harus **menyalakan kamera (wajah terlihat)** dan mendemonstrasikan **5 bagian wajib** berikut secara runtut (estimasi durasi total: **7–10 menit**).

---

## Persiapan Sebelum Rekam (2 Menit)
1. Nyalakan **Docker Desktop**, pastikan container `nyc-taxi-final-project` berjalan (`docker compose up -d`).
2. Buka 4 tab/jendela siap klik:
   - **Tab 1:** Airflow UI (`http://localhost:8080`, login `airflow`/`airflow`).
   - **Tab 2:** Aplikasi **Discord** di channel webhook alert kamu.
   - **Tab 3:** GitHub Repository (`https://github.com/Kyouji-Prinz/dpw-final-project-nyc-taxi`) & tab **Actions**.
   - **Tab 4:** **VS Code** terbuka pada folder `M15/pengerjaan/` + 4 gambar grafik di `reports/figures/`.

---

## Alur Bicara & Klik Langkah demi Langkah

### Pembukaan (30 detik)
> *"Assalamualaikum / Selamat pagi-siang Pak Isbat. Perkenalkan saya Udi Adhahaska Arta Ananta, NRP 3324600052, kelas 3 Sains Data Terapan B. Hari ini saya akan mendemonstrasikan Final Project Data Processing Workflow berjudul **NYC Yellow Taxi Trip Analytics: Prediksi Durasi Perjalanan & Deteksi Anomali** menggunakan dataset publik resmi NYC TLC Januari 2024."*

---

### Poin 1: Menjalankan Pipeline di Apache Airflow (1,5 menit)
* **Aksi di layar:** Buka **Airflow UI** $\rightarrow$ klik DAG **`nyc_taxi_end_to_end_pipeline`** $\rightarrow$ tunjukkan **Graph View** (5 task berurutan: `ingest_data` $\rightarrow$ `validate_data` $\rightarrow$ `transform_data` $\rightarrow$ `load_warehouse` $\rightarrow$ `run_analytics`) $\rightarrow$ klik tombol **Trigger DAG** dan tunggu hingga semua kotak berubah **hijau (`success`)**.
* **Yang diucapkan:**
  > *"Di sini DAG `nyc_taxi_end_to_end_pipeline` memiliki 5 task modular yang idempotent dan terjadwal `@daily`, tetapi juga bisa dipicu manual. Saat saya trigger, task berjalan berurutan dari ingestion, validasi kontrak data, transformasi, pemuatan Star Schema ke DuckDB, hingga analitik ML dan pengiriman ringkasan ke Discord."*

---

### Poin 2: Data Mentah, Validasi (Karantina), Transformasi, dan Tabel Star Schema DuckDB (2 menit)
* **Aksi di layar:** Buka **VS Code**:
  1. Tunjukkan `reports/data_quality_report.json` (50.000 baris mentah $\rightarrow$ 45.625 valid, **4.375 dikarantina**, pass rate 91,25%).
  2. Tunjukkan `reports/cleaning_impact.json` (sebelum cleaning ada tarif **-$170** dan durasi **1.437 menit / 24 jam**; sesudah cleaning std durasi turun dari 27,15 menit menjadi 11,90 menit).
  3. Tunjukkan `sql/star_schema.sql` dan jalankan 1 perintah query DuckDB di terminal VS Code untuk memperlihatkan tabel `fact_trips` & dimensi:
     ```powershell
     .\.venv\Scripts\python.exe -c "import duckdb; con=duckdb.connect('data/warehouse/nyc_taxi.duckdb'); print(con.execute('SHOW TABLES').fetchall()); print(con.execute('SELECT pickup_zone, COUNT(*) AS trips, ROUND(AVG(trip_duration_minutes),2) AS avg_dur FROM vw_trip_analytics GROUP BY 1 ORDER BY 2 DESC LIMIT 5').df())"
     ```
* **Yang diucapkan:**
  > *"Dari 50.000 sampel data resmi NYC TLC, kontrak data kami menangkap 4.375 baris tidak valid — misalnya penumpang 0/null, jarak 0 mil, tarif negatif -$170, dan durasi 24 jam — lalu mengarantinanya ke `rejected_trips.parquet` lengkap dengan `reject_reason`. Data bersih 45.620 baris kemudian dimuat ke Star Schema DuckDB (`fact_trips`, `dim_date`, `dim_location`, `dim_payment_type`, `dim_rate_code`)."*

---

### Poin 3: Hasil Analisis, Visualisasi, Insight & Keterbatasan (2 menit)
* **Aksi di layar:** Buka 4 gambar di `reports/figures/` secara berurutan + `reports/analytics_summary.json`:
  1. `01_hourly_trip_volume_and_duration.png` (jam sibuk puncak pukul **18:00** dengan 3.253 trip).
  2. `02_top_pickup_zones_revenue.png` (zona tersibuk **Midtown Center**).
  3. `03_duration_prediction_actual_vs_pred.png` (Model `HistGradientBoostingRegressor`: **R² = 0,8059**, **MAE = 3,29 menit**).
  4. `04_anomaly_detection_distance_vs_fare.png` (`IsolationForest`: **913 perjalanan anomali / 2%**).
* **Yang diucapkan:**
  > *"Seluruh visualisasi dan model ini ditarik langsung dari view `vw_trip_analytics` di DuckDB. Model prediksi durasi mencapai R² 0,8059 dengan rata-rata kesalahan hanya 3,29 menit. Keterbatasan dataset ini adalah tip tunai tidak tercatat oleh argometer dan belum ada data cuaca eksternal."*

---

### Poin 4: Memicu Skenario Gagal Aman, Log/Alert Discord, dan Pemulihan (2 menit)
* **Aksi di layar:**
  1. Di Airflow UI, buka **Admin $\rightarrow$ Variables** $\rightarrow$ ubah `simulate_failure` menjadi **`true`** $\rightarrow$ **Save**.
  2. Kembali ke DAG `nyc_taxi_end_to_end_pipeline` $\rightarrow$ klik **Trigger DAG**.
  3. Tunjukkan `validate_data` masuk kuning (`up_for_retry`) lalu merah (`failed`), dan task downstream oranye (`upstream_failed`). Klik tab **Log** pada `validate_data` untuk menunjukkan pesan `SIMULATED FAILURE`.
  4. Buka **Discord**: tunjukkan notifikasi `WARNING` (retry) dan `CRITICAL` (failure) yang langsung masuk!
  5. **Pemulihan (*Recovery*):** Ubah kembali `simulate_failure` menjadi **`false`** $\rightarrow$ **Trigger DAG** ulang $\rightarrow$ tunjukkan seluruh task kembali hijau (`success`) dan alert `INFO` selesai masuk ke Discord.
* **Yang diucapkan:**
  > *"Untuk mendemonstrasikan monitoring dan recovery, saya mengaktifkan variabel `simulate_failure = true`. Task `validate_data` gagal, melakukan retry otomatis, dan langsung mengirim alert WARNING lalu CRITICAL ke Discord kami. Setelah penyebabnya diperbaiki (`simulate_failure = false`) dan dijalankan ulang, pipeline pulih kembali tanpa duplikasi data."*

---

### Poin 5: Hasil Automated Testing & Status CI/CD GitHub Actions (1 menit)
* **Aksi di layar:**
  1. Di terminal VS Code, jalankan:
     ```powershell
     .\.venv\Scripts\black.exe --check src tests dags; .\.venv\Scripts\flake8.exe src tests dags; .\.venv\Scripts\pytest.exe -v
     ```
     Tunjukkan **7 passed** dan 0 error lint.
  2. Buka **GitHub Repository $\rightarrow$ tab Actions**: tunjukkan workflow **`CI-NYC-Taxi-Workflow`** berstatus **centang hijau (`success`)**.
* **Penutup:**
  > *"Seluruh unit test, data quality test, DAG integrity test, serta CI GitHub Actions lulus 100%. Sekian demo Final Project dari saya, terima kasih."*
