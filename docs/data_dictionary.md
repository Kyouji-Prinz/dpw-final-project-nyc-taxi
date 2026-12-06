# Data Dictionary & Dokumentasi Sumber Data

## 1. Metadata Sumber Data Resmi
| Atribut | Keterangan |
|---|---|
| **Nama Dataset** | NYC TLC Yellow Taxi Trip Records + Taxi Zone Lookup Table |
| **Penerbit / Pemilik** | New York City Taxi and Limousine Commission (NYC TLC) |
| **URL Trip Data** | https://d37ci6vzurychx.cloudfront.net/trip-data/yellow_tripdata_2024-01.parquet |
| **URL Zone Lookup** | https://d37ci6vzurychx.cloudfront.net/misc/taxi_zone_lookup.csv |
| **Lisensi / Ketentuan** | NYC Open Data Public Terms of Use (bebas diakses publik, non-PII) |
| **Tanggal Akses / Unduh** | 6 Desember 2026 |
| **Periode Data** | Januari 2024 (2.964.624 baris penuh; sampel deterministik 50.000 baris `random_state=42`) |
| **Unit Observasi** | 1 baris = 1 perjalanan taksi kuning (*Yellow Taxi trip*) |

### Keterbatasan Dataset
1. **Tip Tunai Tidak Tercatat:** Kolom `tip_amount` hanya terisi otomatis untuk pembayaran kartu kredit (`payment_type = 1`); pembayaran tunai (`payment_type = 2`) selalu tercatat `0.0`.
2. **Missing Passenger Count:** Sebagian rekaman memiliki `passenger_count` bernilai `NaN` atau `0` karena input manual pengemudi.
3. **Tanpa Fitur Eksternal:** Tidak menyertakan kondisi cuaca, hari libur khusus, atau kemacetan lalu lintas real-time.

---

## 2. Explicit Data Contract (`src/validation/data_contract.py`)

| Kolom Wajib | Tipe | Aturan Kualitas (Valid Range) | Alasan Karantina (`reject_reason`) |
|---|---|---|---|
| `tpep_pickup_datetime` | Timestamp | Tidak boleh null | `null_timestamp` |
| `tpep_dropoff_datetime` | Timestamp | Tidak null; `dropoff > pickup`; durasi `1.0 – 180.0` menit | `invalid_duration` |
| `passenger_count` | Integer | `1 <= passenger_count <= 6` | `invalid_passenger_count` |
| `trip_distance` | Float | `0.1 <= trip_distance <= 100.0` mil | `invalid_trip_distance` |
| `fare_amount` | Float | `$2.50 <= fare_amount <= $500.00` | `invalid_fare_amount` |
| `total_amount` | Float | `$2.50 <= total_amount <= $1,000.00` | `invalid_total_amount` |
| `PULocationID`, `DOLocationID` | Integer | `1 <= LocationID <= 265` | `invalid_location_id` |

Selain kontrak di atas, tahap transformasi (`src/transformation/transform_trips.py`) menghapus duplikasi berdasarkan natural key dan memfilter outlier kecepatan fisik (`speed_mph <= 0.5` atau `speed_mph > 80.0` mph).

---

## 3. Kamus Fitur Hasil Transformasi & Star Schema (`fact_trips`)

| Kolom | Tipe DuckDB | Deskripsi |
|---|---|---|
| `trip_id` | `BIGINT` | Surrogate primary key perjalanan |
| `date_key` | `INTEGER` | Foreign key ke `dim_date` format `YYYYMMDD` |
| `pu_location_id` / `do_location_id` | `INTEGER` | Foreign key ke `dim_location` (zona jemput & turun) |
| `payment_type_id` | `INTEGER` | Foreign key ke `dim_payment_type` |
| `rate_code_id` | `INTEGER` | Foreign key ke `dim_rate_code` |
| `trip_duration_minutes` | `DOUBLE` | Target prediksi ML: `(dropoff - pickup)` dalam menit |
| `speed_mph` | `DOUBLE` | Kecepatan rata-rata perjalanan (`trip_distance / (duration / 60)`) |
| `pickup_hour` | `INTEGER` | Jam penjemputan (0–23) |
| `is_weekend` | `INTEGER` | Indikator akhir pekan (`1` = Sabtu/Minggu, `0` = Hari kerja) |
| `is_rush_hour` | `INTEGER` | Indikator jam sibuk hari kerja (07–09 & 16–19) |
| `tip_percentage` | `DOUBLE` | Persentase tip terhadap `fare_amount` |
