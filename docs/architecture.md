# Arsitektur Sistem & Aliran Data (End-to-End)

## 1. Diagram Arsitektur Pipeline End-to-End

```mermaid
flowchart TD
    subgraph Source ["1. Sumber Data Publik (NYC TLC)"]
        S1["yellow_tripdata_2024-01.parquet\n(Sampel 50.000 baris)"]
        S2["taxi_zone_lookup.csv\n(265 Zona NYC)"]
    end

    subgraph Orchestrator ["2. Apache Airflow 2.10.5 (Docker Compose)"]
        T1["Task 1: ingest_data\n(Idempotent + Watermark SHA-256)"]
        T2["Task 2: validate_data\n(Explicit Data Contract)"]
        T3["Task 3: transform_data\n(Dedup + Feature Engineering)"]
        T4["Task 4: load_warehouse\n(DuckDB Star Schema)"]
        T5["Task 5: run_analytics\n(EDA + ML + IsolationForest)"]

        T1 --> T2 --> T3 --> T4 --> T5
    end

    subgraph Storage ["3. Data Layers & Analytical Warehouse"]
        L1[("data/raw/\nParquet + Watermark")]
        L2[("data/quarantine/\nrejected_trips.parquet")]
        L3[("data/processed/\nvalid & transformed Parquet")]
        L4[("data/warehouse/\nnyc_taxi.duckdb (Star Schema)")]
    end

    subgraph Outputs ["4. Luaran Analitik & Monitoring"]
        O1["reports/figures/*.png\n(4 Visualisasi EDA & ML)"]
        O2["reports/*.json\n(DQ, Cleaning Impact, ML Metrics)"]
        O3["Discord Webhook\n(WARNING Retry / CRITICAL Failure / INFO Summary)"]
    end

    S1 & S2 --> T1
    T1 --> L1
    T2 --> L3
    T2 -. "Data Cacat + reject_reason" .-> L2
    T3 --> L3
    T4 --> L4
    L4 --> T5
    T5 --> O1 & O2
    T1 & T2 & T3 & T4 & T5 -. "Airflow Callbacks" .-> O3
```

---

## 2. Desain Dimensional Model (Star Schema — DuckDB)

```mermaid
erDiagram
    fact_trips ||--o{ dim_date : "date_key"
    fact_trips ||--o{ dim_location : "pu_location_id / do_location_id"
    fact_trips ||--o{ dim_payment_type : "payment_type_id"
    fact_trips ||--o{ dim_rate_code : "rate_code_id"

    fact_trips {
        BIGINT trip_id PK
        INTEGER vendor_id
        INTEGER date_key FK
        TIMESTAMP pickup_datetime
        TIMESTAMP dropoff_datetime
        INTEGER pu_location_id FK
        INTEGER do_location_id FK
        INTEGER payment_type_id FK
        INTEGER rate_code_id FK
        INTEGER pickup_hour
        INTEGER is_weekend
        INTEGER is_rush_hour
        INTEGER passenger_count
        DOUBLE trip_distance
        DOUBLE trip_duration_minutes
        DOUBLE speed_mph
        DOUBLE fare_amount
        DOUBLE tip_amount
        DOUBLE tip_percentage
        DOUBLE total_amount
    }

    dim_date {
        INTEGER date_key PK
        DATE full_date
        INTEGER year
        INTEGER month
        INTEGER day
        VARCHAR day_name
        INTEGER is_weekend
    }

    dim_location {
        INTEGER location_id PK
        VARCHAR borough
        VARCHAR zone_name
        VARCHAR service_zone
    }

    dim_payment_type {
        INTEGER payment_type_id PK
        VARCHAR payment_type_name
    }

    dim_rate_code {
        INTEGER rate_code_id PK
        VARCHAR rate_code_name
    }
```

---

## 3. Alur CI/CD & Deployment Berbasis Git

```mermaid
flowchart LR
    Dev["Developer\n(git push / PR)"] --> GH["GitHub Repository\ndpw-final-project-nyc-taxi"]
    GH --> CI["GitHub Actions (ci.yml)\nblack --check -> flake8 -> pytest"]
    CI -- "Gagal" --> Block["PR/Commit Ditolak"]
    CI -- "Lulus" --> Deploy["Docker Compose Reproducible Stack\ndocker compose up -d --build"]
```
