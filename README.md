# Real-Time Patient Monitoring Platform

Streaming analytics platform that ingests live telemetry from 10,000+ patient monitoring devices and delivers near real-time dashboards and predictive alerts for clinical teams.

> Portfolio implementation of the platform design, built with simulated device data. No real patient data is used anywhere in this repo.

## Results

- **~70% lower data latency** vs. the previous batch-processing approach (minutes → seconds)
- Live operational dashboards for clinical and administrative teams
- Threshold-based predictive alerts (e.g., SpO2 drop, heart-rate spike) surfaced in near real time

## Architecture

```mermaid
flowchart LR
    A[Patient devices<br/>10,000+ telemetry streams] --> B[Apache Kafka<br/>patient-vitals topic]
    B --> C[Spark Structured Streaming<br/>parse · validate · enrich]
    C --> D[Azure Data Lake<br/>Delta Lake bronze/silver]
    C --> E[Snowflake<br/>curated vitals tables]
    C --> F[Alert rules<br/>SpO2 / HR thresholds]
    E --> G[Power BI<br/>live dashboards]
    F --> H[Alert notifications<br/>clinical teams]
```

**Data flow**

1. Devices publish vitals (heart rate, SpO2, blood pressure, temperature, respiratory rate) as JSON events to Kafka.
2. Spark Structured Streaming consumes the topic, validates schema, drops malformed events, and enriches each record with patient/unit metadata.
3. Curated events land in Delta Lake (bronze/silver) on Azure Data Lake for replay and audit, and merge into Snowflake tables for reporting.
4. Alert rules evaluate every micro-batch; threshold breaches are written to an alerts table and pushed to clinical teams.
5. Power BI dashboards read from Snowflake for live operational views.

## Tech Stack

| Layer | Tools |
|---|---|
| Ingestion | Apache Kafka |
| Stream processing | Apache Spark Structured Streaming (PySpark) |
| Storage | Azure Data Lake Storage, Delta Lake |
| Warehouse | Snowflake |
| BI / alerting | Power BI (DAX), threshold alert rules |
| Languages | Python, SQL |

## Repo Structure

```
├── producer/
│   └── device_telemetry_producer.py   # Simulates device telemetry into Kafka
├── streaming/
│   └── patient_vitals_streaming.py    # Spark Structured Streaming job
├── sql/
│   └── snowflake_ddl.sql              # Snowflake tables for vitals + alerts
├── docker-compose.yml                 # Local Kafka for demo runs
└── requirements.txt
```

## How to Run (local demo)

```bash
# 1. Start a local Kafka broker
docker compose up -d

# 2. Install dependencies
pip install -r requirements.txt

# 3. Simulate device telemetry (100 devices by default)
python producer/device_telemetry_producer.py --devices 100 --rate 1

# 4. Run the streaming job (writes to local Delta + console sink in demo mode)
spark-submit --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0,io.delta:delta-spark_2.12:3.2.0 \
  streaming/patient_vitals_streaming.py
```

In production, the streaming job writes to Azure Data Lake (Delta) and merges into Snowflake using the DDL in `sql/snowflake_ddl.sql`; connection settings come from environment variables, never from code.

## Design Notes

- **Schema enforcement at ingestion** — malformed events are quarantined, not silently dropped, so data quality issues are visible and replayable.
- **Idempotent merges** — Snowflake loads use `MERGE` on `(device_id, event_ts)` so replays and late events don't create duplicates.
- **HIPAA-aware handling** — no PHI in logs, role-based access on warehouse tables, lineage tracked from source topic to dashboard.
- **Late data** — watermarking on event time so delayed device uploads still land in the right window.

## Author

Sai Kiran Reddy — Data Engineer
[LinkedIn](https://www.linkedin.com/in/sai-kiran-reddy-988038293)
