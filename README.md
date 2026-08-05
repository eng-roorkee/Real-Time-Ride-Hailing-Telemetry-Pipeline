# Real-Time Ride-Hailing Telemetry Pipeline

This project of data engineering. It simulates a ride-hailing platform and streams telemetry events into Kafka, then consumes and indexes them into Elasticsearch.

## Project Overview

The current implementation includes:

- `dags/log_producer.py`: produces synthetic ride-hailing telemetry events to Kafka.
- `dags/logs_processing_pipeline.py`: consumes Kafka messages, validates and deduplicates events, indexes clean events into Elasticsearch, and routes malformed deliveries to a dead-letter index.

This pipeline is designed to showcase the following portfolio-worthy skills:

- Real-time streaming using Kafka
- Synthetic domain-specific event generation for ride-hailing / logistics
- Dirty-data handling with malformed payload injection
- Duplicate event detection and deduplication
- Elasticsearch indexing with a main index plus DLQ index
- Configurable AWS Secrets Manager / `.env` support for Kafka and Elasticsearch credentials

## Architecture

1. **Producer**: generates ride-hailing events such as `driver_ping`, `trip_request`, `trip_accepted`, and `trip_completed`.
2. **Kafka Topic**: defaults to `ride_hailing_telemetry`.
3. **Consumer / Indexer**: reads from Kafka, validates JSON payloads, deduplicates on `event_id`, and writes clean records to Elasticsearch.
4. **Dead-Letter Queue**: malformed or invalid messages are written to an Elasticsearch DLQ index.

## Files

- `dags/log_producer.py`
  - `produce_ride_events()` publishes JSON telemetry to Kafka.
  - payloads include `driver_id`, `rider_id`, `latitude`, `longitude`, `city_zone`, `vehicle_type`, `trip_status`, `fare_usd`, and `distance_km`.
  - corrupt payload injection simulates real-world dirty data.

- `dags/logs_processing_pipeline.py`
  - `consume_and_index_logs()` reads from Kafka and validates payloads.
  - clean events are indexed into `ride_hailing_telemetry` by default.
  - malformed events are indexed into `ride_hailing_telemetry_dlq`.
  - deduplication is implemented using `event_id`.

## Configuration

This project supports both environment variables and AWS Secrets Manager.

### Environment variables

Create a `.env` file in the repo root with the following values:

```env
KAFKA_BOOTSTRAP_SERVERS=<bootstrap_servers>
KAFKA_SALS_USERNAME=<sasl_username>
KAFKA_SALS_PASSWORD=<sasl_password>
ELASTICSEARCH_URL=<elasticsearch_url>
ELASTICSEARCH_API_KEY=<elasticsearch_api_key>
AWS_SECRET_NAME=mic_secrets_v1
KAFKA_TOPIC=ride_hailing_telemetry
ES_INDEX=ride_hailing_telemetry
ES_DLQ_INDEX=ride_hailing_telemetry_dlq
```

### AWS Secrets Manager

If you prefer not to use `.env`, the code will fall back to AWS Secrets Manager using the secret named by `AWS_SECRET_NAME` (default `mic_secrets_v1`).

Expected secret keys:

- `KAFKA_BOOTSTRAP_SERVERS` or `KAFKA_BOOTSTRAP_SERVER` or `bootstrap.servers`
- `KAFKA_SALS_USERNAME` or `KAFKA_SASL_USERNAME` or `sasl.username`
- `KAFKA_SALS_PASSWORD` or `KAFKA_SASL_PASSWORD` or `sasl.password`
- `ELASTICSEARCH_URL`
- `ELASTICSEARCH_API_KEY`

## Running Locally

### Producer

```bash
python dags/log_producer.py
```

This sends synthetic ride-hailing events to Kafka.

### Consumer / Indexer

```bash
python dags/logs_processing_pipeline.py
```

This reads events from Kafka, validates them, and indexes them into Elasticsearch.

## Airflow Integration

The DAG definitions are currently commented out in both `dags/log_producer.py` and `dags/logs_processing_pipeline.py`.

To enable Airflow scheduling, uncomment the DAG blocks and configure Airflow with your environment or `docker-compose.yaml`.

## Portfolio Highlights

Use this pipeline to demonstrate:

- a realistic ride-hailing / logistics streaming use case
- custom telemetry data generation rather than generic datasets
- dirty data and dead-letter handling
- deduplication and idempotent indexing
- external configuration via `.env` or AWS Secrets Manager

## Next Enhancements

This repository now includes a complete real-time architecture for ride-hailing telemetry.

Implemented features:

- Streamlit dashboard at `streamlit_app.py` for live vehicle density, surge metrics, and PostgreSQL KPI serving
- Apache Spark Streaming enrichment via `spark/ride_hailing_enrichment.py`
- Avro schema enforcement using `schemas/ride_hailing_event.avsc` and fastavro serialization
- Confluent Schema Registry support with `schemas/register_schema.py`
- PostgreSQL KPI serving layer via `scripts/write_kpis_to_postgres.py`
- Docker Compose stack in `docker-compose.yml` for Kafka, Schema Registry, Elasticsearch, PostgreSQL, Streamlit, Airflow, Spark, and KPI writer

### How to run the full stack

From the repository root:

```bash
docker-compose up --build
```

### New files

- `docker-compose.yml`
- `streamlit_app.py`
- `spark/ride_hailing_enrichment.py`
- `spark/Dockerfile`
- `schemas/ride_hailing_event.avsc`
- `schemas/register_schema.py`
- `scripts/write_kpis_to_postgres.py`

---
