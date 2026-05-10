# Steam Reviews Big Data ETL Pipeline

This is a university Big Data / ETL project for processing Steam review data from the Kaggle `kieranpoc/steam-reviews` dataset.

The current main pipeline uses Docker Compose, PostgreSQL, Kafka, Spark, dbt and Airflow. It follows a simple medallion-style flow:

- Bronze: raw ingested review records in PostgreSQL
- Silver: cleaned and typed review-level records
- Gold: aggregated analytical models

The project is intended for local development and demonstration. It is not production infrastructure.

## Current Main Pipeline

The main orchestration path is Airflow + Kafka + Spark + dbt:

```text
CSV file in data/inbox/
-> Airflow DAG steam_reviews_kafka_pipeline
-> Python Kafka producer
-> Kafka topic steam_reviews_raw
-> Spark job reads Kafka messages
-> Spark writes/upserts Bronze raw_steam_reviews
-> dbt builds Silver/Gold
```

The Airflow DAG is scheduled every 5 minutes:

```python
schedule="*/5 * * * *"
catchup=False
```

The DAG tasks are:

1. wait for a CSV file in `data/inbox/`
2. select the latest CSV file
3. publish CSV rows to Kafka
4. run the Spark Bronze-from-Kafka job
5. run dbt

## Dataset

Source dataset:

```text
https://www.kaggle.com/datasets/kieranpoc/steam-reviews/data
```

The Kafka producer expects CSV files compatible with the Steam Reviews dataset columns, including:

- `recommendationid`
- `appid`
- `game`
- `author_steamid`
- `review`
- `timestamp_created`
- `voted_up`
- `votes_up`
- `votes_funny`
- `written_during_early_access`

The CSV files used by the Airflow pipeline should be placed in:

```text
data/inbox/
```

## Tech Stack

- Docker Compose
- PostgreSQL
- Kafka
- Spark / PySpark
- dbt
- Airflow
- Python
- Dagster, kept as an alternative/legacy orchestration path

## Docker Services

The local Docker Compose setup contains:

- `postgres_db`: project PostgreSQL database
- `kafka`: single-node local Kafka broker
- `airflow_postgres`: Airflow metadata database
- `airflow_webserver`: Airflow UI and runtime image
- `airflow_scheduler`: Airflow scheduler

Kafka is single-node and local-only. Spark runs locally inside the Airflow container; there is no separate Spark cluster.

## Environment

Project settings are loaded from `.env` through `src/steam_reviews/config.py`.

Important variables:

- `DB_HOST`
- `DB_PORT`
- `DB_NAME`
- `DB_USER`
- `DB_PASSWORD`
- `KAFKA_BOOTSTRAP_SERVERS`
- `KAFKA_TOPIC`

From the host, Kafka defaults to:

```text
localhost:9092
```

Inside Docker, Airflow uses:

```text
KAFKA_BOOTSTRAP_SERVERS=kafka:29092
DB_HOST=postgres_db
KAFKA_TOPIC=steam_reviews_raw
```

## Running The Main Pipeline

Build the Airflow image:

```bash
docker compose build airflow_webserver airflow_scheduler
```

Start the services:

```bash
docker compose up -d postgres_db kafka airflow_postgres airflow_webserver airflow_scheduler
```

Check containers:

```bash
docker compose ps
```

Check Kafka:

```bash
docker compose exec kafka kafka-topics.sh --bootstrap-server localhost:9092 --list
```

Create the Kafka topic if needed:

```bash
docker compose exec kafka kafka-topics.sh --bootstrap-server localhost:9092 --create --topic steam_reviews_raw --partitions 1 --replication-factor 1
```

Check Airflow:

```bash
curl http://localhost:8080/health
```

Open the Airflow UI:

```text
http://localhost:8080
```

Default local Airflow credentials:

```text
airflow / airflow
```

Unpause and trigger the DAG:

```bash
docker compose exec airflow_webserver airflow dags unpause steam_reviews_kafka_pipeline
docker compose exec airflow_webserver airflow dags trigger steam_reviews_kafka_pipeline
```

Check DAG runs:

```bash
docker compose exec airflow_webserver airflow dags list-runs -d steam_reviews_kafka_pipeline
```

Check task states for a run:

```bash
docker compose exec airflow_webserver airflow tasks states-for-dag-run steam_reviews_kafka_pipeline <run_id>
```

## Manual Component Commands

Run the CSV Kafka producer from the host:

```bash
python -m src.steam_reviews.kafka.producer --input-file data/inbox/example_steam_reviews.csv
```

Run the Spark Bronze-from-Kafka job inside Airflow:

```bash
docker compose exec airflow_webserver bash -lc 'cd /opt/airflow && python -m src.steam_reviews.spark_jobs.run_bronze_from_kafka'
```

Compile dbt:

```bash
docker compose exec airflow_webserver bash -lc 'cd /opt/airflow/dbt/steam_reviews_dbt && dbt compile --profiles-dir /opt/airflow/dbt'
```

Run only the Silver dbt model:

```bash
docker compose exec airflow_webserver bash -lc 'cd /opt/airflow/dbt/steam_reviews_dbt && dbt run --profiles-dir /opt/airflow/dbt --select silver_steam_reviews'
```

## dbt Incremental Silver Model

The Silver model is incremental to avoid rebuilding the full Bronze table after small CSV ingestions.

Current Silver dbt settings:

```python
unique_key='recommendationid'
incremental_strategy='append'
on_schema_change='ignore'
```

The incremental SQL also uses a `NOT EXISTS` filter against the existing `silver_steam_reviews` table, so only new `recommendationid` values are selected for append.

This is simple and useful for small incremental loads. It also means existing Silver rows are not updated by dbt. If an existing `recommendationid` changes in Bronze, this append-only model will not update the Silver row.

## Dagster Path

The repository still contains a Dagster orchestration path in:

```text
src/steam_reviews/dagster_pipeline/
```

This path runs the older file-based Spark Bronze job and then dbt. It is kept as an alternative/legacy orchestration option, while the current main focus is the Airflow + Kafka pipeline.

## Project Structure

```text
bgd/
├── airflow/dags/
│   └── steam_reviews_kafka_pipeline.py
├── dbt/
│   ├── profiles.yml
│   └── steam_reviews_dbt/
│       └── models/
├── docker/
│   └── airflow/Dockerfile
├── init_scripts/
├── scripts/
├── src/steam_reviews/
│   ├── config.py
│   ├── dagster_pipeline/
│   ├── kafka/
│   │   └── producer.py
│   └── spark_jobs/
│       ├── run_bronze_job.py
│       └── run_bronze_from_kafka.py
├── data/
│   └── inbox/
├── docker-compose.yml
├── requirements.txt
└── README.md
```

## Known Limitations

- Files are not moved out of `data/inbox/` after processing, so the same CSV may be picked up again by a later scheduled Airflow run.
- Kafka is a single-node local broker.
- Spark runs locally inside the Airflow container.
- The dbt Silver model is append-only and optimized for new records, not updates to existing records.
- Gold models may require schema alignment with the current Silver column names before they should be treated as fully stable.
- The setup is designed for a university project and local demonstration, not production use.
