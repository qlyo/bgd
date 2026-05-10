FROM apache/airflow:2.9.3

USER root

RUN apt-get update \
    && apt-get install -y --no-install-recommends openjdk-17-jre-headless git \
    && apt-get clean \
    && rm -rf /var/lib/apt/lists/*

USER airflow

RUN pip install --no-cache-dir \
    "dbt-core" \
    "dbt-postgres" \
    "kafka-python==2.0.*" \
    "pyspark==4.1.1"
