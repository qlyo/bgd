#!/usr/bin/env bash
set -euo pipefail

export DBT_PROFILES_DIR=dbt

python -m src.steam_reviews.spark_jobs.run_bronze_job
dbt build --project-dir dbt/steam_reviews_dbt --profiles-dir dbt