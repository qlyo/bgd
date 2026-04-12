from pathlib import Path
import subprocess

from dagster import asset, MaterializeResult


ROOT_DIR = Path(__file__).resolve().parents[3]
DBT_PROJECT_DIR = ROOT_DIR / "dbt" / "steam_reviews_dbt"
DBT_PROFILES_DIR = ROOT_DIR / "dbt"


@asset(group_name="bronze")
def bronze_reviews() -> MaterializeResult:
    subprocess.run(
        ["python", "-m", "src.steam_reviews.spark_jobs.run_bronze_job"],
        check=True,
        cwd=ROOT_DIR,
    )
    return MaterializeResult(metadata={"layer": "bronze"})


@asset(deps=[bronze_reviews], group_name="transform")
def dbt_build() -> MaterializeResult:
    subprocess.run(
        [
            "dbt",
            "build",
            "--project-dir",
            str(DBT_PROJECT_DIR),
            "--profiles-dir",
            str(DBT_PROFILES_DIR),
        ],
        check=True,
        cwd=ROOT_DIR,
    )
    return MaterializeResult(metadata={"layer": "silver_gold"})