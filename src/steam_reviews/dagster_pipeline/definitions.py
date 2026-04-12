from dagster import Definitions

from src.steam_reviews.dagster_pipeline.assets import bronze_reviews, dbt_build


defs = Definitions(
    assets=[
        bronze_reviews,
        dbt_build,
    ]
)