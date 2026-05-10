from __future__ import annotations

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StringType, StructField, StructType
from pyspark.sql.window import Window

from src.steam_reviews.config import settings
from src.steam_reviews.spark_jobs.run_bronze_job import (
    TARGET_COLUMNS,
    ensure_staging_and_constraint,
    upsert_staging_to_bronze,
    write_to_staging,
)


BRONZE_INPUT_COLUMNS = [
    column for column in TARGET_COLUMNS if column not in {"load_type", "source_file"}
]


def build_spark() -> SparkSession:
    packages = ",".join(
        [
            settings.spark_jdbc_package,
            settings.spark_kafka_package,
        ]
    )

    return (
        SparkSession.builder.appName(f"{settings.spark_app_name}-kafka")
        .config("spark.jars.packages", packages)
        .getOrCreate()
    )


def read_kafka_messages(spark: SparkSession) -> DataFrame:
    return (
        spark.read.format("kafka")
        .option("kafka.bootstrap.servers", settings.kafka_bootstrap_servers)
        .option("subscribe", settings.kafka_topic)
        .option("startingOffsets", "earliest")
        .option("endingOffsets", "latest")
        .load()
    )


def bronze_message_schema() -> StructType:
    return StructType(
        [
            StructField(column, StringType(), nullable=True)
            for column in BRONZE_INPUT_COLUMNS
        ]
    )


def normalize_kafka_reviews(df: DataFrame) -> DataFrame:
    parsed = (
        df.select(
            F.from_json(F.col("value").cast("string"), bronze_message_schema()).alias(
                "record"
            ),
            F.col("topic"),
            F.col("partition"),
            F.col("offset"),
            F.col("timestamp").alias("kafka_timestamp"),
        )
        .select("record.*", "topic", "partition", "offset", "kafka_timestamp")
        .filter(F.col("recommendationid").isNotNull())
    )

    normalized = parsed.select(
        F.col("recommendationid").cast("long").alias("recommendationid"),
        F.col("appid").cast("long").alias("appid"),
        F.col("game").cast("string").alias("game"),
        F.col("author_steamid").cast("string").alias("author_steamid"),
        F.col("author_num_games_owned").cast("int").alias("author_num_games_owned"),
        F.col("author_num_reviews").cast("int").alias("author_num_reviews"),
        F.col("author_playtime_forever").cast("int").alias("author_playtime_forever"),
        F.col("author_playtime_last_two_weeks")
        .cast("int")
        .alias("author_playtime_last_two_weeks"),
        F.col("author_playtime_at_review")
        .cast("int")
        .alias("author_playtime_at_review"),
        F.col("author_last_played").cast("long").alias("author_last_played"),
        F.col("language").cast("string").alias("language"),
        F.col("review").cast("string").alias("review"),
        F.col("timestamp_created").cast("long").alias("timestamp_created"),
        F.col("timestamp_updated").cast("long").alias("timestamp_updated"),
        F.col("voted_up").cast("boolean").alias("voted_up"),
        F.col("votes_up").cast("int").alias("votes_up"),
        F.col("votes_funny").cast("int").alias("votes_funny"),
        F.col("weighted_vote_score").cast("double").alias("weighted_vote_score"),
        F.col("comment_count").cast("int").alias("comment_count"),
        F.col("steam_purchase").cast("boolean").alias("steam_purchase"),
        F.col("received_for_free").cast("boolean").alias("received_for_free"),
        F.col("written_during_early_access")
        .cast("boolean")
        .alias("written_during_early_access"),
        F.col("hidden_in_steam_china").cast("boolean").alias("hidden_in_steam_china"),
        F.col("steam_china_location").cast("string").alias("steam_china_location"),
        F.lit(settings.load_type).alias("load_type"),
        F.concat(
            F.lit("kafka://"),
            F.col("topic"),
            F.lit("/partition="),
            F.col("partition").cast("string"),
            F.lit("/offset="),
            F.col("offset").cast("string"),
        ).alias("source_file"),
        F.col("kafka_timestamp"),
        F.col("offset"),
    )

    window = Window.partitionBy("recommendationid").orderBy(
        F.col("kafka_timestamp").desc_nulls_last(),
        F.col("offset").desc_nulls_last(),
    )

    return (
        normalized.withColumn("row_num", F.row_number().over(window))
        .filter(F.col("row_num") == 1)
        .drop("row_num", "kafka_timestamp", "offset")
    )


def main() -> None:
    spark = build_spark()
    try:
        kafka_df = read_kafka_messages(spark)
        bronze_df = normalize_kafka_reviews(kafka_df)
        ensure_staging_and_constraint()
        write_to_staging(bronze_df)
        upsert_staging_to_bronze()
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
