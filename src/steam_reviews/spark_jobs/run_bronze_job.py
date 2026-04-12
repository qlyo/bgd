from __future__ import annotations

from pyspark.sql import SparkSession, DataFrame
from pyspark.sql import functions as F
from pyspark.sql.window import Window
import psycopg2

from src.steam_reviews.config import settings


TARGET_COLUMNS = [
    "recommendationid",
    "appid",
    "game",
    "author_steamid",
    "author_num_games_owned",
    "author_num_reviews",
    "author_playtime_forever",
    "author_playtime_last_two_weeks",
    "author_playtime_at_review",
    "author_last_played",
    "language",
    "review",
    "timestamp_created",
    "timestamp_updated",
    "voted_up",
    "votes_up",
    "votes_funny",
    "weighted_vote_score",
    "comment_count",
    "steam_purchase",
    "received_for_free",
    "written_during_early_access",
    "hidden_in_steam_china",
    "steam_china_location",
    "load_type",
    "source_file",
]


def build_spark() -> SparkSession:
    return (
        SparkSession.builder.appName(settings.spark_app_name)
        .config("spark.jars.packages", settings.spark_jdbc_package)
        .getOrCreate()
    )


def read_raw_reviews(spark: SparkSession) -> DataFrame:
    return (
        spark.read.option("recursiveFileLookup", "true")
        .json(settings.raw_reviews_glob)
    )


def normalize_reviews(df: DataFrame) -> DataFrame:
    normalized = (
        df.withColumn("source_file", F.input_file_name())
        .select(
            F.col("recommendationid").cast("long").alias("recommendationid"),
            F.col("appid").cast("long").alias("appid"),
            F.col("game").cast("string").alias("game"),
            F.col("author.steamid").cast("string").alias("author_steamid"),
            F.col("author.num_games_owned").cast("int").alias("author_num_games_owned"),
            F.col("author.num_reviews").cast("int").alias("author_num_reviews"),
            F.col("author.playtime_forever").cast("int").alias("author_playtime_forever"),
            F.col("author.playtime_last_two_weeks").cast("int").alias("author_playtime_last_two_weeks"),
            F.col("author.playtime_at_review").cast("int").alias("author_playtime_at_review"),
            F.col("author.last_played").cast("long").alias("author_last_played"),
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
            F.col("written_during_early_access").cast("boolean").alias("written_during_early_access"),
            F.col("hidden_in_steam_china").cast("boolean").alias("hidden_in_steam_china"),
            F.col("steam_china_location").cast("string").alias("steam_china_location"),
            F.lit(settings.load_type).alias("load_type"),
            F.col("source_file").cast("string").alias("source_file"),
        )
        .filter(F.col("recommendationid").isNotNull())
    )

    window = Window.partitionBy("recommendationid").orderBy(
        F.col("timestamp_updated").desc_nulls_last(),
        F.col("timestamp_created").desc_nulls_last(),
    )

    deduped = (
        normalized.withColumn("row_num", F.row_number().over(window))
        .filter(F.col("row_num") == 1)
        .drop("row_num")
    )

    return deduped


def ensure_staging_and_constraint() -> None:
    with psycopg2.connect(
        host=settings.db_host,
        port=settings.db_port,
        dbname=settings.db_name,
        user=settings.db_user,
        password=settings.db_password,
    ) as conn:
        with conn.cursor() as cur:
            cur.execute(
                """
                CREATE TABLE IF NOT EXISTS raw_steam_reviews_stg
                (LIKE raw_steam_reviews INCLUDING DEFAULTS);

                CREATE UNIQUE INDEX IF NOT EXISTS ux_raw_steam_reviews_recommendationid
                ON raw_steam_reviews (recommendationid);

                TRUNCATE TABLE raw_steam_reviews_stg;
                """
            )
        conn.commit()


def write_to_staging(df: DataFrame) -> None:
    (
        df.select(*TARGET_COLUMNS)
        .write.format("jdbc")
        .option("url", settings.jdbc_url)
        .option("dbtable", "raw_steam_reviews_stg")
        .option("user", settings.db_user)
        .option("password", settings.db_password)
        .option("driver", "org.postgresql.Driver")
        .mode("append")
        .save()
    )


def upsert_staging_to_bronze() -> None:
    update_assignments = ",\n".join(
        [
            f"{column} = EXCLUDED.{column}"
            for column in TARGET_COLUMNS
            if column != "recommendationid"
        ]
    )

    insert_columns = ",\n    ".join(TARGET_COLUMNS)

    with psycopg2.connect(
        host=settings.db_host,
        port=settings.db_port,
        dbname=settings.db_name,
        user=settings.db_user,
        password=settings.db_password,
    ) as conn:
        with conn.cursor() as cur:
            cur.execute(
                f"""
                INSERT INTO raw_steam_reviews (
                    {insert_columns}
                )
                SELECT
                    {insert_columns}
                FROM raw_steam_reviews_stg
                ON CONFLICT (recommendationid)
                DO UPDATE SET
                    {update_assignments};

                TRUNCATE TABLE raw_steam_reviews_stg;
                """
            )
        conn.commit()


def main() -> None:
    spark = build_spark()
    try:
        raw_df = read_raw_reviews(spark)
        bronze_df = normalize_reviews(raw_df)
        ensure_staging_and_constraint()
        write_to_staging(bronze_df)
        upsert_staging_to_bronze()
    finally:
        spark.stop()


if __name__ == "__main__":
    main()