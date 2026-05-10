import os
from dataclasses import dataclass

from dotenv import load_dotenv

load_dotenv()


@dataclass(frozen=True)
class Settings:
    db_host: str = os.getenv("DB_HOST", "localhost")
    db_port: int = int(os.getenv("DB_PORT", "5432"))
    db_name: str = os.getenv("DB_NAME", "steam_review_db")
    db_user: str = os.getenv("DB_USER", "admin")
    db_password: str = os.getenv("DB_PASSWORD", "admin123")

    raw_reviews_glob: str = os.getenv("RAW_REVIEWS_GLOB", "data/split/**/*.json")
    load_type: str = os.getenv("LOAD_TYPE", "incremental")

    kafka_bootstrap_servers: str = os.getenv(
        "KAFKA_BOOTSTRAP_SERVERS",
        "localhost:9092",
    )
    kafka_topic: str = os.getenv("KAFKA_TOPIC", "steam_reviews_raw")

    spark_app_name: str = os.getenv("SPARK_APP_NAME", "steam-reviews-bronze-job")
    spark_jdbc_package: str = os.getenv(
        "SPARK_JDBC_PACKAGE",
        "org.postgresql:postgresql:42.7.10",
    )
    spark_kafka_package: str = os.getenv(
        "SPARK_KAFKA_PACKAGE",
        "org.apache.spark:spark-sql-kafka-0-10_2.13:4.1.1",
    )

    @property
    def jdbc_url(self) -> str:
        return f"jdbc:postgresql://{self.db_host}:{self.db_port}/{self.db_name}"


settings = Settings()
