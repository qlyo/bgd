from __future__ import annotations

import argparse
import csv
import json
from pathlib import Path
from typing import Any, Iterator

from src.steam_reviews.config import settings


REQUIRED_COLUMNS = [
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
]


def validate_input_file(input_file: Path) -> None:
    if not input_file.exists():
        raise FileNotFoundError(f"Input file does not exist: {input_file}")

    if input_file.suffix.lower() != ".csv":
        raise ValueError(f"Input file must be a .csv file: {input_file}")

    with input_file.open("r", encoding="utf-8", newline="") as file:
        reader = csv.DictReader(file)
        header = reader.fieldnames or []

    missing_columns = [column for column in REQUIRED_COLUMNS if column not in header]
    if missing_columns:
        raise ValueError(
            "Input CSV is missing required columns: " + ", ".join(missing_columns)
        )


def iter_csv_records(input_file: Path) -> Iterator[dict]:
    csv.field_size_limit(2147483647)

    with input_file.open("r", encoding="utf-8", newline="") as file:
        reader = csv.DictReader(file)
        for row in reader:
            yield {column: row.get(column, "") for column in REQUIRED_COLUMNS}


def build_producer() -> Any:
    from kafka import KafkaProducer

    return KafkaProducer(
        bootstrap_servers=settings.kafka_bootstrap_servers,
        value_serializer=lambda value: json.dumps(value, ensure_ascii=False).encode(
            "utf-8"
        ),
    )


def publish_file(input_file: Path) -> int:
    validate_input_file(input_file)
    producer = build_producer()
    published_count = 0

    try:
        for record in iter_csv_records(input_file):
            producer.send(settings.kafka_topic, value=record).get(timeout=30)
            published_count += 1

        producer.flush()
    finally:
        producer.close()

    return published_count


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Publish Steam review CSV records to Kafka."
    )
    parser.add_argument(
        "--input-file",
        required=True,
        type=Path,
        help="Path to a Steam reviews CSV file.",
    )
    return parser.parse_args()


def main() -> None:
    args = parse_args()
    try:
        published_count = publish_file(args.input_file)
    except (FileNotFoundError, ValueError) as exc:
        raise SystemExit(f"Error: {exc}") from exc

    print(
        f"Published {published_count} records to Kafka topic "
        f"{settings.kafka_topic} using {settings.kafka_bootstrap_servers}"
    )


if __name__ == "__main__":
    main()
