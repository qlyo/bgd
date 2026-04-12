# Steam Reviews ELT Pipeline

## How to Run

1. Set up the `.env` file.
2. Install dependencies from `requirements.txt`.
3. Start Docker Compose.
4. Run `python scripts/run_init.py`.

## 1. Project Overview

This project analyzes whether games reviewed during Early Access attract players who stay engaged with the game over time, or whether they are more likely to leave quickly after initial contact.

The analysis compares reviews written during Early Access with reviews written after the official release. Besides review sentiment, the project uses selected `author_*` columns to approximate player engagement and post-review activity.

The pipeline follows a lightweight ELT architecture built with Python, PostgreSQL, Docker, and SQL.

## 2. Analytical Goal

The main goal of the project is to understand how the Early Access phase affects:

- player sentiment toward a game,
- player engagement at the moment of writing a review,
- player activity after writing a review.

The project is not limited to loading raw data into a database. It also transforms review-level data into meaningful analytical features and game-level metrics.

## 3. Research Questions

1. Are Early Access reviews more positive or more negative than post-release reviews?
2. Do players reviewing games during Early Access show stronger post-review engagement than players reviewing after release?
3. Do Early Access games have lower bounce rates and higher retained-player shares than post-release reviews?

## 4. Dataset

Source: Kaggle Steam Reviews dataset

Dataset link:  
`https://www.kaggle.com/datasets/kieranpoc/steam-reviews/data`

Main input file:
- `all_reviews.csv`

The dataset contains review-level records with fields such as:

- game identifiers,
- review text,
- timestamps,
- recommendation outcome,
- author activity and playtime metrics.

## 5. Tech Stack

- Python
- PostgreSQL
- Docker
- SQLAlchemy
- Kaggle API

## 6. Architecture

The project follows a medallion-style ELT architecture with three main layers:

- Bronze - raw ingested data with ingestion metadata
- Silver - cleaned and typed review-level data with engineered features
- Gold - two aggregated analytical tables for final business analysis

The Gold layer contains two final outputs:

- `gold_early_access_sentiment` - focused on review sentiment and game reception
- `gold_early_access_engagement` - focused on player behavior and retention-like activity

### High-Level Data Flow

```mermaid
flowchart LR
    A[Kaggle API] --> B[data/all_reviews.csv]
    B --> C[split_data.py]
    C --> D[data/history_load.csv]
    C --> E[data/incremental_load.csv]
    D --> F[stg_steam_reviews]
    E --> F
    F --> G[raw_steam_reviews]
    G --> H[silver_steam_reviews]
    H --> I[gold_early_access_sentiment]
    H --> J[gold_early_access_engagement]
```

### ERD

```mermaid
erDiagram
    STG_STEAM_REVIEWS {
        text recommendationid
        text appid
        text game
        text author_steamid
        text review
        text timestamp_created
    }

    RAW_STEAM_REVIEWS {
        text recommendationid PK
        text appid
        text game
        text author_steamid
        text review
        text load_type
        text source_file
        timestamp ingested_at
    }

    SILVER_STEAM_REVIEWS {
        text recommendationid PK
        int app_id
        text app_name
        bigint author_steamid
        int author_num_games_owned
        int author_num_reviews
        numeric playtime_forever_hours
        numeric playtime_at_review_hours
        numeric post_review_playtime_hours
        boolean early_access
        boolean is_recommended
        text engagement_bucket
        text author_profile_bucket
    }

    GOLD_EARLY_ACCESS_SENTIMENT {
        int app_id PK
        text app_name
        int total_reviews
        numeric ea_positive_rate
        numeric release_positive_rate
        numeric sentiment_gap
    }

    GOLD_EARLY_ACCESS_ENGAGEMENT {
        int app_id PK
        text app_name
        int total_reviews
        numeric ea_bounce_rate
        numeric release_bounce_rate
        numeric ea_retained_rate
        numeric release_retained_rate
    }

    STG_STEAM_REVIEWS ||--o{ RAW_STEAM_REVIEWS : loads_into
    RAW_STEAM_REVIEWS ||--o{ SILVER_STEAM_REVIEWS : transforms_into
    SILVER_STEAM_REVIEWS }o--|| GOLD_EARLY_ACCESS_SENTIMENT : aggregates_into
    SILVER_STEAM_REVIEWS }o--|| GOLD_EARLY_ACCESS_ENGAGEMENT : aggregates_into
```

## 7. Layer Description

### Bronze Layer

The bronze layer stores raw records from the source dataset with minimal changes.

It preserves the original schema and adds ingestion metadata:

- `load_type`
- `source_file`
- `ingested_at`

Bronze loading is idempotent:

- records are deduplicated by `recommendationid`,
- repeated runs do not create duplicate raw rows.

### Silver Layer

The silver layer performs:

- type casting,
- null normalization,
- timestamp conversion,
- review quality filtering,
- feature engineering based on `author_*` columns.

Main engineered features include:

- `playtime_forever_hours`
- `playtime_at_review_hours`
- `playtime_last_two_weeks_hours`
- `post_review_playtime_hours`
- `is_active_recently`
- `engagement_bucket`
- `author_profile_bucket`
- `is_meaningful_review`

### Gold Layer

The gold layer aggregates cleaned review data into game-level metrics comparing:

- Early Access reviews,
- post-release reviews.

Main outputs include:

- positive review rates,
- bounce rates,
- retained-player shares,
- highly engaged player shares,
- average playtime at review,
- average post-review playtime,
- experienced vs newcomer author shares.

## 8. Feature Engineering Logic

To better reflect player behavior, the project uses selected `author_*` columns to create engagement and retention-like proxies.

### Core Features

- `playtime_forever_hours` - total lifetime playtime
- `playtime_at_review_hours` - playtime at the moment the review was written
- `playtime_last_two_weeks_hours` - recent activity
- `post_review_playtime_hours` - estimated playtime added after the review

### Engagement Buckets

Players are grouped into simple behavioral categories:

- `bounce` - very low total playtime
- `sampled_and_left` - tried the game but showed limited follow-up activity
- `retained` - continued playing after the review
- `highly_engaged` - strong continued engagement after the review

### Author Profile Buckets

Authors are also segmented by their overall Steam activity:

- `newcomer`
- `regular`
- `experienced`

These categories are heuristic analytical proxies, not official retention labels.

## 9. Data Quality Risks

### 1. Duplicate Ingestion Risk

If the pipeline is rerun without deduplication, the same reviews may be inserted multiple times.

Mitigation:
- the bronze table uses `recommendationid` as the unique business key,
- repeated runs do not duplicate raw reviews.

### 2. Type and Schema Drift Risk

Columns imported as text may contain empty strings, malformed timestamps, or invalid numeric values.

Mitigation:
- the silver layer applies controlled casting and validation rules before analytical use.

### 3. Noisy Review Content Risk

Some reviews are extremely short, low-information, or not useful for analysis.

Mitigation:
- the silver layer creates the `is_meaningful_review` flag,
- the gold layer uses meaningful reviews only.

## 10. Project Structure

bgd/
├── data/
│   ├── all_reviews/
│   ├── history_load.csv
│   └── incremental_load.csv
├── init_scripts/
│   ├── 01_bronze.sql
│   ├── 02_silver.sql
│   └── 03_gold.sql
├── scripts/
│   ├── kaggle_download.py
│   ├── split_data.py
│   └── run_init.py
├── docker-compose.yml
├── requirements.txt
└── README.md

## 11. Pipeline Summary

The pipeline downloads the dataset automatically, splits the raw file into historical and incremental parts, loads both into a staging table, inserts deduplicated records into the bronze layer, transforms them into a typed silver table, and finally builds gold-level metrics for analysis.

## 12. Reproducibility and Idempotency

The project is reproducible because data download, file splitting, and SQL transformations are fully scripted and version-controlled.
It also follows an idempotent approach. Instead of dropping target tables before each run, the pipeline uses a staging table and deduplicates raw records with recommendationid. This prevents duplicate ingestion during repeated executions.

## 13. Business Value
The pipeline makes it possible to compare Early Access and post-release reviews not only in terms of sentiment, but also in terms of player engagement.
Using playtime and author activity fields, the project estimates whether players leave quickly, remain active after writing a review, or show stronger long-term engagement.
