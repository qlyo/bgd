CREATE TABLE IF NOT EXISTS silver_steam_reviews (
    recommendationid TEXT PRIMARY KEY,
    app_id INT,
    app_name TEXT,
    author_steamid BIGINT,
    author_num_games_owned INT,
    author_num_reviews INT,
    playtime_forever_hours NUMERIC(12,2),
    playtime_last_two_weeks_hours NUMERIC(12,2),
    playtime_at_review_hours NUMERIC(12,2),
    post_review_playtime_hours NUMERIC(12,2),
    last_played_at TIMESTAMP,
    review_language TEXT,
    review_text TEXT,
    review_length INT,
    created_at TIMESTAMP,
    updated_at TIMESTAMP,
    created_year INT,
    created_month INT,
    is_recommended BOOLEAN,
    helpful_votes INT,
    funny_votes INT,
    weighted_vote_score NUMERIC(10,6),
    comment_count INT,
    steam_purchase BOOLEAN,
    received_for_free BOOLEAN,
    early_access BOOLEAN,
    hidden_in_steam_china BOOLEAN,
    steam_china_location TEXT,
    is_meaningful_review BOOLEAN,
    is_active_recently BOOLEAN,
    engagement_bucket TEXT,
    author_profile_bucket TEXT,
    load_type TEXT,
    source_file TEXT,
    ingested_at TIMESTAMP
);

INSERT INTO silver_steam_reviews (
    recommendationid,
    app_id,
    app_name,
    author_steamid,
    author_num_games_owned,
    author_num_reviews,
    playtime_forever_hours,
    playtime_last_two_weeks_hours,
    playtime_at_review_hours,
    post_review_playtime_hours,
    last_played_at,
    review_language,
    review_text,
    review_length,
    created_at,
    updated_at,
    created_year,
    created_month,
    is_recommended,
    helpful_votes,
    funny_votes,
    weighted_vote_score,
    comment_count,
    steam_purchase,
    received_for_free,
    early_access,
    hidden_in_steam_china,
    steam_china_location,
    is_meaningful_review,
    is_active_recently,
    engagement_bucket,
    author_profile_bucket,
    load_type,
    source_file,
    ingested_at
)
WITH parsed AS (
    SELECT
        recommendationid,

        CASE
            WHEN NULLIF(BTRIM(appid), '') ~ '^[0-9]+$'
                 AND CAST(BTRIM(appid) AS NUMERIC) <= 2147483647
            THEN CAST(BTRIM(appid) AS INT)
            ELSE NULL
        END AS app_id,

        NULLIF(BTRIM(game), '') AS app_name,

        CASE
            WHEN NULLIF(BTRIM(author_steamid), '') ~ '^[0-9]+$'
            THEN CAST(BTRIM(author_steamid) AS BIGINT)
            ELSE NULL
        END AS author_steamid,

        CASE
            WHEN NULLIF(BTRIM(author_num_games_owned), '') ~ '^[0-9]+$'
                 AND CAST(BTRIM(author_num_games_owned) AS NUMERIC) <= 2147483647
            THEN CAST(BTRIM(author_num_games_owned) AS INT)
            ELSE NULL
        END AS author_num_games_owned,

        CASE
            WHEN NULLIF(BTRIM(author_num_reviews), '') ~ '^[0-9]+$'
                 AND CAST(BTRIM(author_num_reviews) AS NUMERIC) <= 2147483647
            THEN CAST(BTRIM(author_num_reviews) AS INT)
            ELSE NULL
        END AS author_num_reviews,

        CASE
            WHEN NULLIF(BTRIM(author_playtime_forever), '') ~ '^-?[0-9]+(\.[0-9]+)?$'
            THEN ROUND((CAST(BTRIM(author_playtime_forever) AS NUMERIC) / 60.0), 2)
            ELSE NULL
        END AS playtime_forever_hours,

        CASE
            WHEN NULLIF(BTRIM(author_playtime_last_two_weeks), '') ~ '^-?[0-9]+(\.[0-9]+)?$'
            THEN ROUND((CAST(BTRIM(author_playtime_last_two_weeks) AS NUMERIC) / 60.0), 2)
            ELSE NULL
        END AS playtime_last_two_weeks_hours,

        CASE
            WHEN NULLIF(BTRIM(author_playtime_at_review), '') ~ '^-?[0-9]+(\.[0-9]+)?$'
            THEN ROUND((CAST(BTRIM(author_playtime_at_review) AS NUMERIC) / 60.0), 2)
            ELSE NULL
        END AS playtime_at_review_hours,

        CASE
            WHEN NULLIF(BTRIM(author_last_played), '') ~ '^[0-9]+$'
            THEN TO_TIMESTAMP(CAST(BTRIM(author_last_played) AS BIGINT))
            ELSE NULL
        END AS last_played_at,

        LOWER(NULLIF(BTRIM(language), '')) AS review_language,
        review AS review_text,
        LENGTH(BTRIM(COALESCE(review, ''))) AS review_length,

        CASE
            WHEN NULLIF(BTRIM(timestamp_created), '') ~ '^[0-9]+$'
            THEN TO_TIMESTAMP(CAST(BTRIM(timestamp_created) AS BIGINT))
            ELSE NULL
        END AS created_at,

        CASE
            WHEN NULLIF(BTRIM(timestamp_updated), '') ~ '^[0-9]+$'
            THEN TO_TIMESTAMP(CAST(BTRIM(timestamp_updated) AS BIGINT))
            ELSE NULL
        END AS updated_at,

        CASE
            WHEN LOWER(BTRIM(voted_up)) IN ('true', 'false')
            THEN CAST(LOWER(BTRIM(voted_up)) AS BOOLEAN)
            ELSE NULL
        END AS is_recommended,

        CASE
            WHEN NULLIF(BTRIM(votes_up), '') ~ '^[0-9]+$'
                 AND CAST(BTRIM(votes_up) AS NUMERIC) <= 2147483647
            THEN CAST(BTRIM(votes_up) AS INT)
            ELSE 0
        END AS helpful_votes,

        CASE
            WHEN NULLIF(BTRIM(votes_funny), '') ~ '^[0-9]+$'
                 AND CAST(BTRIM(votes_funny) AS NUMERIC) <= 2147483647
            THEN CAST(BTRIM(votes_funny) AS INT)
            ELSE 0
        END AS funny_votes,

        CASE
            WHEN NULLIF(BTRIM(weighted_vote_score), '') ~ '^-?[0-9]+(\.[0-9]+)?$'
            THEN CAST(BTRIM(weighted_vote_score) AS NUMERIC(10,6))
            ELSE NULL
        END AS weighted_vote_score,

        CASE
            WHEN NULLIF(BTRIM(comment_count), '') ~ '^[0-9]+$'
                 AND CAST(BTRIM(comment_count) AS NUMERIC) <= 2147483647
            THEN CAST(BTRIM(comment_count) AS INT)
            ELSE 0
        END AS comment_count,

        CASE
            WHEN LOWER(BTRIM(steam_purchase)) IN ('true', 'false')
            THEN CAST(LOWER(BTRIM(steam_purchase)) AS BOOLEAN)
            ELSE NULL
        END AS steam_purchase,

        CASE
            WHEN LOWER(BTRIM(received_for_free)) IN ('true', 'false')
            THEN CAST(LOWER(BTRIM(received_for_free)) AS BOOLEAN)
            ELSE NULL
        END AS received_for_free,

        CASE
            WHEN LOWER(BTRIM(written_during_early_access)) IN ('true', 'false')
            THEN CAST(LOWER(BTRIM(written_during_early_access)) AS BOOLEAN)
            ELSE NULL
        END AS early_access,

        CASE
            WHEN LOWER(BTRIM(hidden_in_steam_china)) IN ('true', 'false')
            THEN CAST(LOWER(BTRIM(hidden_in_steam_china)) AS BOOLEAN)
            ELSE NULL
        END AS hidden_in_steam_china,

        NULLIF(BTRIM(steam_china_location), '') AS steam_china_location,
        load_type,
        source_file,
        ingested_at
    FROM raw_steam_reviews
    WHERE NULLIF(BTRIM(recommendationid), '') IS NOT NULL
),
featured AS (
    SELECT
        recommendationid,
        app_id,
        app_name,
        author_steamid,
        author_num_games_owned,
        author_num_reviews,
        playtime_forever_hours,
        playtime_last_two_weeks_hours,
        playtime_at_review_hours,
        GREATEST(
            COALESCE(playtime_forever_hours, 0) - COALESCE(playtime_at_review_hours, 0),
            0
        ) AS post_review_playtime_hours,
        last_played_at,
        review_language,
        review_text,
        review_length,
        created_at,
        updated_at,
        EXTRACT(YEAR FROM created_at)::INT AS created_year,
        EXTRACT(MONTH FROM created_at)::INT AS created_month,
        is_recommended,
        helpful_votes,
        funny_votes,
        weighted_vote_score,
        comment_count,
        steam_purchase,
        received_for_free,
        early_access,
        hidden_in_steam_china,
        steam_china_location,
        (review_length >= 20) AS is_meaningful_review,
        (COALESCE(playtime_last_two_weeks_hours, 0) > 0) AS is_active_recently,
        CASE
            WHEN COALESCE(playtime_forever_hours, 0) < 2 THEN 'bounce'
            WHEN GREATEST(COALESCE(playtime_forever_hours, 0) - COALESCE(playtime_at_review_hours, 0), 0) >= 10
                 OR COALESCE(playtime_last_two_weeks_hours, 0) >= 2 THEN 'highly_engaged'
            WHEN GREATEST(COALESCE(playtime_forever_hours, 0) - COALESCE(playtime_at_review_hours, 0), 0) >= 5
                 OR COALESCE(playtime_last_two_weeks_hours, 0) > 0 THEN 'retained'
            ELSE 'sampled_and_left'
        END AS engagement_bucket,
        CASE
            WHEN COALESCE(author_num_games_owned, 0) < 20
                 AND COALESCE(author_num_reviews, 0) < 5 THEN 'newcomer'
            WHEN COALESCE(author_num_games_owned, 0) >= 100
                 OR COALESCE(author_num_reviews, 0) >= 20 THEN 'experienced'
            ELSE 'regular'
        END AS author_profile_bucket,
        load_type,
        source_file,
        ingested_at
    FROM parsed
    WHERE app_id IS NOT NULL
      AND author_steamid IS NOT NULL
)
SELECT
    recommendationid,
    app_id,
    app_name,
    author_steamid,
    author_num_games_owned,
    author_num_reviews,
    playtime_forever_hours,
    playtime_last_two_weeks_hours,
    playtime_at_review_hours,
    post_review_playtime_hours,
    last_played_at,
    review_language,
    review_text,
    review_length,
    created_at,
    updated_at,
    created_year,
    created_month,
    is_recommended,
    helpful_votes,
    funny_votes,
    weighted_vote_score,
    comment_count,
    steam_purchase,
    received_for_free,
    early_access,
    hidden_in_steam_china,
    steam_china_location,
    is_meaningful_review,
    is_active_recently,
    engagement_bucket,
    author_profile_bucket,
    load_type,
    source_file,
    ingested_at
FROM featured
ON CONFLICT (recommendationid) DO UPDATE SET
    app_id = EXCLUDED.app_id,
    app_name = EXCLUDED.app_name,
    author_steamid = EXCLUDED.author_steamid,
    author_num_games_owned = EXCLUDED.author_num_games_owned,
    author_num_reviews = EXCLUDED.author_num_reviews,
    playtime_forever_hours = EXCLUDED.playtime_forever_hours,
    playtime_last_two_weeks_hours = EXCLUDED.playtime_last_two_weeks_hours,
    playtime_at_review_hours = EXCLUDED.playtime_at_review_hours,
    post_review_playtime_hours = EXCLUDED.post_review_playtime_hours,
    last_played_at = EXCLUDED.last_played_at,
    review_language = EXCLUDED.review_language,
    review_text = EXCLUDED.review_text,
    review_length = EXCLUDED.review_length,
    created_at = EXCLUDED.created_at,
    updated_at = EXCLUDED.updated_at,
    created_year = EXCLUDED.created_year,
    created_month = EXCLUDED.created_month,
    is_recommended = EXCLUDED.is_recommended,
    helpful_votes = EXCLUDED.helpful_votes,
    funny_votes = EXCLUDED.funny_votes,
    weighted_vote_score = EXCLUDED.weighted_vote_score,
    comment_count = EXCLUDED.comment_count,
    steam_purchase = EXCLUDED.steam_purchase,
    received_for_free = EXCLUDED.received_for_free,
    early_access = EXCLUDED.early_access,
    hidden_in_steam_china = EXCLUDED.hidden_in_steam_china,
    steam_china_location = EXCLUDED.steam_china_location,
    is_meaningful_review = EXCLUDED.is_meaningful_review,
    is_active_recently = EXCLUDED.is_active_recently,
    engagement_bucket = EXCLUDED.engagement_bucket,
    author_profile_bucket = EXCLUDED.author_profile_bucket,
    load_type = EXCLUDED.load_type,
    source_file = EXCLUDED.source_file,
    ingested_at = EXCLUDED.ingested_at;