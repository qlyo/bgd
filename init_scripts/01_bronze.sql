CREATE TABLE IF NOT EXISTS stg_steam_reviews (
    recommendationid TEXT,
    appid TEXT,
    game TEXT,
    author_steamid TEXT,
    author_num_games_owned TEXT,
    author_num_reviews TEXT,
    author_playtime_forever TEXT,
    author_playtime_last_two_weeks TEXT,
    author_playtime_at_review TEXT,
    author_last_played TEXT,
    language TEXT,
    review TEXT,
    timestamp_created TEXT,
    timestamp_updated TEXT,
    voted_up TEXT,
    votes_up TEXT,
    votes_funny TEXT,
    weighted_vote_score TEXT,
    comment_count TEXT,
    steam_purchase TEXT,
    received_for_free TEXT,
    written_during_early_access TEXT,
    hidden_in_steam_china TEXT,
    steam_china_location TEXT
);

CREATE TABLE IF NOT EXISTS raw_steam_reviews (
    recommendationid TEXT PRIMARY KEY,
    appid TEXT,
    game TEXT,
    author_steamid TEXT,
    author_num_games_owned TEXT,
    author_num_reviews TEXT,
    author_playtime_forever TEXT,
    author_playtime_last_two_weeks TEXT,
    author_playtime_at_review TEXT,
    author_last_played TEXT,
    language TEXT,
    review TEXT,
    timestamp_created TEXT,
    timestamp_updated TEXT,
    voted_up TEXT,
    votes_up TEXT,
    votes_funny TEXT,
    weighted_vote_score TEXT,
    comment_count TEXT,
    steam_purchase TEXT,
    received_for_free TEXT,
    written_during_early_access TEXT,
    hidden_in_steam_china TEXT,
    steam_china_location TEXT,
    load_type TEXT NOT NULL,
    source_file TEXT NOT NULL,
    ingested_at TIMESTAMP NOT NULL DEFAULT NOW()
);

TRUNCATE TABLE stg_steam_reviews;

COPY stg_steam_reviews
FROM '/data/history_load.csv'
DELIMITER ','
CSV HEADER;

INSERT INTO raw_steam_reviews (
    recommendationid,
    appid,
    game,
    author_steamid,
    author_num_games_owned,
    author_num_reviews,
    author_playtime_forever,
    author_playtime_last_two_weeks,
    author_playtime_at_review,
    author_last_played,
    language,
    review,
    timestamp_created,
    timestamp_updated,
    voted_up,
    votes_up,
    votes_funny,
    weighted_vote_score,
    comment_count,
    steam_purchase,
    received_for_free,
    written_during_early_access,
    hidden_in_steam_china,
    steam_china_location,
    load_type,
    source_file
)
SELECT
    recommendationid,
    appid,
    game,
    author_steamid,
    author_num_games_owned,
    author_num_reviews,
    author_playtime_forever,
    author_playtime_last_two_weeks,
    author_playtime_at_review,
    author_last_played,
    language,
    review,
    timestamp_created,
    timestamp_updated,
    voted_up,
    votes_up,
    votes_funny,
    weighted_vote_score,
    comment_count,
    steam_purchase,
    received_for_free,
    written_during_early_access,
    hidden_in_steam_china,
    steam_china_location,
    'history' AS load_type,
    'history_load.csv' AS source_file
FROM stg_steam_reviews
WHERE NULLIF(BTRIM(recommendationid), '') IS NOT NULL
ON CONFLICT (recommendationid) DO NOTHING;

TRUNCATE TABLE stg_steam_reviews;

COPY stg_steam_reviews
FROM '/data/incremental_load.csv'
DELIMITER ','
CSV HEADER;

INSERT INTO raw_steam_reviews (
    recommendationid,
    appid,
    game,
    author_steamid,
    author_num_games_owned,
    author_num_reviews,
    author_playtime_forever,
    author_playtime_last_two_weeks,
    author_playtime_at_review,
    author_last_played,
    language,
    review,
    timestamp_created,
    timestamp_updated,
    voted_up,
    votes_up,
    votes_funny,
    weighted_vote_score,
    comment_count,
    steam_purchase,
    received_for_free,
    written_during_early_access,
    hidden_in_steam_china,
    steam_china_location,
    load_type,
    source_file
)
SELECT
    recommendationid,
    appid,
    game,
    author_steamid,
    author_num_games_owned,
    author_num_reviews,
    author_playtime_forever,
    author_playtime_last_two_weeks,
    author_playtime_at_review,
    author_last_played,
    language,
    review,
    timestamp_created,
    timestamp_updated,
    voted_up,
    votes_up,
    votes_funny,
    weighted_vote_score,
    comment_count,
    steam_purchase,
    received_for_free,
    written_during_early_access,
    hidden_in_steam_china,
    steam_china_location,
    'incremental' AS load_type,
    'incremental_load.csv' AS source_file
FROM stg_steam_reviews
WHERE NULLIF(BTRIM(recommendationid), '') IS NOT NULL
ON CONFLICT (recommendationid) DO NOTHING;

TRUNCATE TABLE stg_steam_reviews;