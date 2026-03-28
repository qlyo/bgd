DROP TABLE IF EXISTS raw_steam_reviews;

CREATE TABLE raw_steam_reviews (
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

COPY raw_steam_reviews 
FROM '/data_csvs/history_load.csv' 
DELIMITER ',' 
CSV HEADER;