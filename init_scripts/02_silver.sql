DROP TABLE IF EXISTS silver_steam_reviews;

CREATE TABLE silver_steam_reviews AS
SELECT 
    -- dtype conversion
    CAST(appid AS INT) AS app_id,
    TRIM(game) AS app_name,
    CAST(author_steamid AS BIGINT) AS author_steamid,
    
    -- converting to boolean
    CAST(voted_up AS BOOLEAN) AS is_recommended,
    CAST(written_during_early_access AS BOOLEAN) AS early_access,
    
    -- 0 instead of null
    COALESCE(CAST(votes_up AS INT), 0) AS helpful_votes,
    
    -- time conversion minutest to hours
    ROUND(CAST(author_playtime_forever AS DECIMAL) / 60.0, 2) AS playtime_hours

FROM raw_steam_reviews

-- 5. Data rules (Data Quality)
WHERE appid IS NOT NULL 
  AND author_steamid IS NOT NULL
  -- drop short meaningless reviews
  AND LENGTH(TRIM(review)) >= 5;