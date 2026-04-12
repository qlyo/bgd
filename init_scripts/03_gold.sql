CREATE TABLE IF NOT EXISTS gold_early_access_sentiment (
    app_id INT PRIMARY KEY,
    app_name TEXT,
    total_reviews INT,
    ea_total_reviews INT,
    release_total_reviews INT,
    ea_positive_reviews INT,
    ea_negative_reviews INT,
    release_positive_reviews INT,
    release_negative_reviews INT,
    ea_positive_rate NUMERIC(8,4),
    release_positive_rate NUMERIC(8,4),
    sentiment_gap NUMERIC(8,4),
    ea_avg_helpful_votes NUMERIC(12,2),
    release_avg_helpful_votes NUMERIC(12,2),
    ea_avg_weighted_vote_score NUMERIC(12,6),
    release_avg_weighted_vote_score NUMERIC(12,6),
    last_refresh_at TIMESTAMP NOT NULL DEFAULT NOW()
);

INSERT INTO gold_early_access_sentiment (
    app_id,
    app_name,
    total_reviews,
    ea_total_reviews,
    release_total_reviews,
    ea_positive_reviews,
    ea_negative_reviews,
    release_positive_reviews,
    release_negative_reviews,
    ea_positive_rate,
    release_positive_rate,
    sentiment_gap,
    ea_avg_helpful_votes,
    release_avg_helpful_votes,
    ea_avg_weighted_vote_score,
    release_avg_weighted_vote_score,
    last_refresh_at
)
WITH filtered_reviews AS (
    SELECT *
    FROM silver_steam_reviews
    WHERE is_meaningful_review = TRUE
      AND app_id IS NOT NULL
      AND early_access IS NOT NULL
      AND is_recommended IS NOT NULL
)
SELECT
    app_id,
    MAX(app_name) AS app_name,
    COUNT(*)::INT AS total_reviews,
    SUM(CASE WHEN early_access = TRUE THEN 1 ELSE 0 END)::INT AS ea_total_reviews,
    SUM(CASE WHEN early_access = FALSE THEN 1 ELSE 0 END)::INT AS release_total_reviews,
    SUM(CASE WHEN early_access = TRUE AND is_recommended = TRUE THEN 1 ELSE 0 END)::INT AS ea_positive_reviews,
    SUM(CASE WHEN early_access = TRUE AND is_recommended = FALSE THEN 1 ELSE 0 END)::INT AS ea_negative_reviews,
    SUM(CASE WHEN early_access = FALSE AND is_recommended = TRUE THEN 1 ELSE 0 END)::INT AS release_positive_reviews,
    SUM(CASE WHEN early_access = FALSE AND is_recommended = FALSE THEN 1 ELSE 0 END)::INT AS release_negative_reviews,
    ROUND(
        AVG(CASE WHEN early_access = TRUE THEN CASE WHEN is_recommended THEN 1::NUMERIC ELSE 0::NUMERIC END END),
        4
    ) AS ea_positive_rate,
    ROUND(
        AVG(CASE WHEN early_access = FALSE THEN CASE WHEN is_recommended THEN 1::NUMERIC ELSE 0::NUMERIC END END),
        4
    ) AS release_positive_rate,
    ROUND(
        AVG(CASE WHEN early_access = TRUE THEN CASE WHEN is_recommended THEN 1::NUMERIC ELSE 0::NUMERIC END END) -
        AVG(CASE WHEN early_access = FALSE THEN CASE WHEN is_recommended THEN 1::NUMERIC ELSE 0::NUMERIC END END),
        4
    ) AS sentiment_gap,
    ROUND(AVG(CASE WHEN early_access = TRUE THEN helpful_votes::NUMERIC END), 2) AS ea_avg_helpful_votes,
    ROUND(AVG(CASE WHEN early_access = FALSE THEN helpful_votes::NUMERIC END), 2) AS release_avg_helpful_votes,
    ROUND(AVG(CASE WHEN early_access = TRUE THEN weighted_vote_score END), 6) AS ea_avg_weighted_vote_score,
    ROUND(AVG(CASE WHEN early_access = FALSE THEN weighted_vote_score END), 6) AS release_avg_weighted_vote_score,
    NOW() AS last_refresh_at
FROM filtered_reviews
GROUP BY app_id
HAVING COUNT(*) >= 500
   AND SUM(CASE WHEN early_access = TRUE THEN 1 ELSE 0 END) >= 50
   AND SUM(CASE WHEN early_access = FALSE THEN 1 ELSE 0 END) >= 50
ON CONFLICT (app_id) DO UPDATE SET
    app_name = EXCLUDED.app_name,
    total_reviews = EXCLUDED.total_reviews,
    ea_total_reviews = EXCLUDED.ea_total_reviews,
    release_total_reviews = EXCLUDED.release_total_reviews,
    ea_positive_reviews = EXCLUDED.ea_positive_reviews,
    ea_negative_reviews = EXCLUDED.ea_negative_reviews,
    release_positive_reviews = EXCLUDED.release_positive_reviews,
    release_negative_reviews = EXCLUDED.release_negative_reviews,
    ea_positive_rate = EXCLUDED.ea_positive_rate,
    release_positive_rate = EXCLUDED.release_positive_rate,
    sentiment_gap = EXCLUDED.sentiment_gap,
    ea_avg_helpful_votes = EXCLUDED.ea_avg_helpful_votes,
    release_avg_helpful_votes = EXCLUDED.release_avg_helpful_votes,
    ea_avg_weighted_vote_score = EXCLUDED.ea_avg_weighted_vote_score,
    release_avg_weighted_vote_score = EXCLUDED.release_avg_weighted_vote_score,
    last_refresh_at = EXCLUDED.last_refresh_at;


CREATE TABLE IF NOT EXISTS gold_early_access_engagement (
    app_id INT PRIMARY KEY,
    app_name TEXT,
    total_reviews INT,
    ea_total_reviews INT,
    release_total_reviews INT,
    ea_avg_playtime_at_review_hours NUMERIC(12,2),
    release_avg_playtime_at_review_hours NUMERIC(12,2),
    ea_avg_post_review_playtime_hours NUMERIC(12,2),
    release_avg_post_review_playtime_hours NUMERIC(12,2),
    ea_avg_recent_playtime_hours NUMERIC(12,2),
    release_avg_recent_playtime_hours NUMERIC(12,2),
    ea_bounce_rate NUMERIC(8,4),
    release_bounce_rate NUMERIC(8,4),
    ea_retained_rate NUMERIC(8,4),
    release_retained_rate NUMERIC(8,4),
    ea_highly_engaged_rate NUMERIC(8,4),
    release_highly_engaged_rate NUMERIC(8,4),
    ea_experienced_author_share NUMERIC(8,4),
    release_experienced_author_share NUMERIC(8,4),
    ea_newcomer_author_share NUMERIC(8,4),
    release_newcomer_author_share NUMERIC(8,4),
    last_refresh_at TIMESTAMP NOT NULL DEFAULT NOW()
);

INSERT INTO gold_early_access_engagement (
    app_id,
    app_name,
    total_reviews,
    ea_total_reviews,
    release_total_reviews,
    ea_avg_playtime_at_review_hours,
    release_avg_playtime_at_review_hours,
    ea_avg_post_review_playtime_hours,
    release_avg_post_review_playtime_hours,
    ea_avg_recent_playtime_hours,
    release_avg_recent_playtime_hours,
    ea_bounce_rate,
    release_bounce_rate,
    ea_retained_rate,
    release_retained_rate,
    ea_highly_engaged_rate,
    release_highly_engaged_rate,
    ea_experienced_author_share,
    release_experienced_author_share,
    ea_newcomer_author_share,
    release_newcomer_author_share,
    last_refresh_at
)
WITH filtered_reviews AS (
    SELECT *
    FROM silver_steam_reviews
    WHERE is_meaningful_review = TRUE
      AND app_id IS NOT NULL
      AND early_access IS NOT NULL
),
base_stats AS (
    SELECT
        app_id,
        MAX(app_name) AS app_name,
        COUNT(*)::INT AS total_reviews,
        SUM(CASE WHEN early_access = TRUE THEN 1 ELSE 0 END)::INT AS ea_total_reviews,
        SUM(CASE WHEN early_access = FALSE THEN 1 ELSE 0 END)::INT AS release_total_reviews,
        ROUND(AVG(CASE WHEN early_access = TRUE THEN playtime_at_review_hours END), 2) AS ea_avg_playtime_at_review_hours,
        ROUND(AVG(CASE WHEN early_access = FALSE THEN playtime_at_review_hours END), 2) AS release_avg_playtime_at_review_hours,
        ROUND(AVG(CASE WHEN early_access = TRUE THEN post_review_playtime_hours END), 2) AS ea_avg_post_review_playtime_hours,
        ROUND(AVG(CASE WHEN early_access = FALSE THEN post_review_playtime_hours END), 2) AS release_avg_post_review_playtime_hours,
        ROUND(AVG(CASE WHEN early_access = TRUE THEN playtime_last_two_weeks_hours END), 2) AS ea_avg_recent_playtime_hours,
        ROUND(AVG(CASE WHEN early_access = FALSE THEN playtime_last_two_weeks_hours END), 2) AS release_avg_recent_playtime_hours
    FROM filtered_reviews
    GROUP BY app_id
    HAVING COUNT(*) >= 500
       AND SUM(CASE WHEN early_access = TRUE THEN 1 ELSE 0 END) >= 50
       AND SUM(CASE WHEN early_access = FALSE THEN 1 ELSE 0 END) >= 50
),
engagement_stats AS (
    SELECT
        app_id,
        ROUND(
            AVG(CASE WHEN early_access = TRUE THEN CASE WHEN engagement_bucket = 'bounce' THEN 1::NUMERIC ELSE 0::NUMERIC END END),
            4
        ) AS ea_bounce_rate,
        ROUND(
            AVG(CASE WHEN early_access = FALSE THEN CASE WHEN engagement_bucket = 'bounce' THEN 1::NUMERIC ELSE 0::NUMERIC END END),
            4
        ) AS release_bounce_rate,
        ROUND(
            AVG(CASE WHEN early_access = TRUE THEN CASE WHEN engagement_bucket IN ('retained', 'highly_engaged') THEN 1::NUMERIC ELSE 0::NUMERIC END END),
            4
        ) AS ea_retained_rate,
        ROUND(
            AVG(CASE WHEN early_access = FALSE THEN CASE WHEN engagement_bucket IN ('retained', 'highly_engaged') THEN 1::NUMERIC ELSE 0::NUMERIC END END),
            4
        ) AS release_retained_rate,
        ROUND(
            AVG(CASE WHEN early_access = TRUE THEN CASE WHEN engagement_bucket = 'highly_engaged' THEN 1::NUMERIC ELSE 0::NUMERIC END END),
            4
        ) AS ea_highly_engaged_rate,
        ROUND(
            AVG(CASE WHEN early_access = FALSE THEN CASE WHEN engagement_bucket = 'highly_engaged' THEN 1::NUMERIC ELSE 0::NUMERIC END END),
            4
        ) AS release_highly_engaged_rate
    FROM filtered_reviews
    GROUP BY app_id
),
author_stats AS (
    SELECT
        app_id,
        ROUND(
            AVG(CASE WHEN early_access = TRUE THEN CASE WHEN author_profile_bucket = 'experienced' THEN 1::NUMERIC ELSE 0::NUMERIC END END),
            4
        ) AS ea_experienced_author_share,
        ROUND(
            AVG(CASE WHEN early_access = FALSE THEN CASE WHEN author_profile_bucket = 'experienced' THEN 1::NUMERIC ELSE 0::NUMERIC END END),
            4
        ) AS release_experienced_author_share,
        ROUND(
            AVG(CASE WHEN early_access = TRUE THEN CASE WHEN author_profile_bucket = 'newcomer' THEN 1::NUMERIC ELSE 0::NUMERIC END END),
            4
        ) AS ea_newcomer_author_share,
        ROUND(
            AVG(CASE WHEN early_access = FALSE THEN CASE WHEN author_profile_bucket = 'newcomer' THEN 1::NUMERIC ELSE 0::NUMERIC END END),
            4
        ) AS release_newcomer_author_share
    FROM filtered_reviews
    GROUP BY app_id
)
SELECT
    b.app_id,
    b.app_name,
    b.total_reviews,
    b.ea_total_reviews,
    b.release_total_reviews,
    b.ea_avg_playtime_at_review_hours,
    b.release_avg_playtime_at_review_hours,
    b.ea_avg_post_review_playtime_hours,
    b.release_avg_post_review_playtime_hours,
    b.ea_avg_recent_playtime_hours,
    b.release_avg_recent_playtime_hours,
    e.ea_bounce_rate,
    e.release_bounce_rate,
    e.ea_retained_rate,
    e.release_retained_rate,
    e.ea_highly_engaged_rate,
    e.release_highly_engaged_rate,
    a.ea_experienced_author_share,
    a.release_experienced_author_share,
    a.ea_newcomer_author_share,
    a.release_newcomer_author_share,
    NOW() AS last_refresh_at
FROM base_stats b
JOIN engagement_stats e
    ON b.app_id = e.app_id
JOIN author_stats a
    ON b.app_id = a.app_id
ON CONFLICT (app_id) DO UPDATE SET
    app_name = EXCLUDED.app_name,
    total_reviews = EXCLUDED.total_reviews,
    ea_total_reviews = EXCLUDED.ea_total_reviews,
    release_total_reviews = EXCLUDED.release_total_reviews,
    ea_avg_playtime_at_review_hours = EXCLUDED.ea_avg_playtime_at_review_hours,
    release_avg_playtime_at_review_hours = EXCLUDED.release_avg_playtime_at_review_hours,
    ea_avg_post_review_playtime_hours = EXCLUDED.ea_avg_post_review_playtime_hours,
    release_avg_post_review_playtime_hours = EXCLUDED.release_avg_post_review_playtime_hours,
    ea_avg_recent_playtime_hours = EXCLUDED.ea_avg_recent_playtime_hours,
    release_avg_recent_playtime_hours = EXCLUDED.release_avg_recent_playtime_hours,
    ea_bounce_rate = EXCLUDED.ea_bounce_rate,
    release_bounce_rate = EXCLUDED.release_bounce_rate,
    ea_retained_rate = EXCLUDED.ea_retained_rate,
    release_retained_rate = EXCLUDED.release_retained_rate,
    ea_highly_engaged_rate = EXCLUDED.ea_highly_engaged_rate,
    release_highly_engaged_rate = EXCLUDED.release_highly_engaged_rate,
    ea_experienced_author_share = EXCLUDED.ea_experienced_author_share,
    release_experienced_author_share = EXCLUDED.release_experienced_author_share,
    ea_newcomer_author_share = EXCLUDED.ea_newcomer_author_share,
    release_newcomer_author_share = EXCLUDED.release_newcomer_author_share,
    last_refresh_at = EXCLUDED.last_refresh_at;