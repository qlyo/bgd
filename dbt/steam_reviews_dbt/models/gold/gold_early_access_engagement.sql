{{ config(
    materialized='table',
    alias='gold_early_access_engagement'
) }}

select
    game,
    date_trunc('month', to_timestamp(timestamp_created)) as review_month,
    count(*) as total_reviews,
    sum(votes_up) as total_votes_up,
    sum(votes_funny) as total_votes_funny,
    sum(comment_count) as total_comments,
    sum(engagement_score) as total_engagement_score,
    round(avg(votes_up)::numeric, 2) as avg_votes_up,
    round(avg(votes_funny)::numeric, 2) as avg_votes_funny,
    round(avg(comment_count)::numeric, 2) as avg_comment_count,
    round(avg(engagement_score)::numeric, 2) as avg_engagement_score
from {{ ref('silver_steam_reviews') }}
where written_during_early_access = true
group by 1, 2