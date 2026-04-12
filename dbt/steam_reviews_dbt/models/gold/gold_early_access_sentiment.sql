{{ config(
    materialized='table',
    alias='gold_early_access_sentiment'
) }}

select
    game,
    date_trunc('month', to_timestamp(timestamp_created)) as review_month,
    count(*) as total_reviews,
    sum(case when voted_up then 1 else 0 end) as positive_reviews,
    sum(case when not voted_up then 1 else 0 end) as negative_reviews,
    round(
        avg(case when voted_up then 1.0 else 0.0 end)::numeric,
        4
    ) as positive_review_ratio,
    round(avg(review_length_words)::numeric, 2) as avg_review_length_words,
    round(avg(weighted_vote_score)::numeric, 4) as avg_weighted_vote_score
from {{ ref('silver_steam_reviews') }}
where written_during_early_access = true
group by 1, 2