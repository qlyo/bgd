{{ config(
    materialized='incremental',
    unique_key='recommendationid',
    on_schema_change='sync_all_columns',
    alias='silver_steam_reviews'
) }}

with source_data as (

    select *
    from {{ source('bronze', 'raw_steam_reviews') }}

    {% if is_incremental() %}
    where coalesce(timestamp_updated, timestamp_created) >= (
        select coalesce(
            max(coalesce(timestamp_updated, timestamp_created)),
            0
        )
        from {{ this }}
    )
    {% endif %}

),

cleaned as (

    select
        recommendationid,
        appid,
        coalesce(nullif(trim(game), ''), 'unknown') as game,
        author_steamid,
        author_num_games_owned,
        author_num_reviews,
        author_playtime_forever,
        author_playtime_last_two_weeks,
        author_playtime_at_review,
        author_last_played,
        lower(trim(language)) as language,
        trim(review) as review,
        timestamp_created,
        timestamp_updated,
        voted_up,
        coalesce(votes_up, 0) as votes_up,
        coalesce(votes_funny, 0) as votes_funny,
        coalesce(weighted_vote_score, 0.0) as weighted_vote_score,
        coalesce(comment_count, 0) as comment_count,
        steam_purchase,
        received_for_free,
        written_during_early_access,
        hidden_in_steam_china,
        steam_china_location,
        load_type,
        source_file,
        case
            when trim(coalesce(review, '')) = '' then 0
            else array_length(regexp_split_to_array(trim(review), '\s+'), 1)
        end as review_length_words,
        char_length(coalesce(review, '')) as review_length_chars,
        coalesce(votes_up, 0) + coalesce(votes_funny, 0) + coalesce(comment_count, 0) as engagement_score,
        case
            when written_during_early_access then 'early_access'
            else 'standard'
        end as review_stage
    from source_data

)

select *
from cleaned