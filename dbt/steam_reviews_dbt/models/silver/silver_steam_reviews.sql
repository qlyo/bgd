{{ config(
    materialized='incremental',
    unique_key='recommendationid',
    on_schema_change='sync_all_columns',
    alias='silver_steam_reviews'
) }}

{% set existing_silver_columns = [] %}
{% if execute and is_incremental() %}
    {% set existing_silver_columns = adapter.get_columns_in_relation(this) | map(attribute='name') | map('lower') | list %}
{% endif %}

with source_data as (

    select *
    from {{ source('bronze', 'raw_steam_reviews') }}

    {% if is_incremental() %}
    where ingested_at >= (
        {% if execute and 'ingested_at' in existing_silver_columns %}
        select coalesce(max(ingested_at), '1900-01-01'::timestamp)
        from {{ this }}
        {% else %}
        select current_timestamp - interval '{{ var("silver_initial_lookback_hours", 24) }} hours'
        {% endif %}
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
        nullif(trim(timestamp_created), '')::bigint as timestamp_created,
        nullif(trim(timestamp_updated), '')::bigint as timestamp_updated,
        nullif(trim(voted_up), '')::boolean as voted_up,
        case
            when nullif(trim(votes_up), '') ~ '^[0-9]+$'
                 and nullif(trim(votes_up), '')::numeric <= 2147483647
            then nullif(trim(votes_up), '')::int
            else 0
        end as votes_up,
        case
            when nullif(trim(votes_funny), '') ~ '^[0-9]+$'
                 and nullif(trim(votes_funny), '')::numeric <= 2147483647
            then nullif(trim(votes_funny), '')::int
            else 0
        end as votes_funny,
        coalesce(nullif(trim(weighted_vote_score), '')::numeric, 0.0) as weighted_vote_score,
        case
            when nullif(trim(comment_count), '') ~ '^[0-9]+$'
                 and nullif(trim(comment_count), '')::numeric <= 2147483647
            then nullif(trim(comment_count), '')::int
            else 0
        end as comment_count,
        nullif(trim(steam_purchase), '')::boolean as steam_purchase,
        nullif(trim(received_for_free), '')::boolean as received_for_free,
        nullif(trim(written_during_early_access), '')::boolean as written_during_early_access,
        nullif(trim(hidden_in_steam_china), '')::boolean as hidden_in_steam_china,
        steam_china_location,
        load_type,
        source_file,
        ingested_at,
        case
            when trim(coalesce(review, '')) = '' then 0
            else array_length(regexp_split_to_array(trim(review), '\s+'), 1)
        end as review_length_words,
        char_length(coalesce(review, '')) as review_length_chars,
        (case
            when nullif(trim(votes_up), '') ~ '^[0-9]+$'
                 and nullif(trim(votes_up), '')::numeric <= 2147483647
            then nullif(trim(votes_up), '')::int
            else 0
        end)
            + (case
                when nullif(trim(votes_funny), '') ~ '^[0-9]+$'
                     and nullif(trim(votes_funny), '')::numeric <= 2147483647
                then nullif(trim(votes_funny), '')::int
                else 0
            end)
            + (case
                when nullif(trim(comment_count), '') ~ '^[0-9]+$'
                     and nullif(trim(comment_count), '')::numeric <= 2147483647
                then nullif(trim(comment_count), '')::int
                else 0
            end)
            as engagement_score,
        case
            when coalesce(nullif(trim(written_during_early_access), '')::boolean, false) then 'early_access'
            else 'standard'
        end as review_stage
    from source_data

)

select *
from cleaned
