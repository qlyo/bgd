{{ config(
    materialized='incremental',
    unique_key='recommendationid',
    incremental_strategy='append',
    on_schema_change='ignore',
    alias='silver_steam_reviews'
) }}

{% set existing_silver_columns = [] %}
{% if execute and is_incremental() %}
    {% set existing_silver_columns = adapter.get_columns_in_relation(this) | map(attribute='name') | map('lower') | list %}
{% endif %}

with source_data as (

    select raw_steam_reviews.*
    from {{ source('bronze', 'raw_steam_reviews') }} as raw_steam_reviews

    {% if is_incremental() %}
    where raw_steam_reviews.ingested_at >= (
        {% if execute and 'ingested_at' in existing_silver_columns %}
        select coalesce(max(ingested_at), '1900-01-01'::timestamp)
        from {{ this }}
        {% else %}
        select current_timestamp - interval '{{ var("silver_initial_lookback_hours", 24) }} hours'
        {% endif %}
    )
      and not exists (
          select 1
          from {{ this }} as existing
          where existing.recommendationid = raw_steam_reviews.recommendationid
      )
    {% endif %}

),

parsed as (

    select
        recommendationid,

        case
            when nullif(btrim(appid), '') ~ '^[0-9]+$'
                 and cast(btrim(appid) as numeric) <= 2147483647
            then cast(btrim(appid) as int)
            else null
        end as app_id,

        nullif(btrim(game), '') as app_name,

        case
            when nullif(btrim(author_steamid), '') ~ '^[0-9]+$'
                 and cast(btrim(author_steamid) as numeric) <= 9223372036854775807
            then cast(btrim(author_steamid) as bigint)
            else null
        end as author_steamid,

        case
            when nullif(btrim(author_num_games_owned), '') ~ '^[0-9]+$'
                 and cast(btrim(author_num_games_owned) as numeric) <= 2147483647
            then cast(btrim(author_num_games_owned) as int)
            else null
        end as author_num_games_owned,

        case
            when nullif(btrim(author_num_reviews), '') ~ '^[0-9]+$'
                 and cast(btrim(author_num_reviews) as numeric) <= 2147483647
            then cast(btrim(author_num_reviews) as int)
            else null
        end as author_num_reviews,

        case
            when nullif(btrim(author_playtime_forever), '') ~ '^-?[0-9]+(\.[0-9]+)?$'
            then round((cast(btrim(author_playtime_forever) as numeric) / 60.0), 2)
            else null
        end as playtime_forever_hours,

        case
            when nullif(btrim(author_playtime_last_two_weeks), '') ~ '^-?[0-9]+(\.[0-9]+)?$'
            then round((cast(btrim(author_playtime_last_two_weeks) as numeric) / 60.0), 2)
            else null
        end as playtime_last_two_weeks_hours,

        case
            when nullif(btrim(author_playtime_at_review), '') ~ '^-?[0-9]+(\.[0-9]+)?$'
            then round((cast(btrim(author_playtime_at_review) as numeric) / 60.0), 2)
            else null
        end as playtime_at_review_hours,

        case
            when nullif(btrim(author_last_played), '') ~ '^[0-9]+$'
            then to_timestamp(cast(btrim(author_last_played) as bigint))
            else null
        end as last_played_at,

        lower(nullif(btrim(language), '')) as review_language,
        review as review_text,
        length(btrim(coalesce(review, ''))) as review_length,

        case
            when nullif(btrim(timestamp_created), '') ~ '^[0-9]+$'
            then to_timestamp(cast(btrim(timestamp_created) as bigint))
            else null
        end as created_at,

        case
            when nullif(btrim(timestamp_updated), '') ~ '^[0-9]+$'
            then to_timestamp(cast(btrim(timestamp_updated) as bigint))
            else null
        end as updated_at,

        case
            when lower(btrim(voted_up)) in ('true', 'false')
            then cast(lower(btrim(voted_up)) as boolean)
            else null
        end as is_recommended,

        case
            when nullif(btrim(votes_up), '') ~ '^[0-9]+$'
                 and cast(btrim(votes_up) as numeric) <= 2147483647
            then cast(btrim(votes_up) as int)
            else 0
        end as helpful_votes,

        case
            when nullif(btrim(votes_funny), '') ~ '^[0-9]+$'
                 and cast(btrim(votes_funny) as numeric) <= 2147483647
            then cast(btrim(votes_funny) as int)
            else 0
        end as funny_votes,

        case
            when nullif(btrim(weighted_vote_score), '') ~ '^-?[0-9]+(\.[0-9]+)?$'
            then cast(btrim(weighted_vote_score) as numeric(10,6))
            else null
        end as weighted_vote_score,

        case
            when nullif(btrim(comment_count), '') ~ '^[0-9]+$'
                 and cast(btrim(comment_count) as numeric) <= 2147483647
            then cast(btrim(comment_count) as int)
            else 0
        end as comment_count,

        case
            when lower(btrim(steam_purchase)) in ('true', 'false')
            then cast(lower(btrim(steam_purchase)) as boolean)
            else null
        end as steam_purchase,

        case
            when lower(btrim(received_for_free)) in ('true', 'false')
            then cast(lower(btrim(received_for_free)) as boolean)
            else null
        end as received_for_free,

        case
            when lower(btrim(written_during_early_access)) in ('true', 'false')
            then cast(lower(btrim(written_during_early_access)) as boolean)
            else null
        end as early_access,

        case
            when lower(btrim(hidden_in_steam_china)) in ('true', 'false')
            then cast(lower(btrim(hidden_in_steam_china)) as boolean)
            else null
        end as hidden_in_steam_china,

        nullif(btrim(steam_china_location), '') as steam_china_location,
        load_type,
        source_file,
        ingested_at
    from source_data
    where nullif(btrim(recommendationid), '') is not null

),

featured as (

    select
        recommendationid,
        app_id,
        app_name,
        author_steamid,
        author_num_games_owned,
        author_num_reviews,
        playtime_forever_hours,
        playtime_last_two_weeks_hours,
        playtime_at_review_hours,
        greatest(
            coalesce(playtime_forever_hours, 0) - coalesce(playtime_at_review_hours, 0),
            0
        ) as post_review_playtime_hours,
        last_played_at,
        review_language,
        review_text,
        review_length,
        created_at,
        updated_at,
        extract(year from created_at)::int as created_year,
        extract(month from created_at)::int as created_month,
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
        (review_length >= 20) as is_meaningful_review,
        (coalesce(playtime_last_two_weeks_hours, 0) > 0) as is_active_recently,
        case
            when coalesce(playtime_forever_hours, 0) < 2 then 'bounce'
            when greatest(coalesce(playtime_forever_hours, 0) - coalesce(playtime_at_review_hours, 0), 0) >= 10
                 or coalesce(playtime_last_two_weeks_hours, 0) >= 2 then 'highly_engaged'
            when greatest(coalesce(playtime_forever_hours, 0) - coalesce(playtime_at_review_hours, 0), 0) >= 5
                 or coalesce(playtime_last_two_weeks_hours, 0) > 0 then 'retained'
            else 'sampled_and_left'
        end as engagement_bucket,
        case
            when coalesce(author_num_games_owned, 0) < 20
                 and coalesce(author_num_reviews, 0) < 5 then 'newcomer'
            when coalesce(author_num_games_owned, 0) >= 100
                 or coalesce(author_num_reviews, 0) >= 20 then 'experienced'
            else 'regular'
        end as author_profile_bucket,
        load_type,
        source_file,
        ingested_at
    from parsed
    where app_id is not null
      and author_steamid is not null

)

select *
from featured
