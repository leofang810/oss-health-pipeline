-- One row per tool per day, for the dashboard's daily charts. Days are in UTC.
with loaded_days as (

    select distinct cast(collected_at as date) as activity_date
    from {{ ref('stg_events') }}

),

days as (

    select
        loaded_days.activity_date,
        -- Pushes can arrive up to three days late, so a day needs the three days after it.
        count(later_days.activity_date) = 3 as is_complete
    from loaded_days
    left join loaded_days as later_days
        on later_days.activity_date > loaded_days.activity_date
        and later_days.activity_date <= {{ dbt.dateadd('day', 3, 'loaded_days.activity_date') }}
    group by loaded_days.activity_date

),

activity as (

    select
        facts.repo_id,
        facts.event_date,
        sum(case when users.is_bot then 0 else 1 end) as human_events,
        sum(case when types.category = 'Push' and not users.is_bot then 1 else 0 end) as pushes,
        sum(case when types.category = 'Star' then 1 else 0 end) as new_stars,
        count(distinct case when types.is_contribution and not users.is_bot then facts.user_id end) as active_contributors
    from {{ ref('fact_events') }} as facts
    inner join {{ ref('dim_user') }} as users on facts.user_id = users.user_id
    inner join {{ ref('dim_event_type') }} as types on facts.event_type_key = types.event_type_key
    group by facts.repo_id, facts.event_date

)

select
    repositories.repo_id,
    repositories.repo_name,
    days.activity_date,
    days.is_complete,
    coalesce(activity.human_events, 0) as human_events,
    coalesce(activity.pushes, 0) as pushes,
    coalesce(activity.new_stars, 0) as new_stars,
    coalesce(activity.active_contributors, 0) as active_contributors
from {{ ref('dim_repository') }} as repositories
cross join days
left join activity
    on repositories.repo_id = activity.repo_id and days.activity_date = activity.event_date
where repositories.is_current
