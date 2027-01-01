-- One row per active tool per week. Weeks start on Monday, in UTC.
with loaded_days as (

    select distinct cast(collected_at as date) as loaded_date
    from {{ ref('stg_events') }}

),

weeks as (

    select
        dates.week_start,
        count(distinct loaded_days.loaded_date) as days_loaded,
        -- Pushes can arrive up to three days late, so a week also needs the three days after it.
        count(distinct loaded_days.loaded_date) = 7
            and max(late_days.days_after) = 3 as is_complete
    from loaded_days
    inner join {{ ref('dim_date') }} as dates on loaded_days.loaded_date = dates.date_day
    left join (
        select week_dates.week_start, count(*) as days_after
        from (select distinct week_start from {{ ref('dim_date') }}) as week_dates
        inner join loaded_days
            on loaded_days.loaded_date >= {{ dbt.dateadd('day', 7, 'week_dates.week_start') }}
            and loaded_days.loaded_date < {{ dbt.dateadd('day', 10, 'week_dates.week_start') }}
        group by week_dates.week_start
    ) as late_days on dates.week_start = late_days.week_start
    group by dates.week_start

),

-- Every tool gets a row for every week, so a silent tool shows 0 instead of vanishing.
tool_weeks as (

    select
        repositories.repo_id,
        repositories.repo_name,
        repositories.category,
        repositories.status,
        weeks.week_start,
        weeks.days_loaded,
        coalesce(weeks.is_complete, false) as is_complete
    from {{ ref('dim_repository') }} as repositories
    cross join weeks
    where repositories.is_current

),

events as (

    select
        facts.repo_id,
        dates.week_start,
        facts.user_id,
        users.is_bot,
        types.category,
        types.is_contribution
    from {{ ref('fact_events') }} as facts
    inner join {{ ref('dim_date') }} as dates on facts.event_date = dates.date_day
    inner join {{ ref('dim_user') }} as users on facts.user_id = users.user_id
    inner join {{ ref('dim_event_type') }} as types on facts.event_type_key = types.event_type_key

),

activity as (

    select
        repo_id,
        week_start,
        count(*) as total_events,
        sum(case when is_bot then 1 else 0 end) as bot_events,
        sum(case when category = 'Push' and not is_bot then 1 else 0 end) as pushes,
        sum(case when category = 'Star' then 1 else 0 end) as new_stars
    from events
    group by repo_id, week_start

),

contributors as (

    select
        repo_id,
        week_start,
        user_id,
        count(*) as contributions,
        row_number() over (partition by repo_id, week_start order by count(*) desc, user_id) as contributor_rank
    from events
    where is_contribution and not is_bot
    group by repo_id, week_start, user_id

),

contributor_summary as (

    select
        repo_id,
        week_start,
        count(*) as active_contributors,
        sum(contributions) as contributions,
        sum(case when contributor_rank <= 2 then contributions else 0 end) * 1.0
            / sum(contributions) as top_two_share
    from contributors
    group by repo_id, week_start

),

items_opened as (

    select
        items.repo_id,
        dates.week_start,
        sum(case when items.item_type = 'issue' then 1 else 0 end) as issues_opened,
        sum(case when items.item_type = 'pull_request' then 1 else 0 end) as pull_requests_opened,
        count(items.hours_to_first_response) as items_with_response,
        median(items.hours_to_first_response) as median_hours_to_first_response
    from {{ ref('fact_items') }} as items
    inner join {{ ref('dim_date') }} as dates on cast(items.opened_at as date) = dates.date_day
    where items.opened_in_data
    group by items.repo_id, dates.week_start

),

items_closed as (

    select
        items.repo_id,
        dates.week_start,
        sum(case when items.item_type = 'issue' then 1 else 0 end) as issues_closed,
        median(case when items.item_type = 'issue' then items.hours_to_close end) as median_hours_to_close_issue,
        sum(case when items.merged_at is not null then 1 else 0 end) as pull_requests_merged,
        median(case when items.merged_at is not null then items.hours_to_close end) as median_hours_to_merge,
        sum(case when items.merged_at is not null and items.opened_at is null then 1 else 0 end) as merged_with_unknown_open_time
    from {{ ref('fact_items') }} as items
    inner join {{ ref('dim_date') }} as dates on cast(items.closed_at as date) = dates.date_day
    group by items.repo_id, dates.week_start

)

select
    tool_weeks.*,
    coalesce(activity.total_events, 0) as total_events,
    coalesce(activity.bot_events, 0) as bot_events,
    coalesce(activity.pushes, 0) as pushes,
    coalesce(activity.new_stars, 0) as new_stars,
    coalesce(contributor_summary.active_contributors, 0) as active_contributors,
    coalesce(contributor_summary.contributions, 0) as contributions,
    contributor_summary.top_two_share,
    coalesce(items_opened.issues_opened, 0) as issues_opened,
    coalesce(items_opened.pull_requests_opened, 0) as pull_requests_opened,
    coalesce(items_opened.items_with_response, 0) as items_with_response,
    items_opened.median_hours_to_first_response,
    coalesce(items_closed.issues_closed, 0) as issues_closed,
    items_closed.median_hours_to_close_issue,
    coalesce(items_closed.pull_requests_merged, 0) as pull_requests_merged,
    items_closed.median_hours_to_merge,
    coalesce(items_closed.merged_with_unknown_open_time, 0) as merged_with_unknown_open_time
from tool_weeks
left join activity
    on tool_weeks.repo_id = activity.repo_id and tool_weeks.week_start = activity.week_start
left join contributor_summary
    on tool_weeks.repo_id = contributor_summary.repo_id and tool_weeks.week_start = contributor_summary.week_start
left join items_opened
    on tool_weeks.repo_id = items_opened.repo_id and tool_weeks.week_start = items_opened.week_start
left join items_closed
    on tool_weeks.repo_id = items_closed.repo_id and tool_weeks.week_start = items_closed.week_start
