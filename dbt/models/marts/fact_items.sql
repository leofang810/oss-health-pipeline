-- One row per issue or pull request, updated as it moves from opened to closed.
with events as (

    select *
    from {{ ref('stg_events') }}
    where item_number is not null

),

items as (

    select
        repo_id,
        item_number,
        max(item_type) as item_type,
        max(case when event_type in ('IssuesEvent', 'PullRequestEvent') and action = 'opened' then 1 else 0 end) = 1 as opened_in_data,
        coalesce(
            min(item_created_at),
            min(case when event_type = 'PullRequestEvent' and action = 'opened' then occurred_at end)
        ) as opened_at,
        coalesce(
            max(item_author_id),
            max(case when event_type = 'PullRequestEvent' and action = 'opened' then actor_id end)
        ) as author_id,
        coalesce(
            min(case when event_type = 'PullRequestEvent' and action = 'merged' then occurred_at end),
            max(item_merged_at)
        ) as merged_at
    from events
    group by repo_id, item_number

),

-- Issue and comment events carry the item's own details. The newest one is the most current.
latest_details as (

    select repo_id, item_number, item_closed_at
    from events
    where item_created_at is not null
    qualify row_number() over (
        partition by repo_id, item_number
        order by occurred_at desc, item_closed_at desc nulls last
    ) = 1

),

latest_pull_request_change as (

    select repo_id, item_number, action, occurred_at
    from events
    where event_type = 'PullRequestEvent' and action in ('opened', 'closed', 'merged', 'reopened')
    qualify row_number() over (
        partition by repo_id, item_number
        order by collected_at desc, event_id desc
    ) = 1

),

-- The first comment or review by a person who isn't the author. Review comments are left
-- out because their dates can be hours early. About 95% also come with a review event.
first_responses as (

    select
        events.repo_id,
        events.item_number,
        min(events.occurred_at) as first_response_at
    from events
    inner join items
        on events.repo_id = items.repo_id
        and events.item_number = items.item_number
    where events.event_type in ('IssueCommentEvent', 'PullRequestReviewEvent')
        and events.action = 'created'
        and not events.is_bot
        and events.actor_id <> items.author_id
    group by events.repo_id, events.item_number

),

combined as (

    select
        items.*,
        case
            when items.merged_at is not null then items.merged_at
            when items.item_type = 'issue' then details.item_closed_at
            when changes.action = 'reopened' then null
            when changes.action = 'closed'
                -- The hour of collection can start just before the item was opened.
                then greatest(
                    coalesce(details.item_closed_at, changes.occurred_at),
                    coalesce(items.opened_at, changes.occurred_at)
                )
            else details.item_closed_at
        end as closed_at,
        -- If we didn't see it being opened, we may have missed earlier responses.
        case when items.opened_in_data then responses.first_response_at end as first_response_at
    from items
    left join latest_details as details
        on items.repo_id = details.repo_id and items.item_number = details.item_number
    left join latest_pull_request_change as changes
        on items.repo_id = changes.repo_id and items.item_number = changes.item_number
    left join first_responses as responses
        on items.repo_id = responses.repo_id and items.item_number = responses.item_number

)

select
    md5(cast(repo_id as {{ dbt.type_string() }}) || ':' || cast(item_number as {{ dbt.type_string() }})) as item_key,
    repo_id,
    item_number,
    item_type,
    author_id,
    opened_at,
    first_response_at,
    merged_at,
    closed_at,
    opened_in_data,
    {{ hours_between('opened_at', 'first_response_at') }} as hours_to_first_response,
    {{ hours_between('opened_at', 'closed_at') }} as hours_to_close
from combined
