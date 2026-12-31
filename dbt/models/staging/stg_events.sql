with events as (

    select
        *,
        {{ source_hour_to_timestamp('source_hour') }} as collected_at
    from {{ ref('base_events') }}

)

select
    event_id,
    event_type,
    action,
    actor_id,
    actor_login,
    is_bot,
    repo_id,
    repo_name,
    -- GitHub's date is unreliable for pull request changes other than opened and merged.
    -- The hour the event was collected is a better estimate.
    case
        when event_type = 'PullRequestEvent' and action not in ('opened', 'merged')
            then collected_at
        else created_at
    end as occurred_at,
    collected_at,
    item_number,
    item_type,
    item_author_id,
    item_created_at,
    item_closed_at,
    item_merged_at,
    review_state
from events
-- The same event can appear in more than one hourly file.
qualify row_number() over (partition by event_id order by collected_at) = 1
