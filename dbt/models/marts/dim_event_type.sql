with event_types as (

    select distinct event_type, action
    from {{ ref('stg_events') }}

)

select
    md5(event_type || ':' || coalesce(action, '')) as event_type_key,
    event_type,
    action,
    case event_type
        when 'PushEvent' then 'Push'
        when 'PullRequestEvent' then 'Pull request'
        when 'PullRequestReviewEvent' then 'Review'
        when 'PullRequestReviewCommentEvent' then 'Review comment'
        when 'IssuesEvent' then 'Issue'
        when 'IssueCommentEvent' then 'Comment'
        when 'WatchEvent' then 'Star'
        when 'ForkEvent' then 'Fork'
        when 'ReleaseEvent' then 'Release'
        else 'Other'
    end as category,
    -- Counts as contributing to the project, for the contributor metrics.
    (
        event_type in ('PushEvent', 'PullRequestReviewEvent')
        or (event_type = 'PullRequestEvent' and action = 'opened')
    ) as is_contribution
from event_types
