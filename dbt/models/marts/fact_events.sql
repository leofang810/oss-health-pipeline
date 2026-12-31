select
    events.event_id,
    repositories.repository_key,
    events.repo_id,
    events.actor_id as user_id,
    md5(events.event_type || ':' || coalesce(events.action, '')) as event_type_key,
    cast(events.occurred_at as date) as event_date,
    events.occurred_at,
    events.collected_at,
    events.item_number,
    events.review_state
from {{ ref('stg_events') }} as events
-- Picks the repository name that was in use when the event was collected.
inner join {{ ref('dim_repository') }} as repositories
    on events.repo_id = repositories.repo_id
    and events.collected_at >= repositories.valid_from
    and (events.collected_at < repositories.valid_to or repositories.valid_to is null)
