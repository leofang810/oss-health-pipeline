-- Reads the cleaned events as they are. This is the only model that touches the source,
-- so it is the only one that changes when the data moves from local files to Snowflake.
select
    event_id,
    event_type,
    action,
    actor_id,
    actor_login,
    is_bot,
    repo_id,
    repo_name,
    created_at,
    item_number,
    item_type,
    item_author_id,
    item_created_at,
    item_closed_at,
    item_merged_at,
    review_state,
    source_hour
from {{ source('github', 'events') }}
