-- One row per account, with its most recent login. People can change their login.
select
    actor_id as user_id,
    actor_login as login,
    is_bot
from {{ ref('stg_events') }}
qualify row_number() over (partition by actor_id order by collected_at desc, event_id desc) = 1
