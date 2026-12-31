-- Every distinct source event must reach fact_events. Returns a row if any are missing.
select source_events, fact_rows
from (
    select
        (select count(distinct event_id) from {{ ref('base_events') }}) as source_events,
        (select count(*) from {{ ref('fact_events') }}) as fact_rows
) as counts
where source_events <> fact_rows
