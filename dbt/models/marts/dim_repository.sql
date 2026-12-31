-- Type 2 slowly changing dimension: a new row each time a repository's name changes.
-- It is rebuilt from the event history, so a backfill corrects the dates by itself.
with name_per_hour as (

    select repo_id, repo_name, collected_at
    from {{ ref('stg_events') }}
    qualify row_number() over (partition by repo_id, collected_at order by event_id desc) = 1

),

name_changes as (

    select repo_id, repo_name, collected_at
    from name_per_hour
    qualify
        lag(repo_name) over (partition by repo_id order by collected_at) is null
        or lag(repo_name) over (partition by repo_id order by collected_at) <> repo_name

),

versions as (

    select
        repo_id,
        repo_name,
        row_number() over (partition by repo_id order by collected_at) as version_number,
        collected_at as valid_from,
        lead(collected_at) over (partition by repo_id order by collected_at) as valid_to
    from name_changes

),

with_tools as (

    -- Starts from the tool list, so tools with no events yet still appear.
    select
        tools.repo_id,
        coalesce(versions.repo_name, tools.repo_name) as repo_name,
        coalesce(versions.version_number, 1) as version_number,
        -- The first name we saw also covers everything before we saw it.
        case
            when coalesce(versions.version_number, 1) = 1 then cast('1900-01-01' as timestamp)
            else versions.valid_from
        end as valid_from,
        versions.valid_to,
        tools.category,
        tools.status
    from {{ ref('tools') }} as tools
    left join versions on tools.repo_id = versions.repo_id

)

select
    md5(cast(repo_id as {{ dbt.type_string() }}) || ':' || cast(version_number as {{ dbt.type_string() }})) as repository_key,
    repo_id,
    repo_name,
    category,
    status,
    valid_from,
    valid_to,
    valid_to is null as is_current
from with_tools
