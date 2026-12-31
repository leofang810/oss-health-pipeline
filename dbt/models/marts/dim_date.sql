with days as (

    {{ dbt.date_spine("day", "cast('2011-01-01' as date)", "cast('2031-01-01' as date)") }}

)

select
    cast(date_day as date) as date_day,
    cast({{ dbt.date_trunc('week', 'date_day') }} as date) as week_start,
    cast({{ dbt.date_trunc('month', 'date_day') }} as date) as month_start,
    extract(year from date_day) as year_number
from days
