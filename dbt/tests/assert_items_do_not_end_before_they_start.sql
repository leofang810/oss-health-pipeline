select *
from {{ ref('fact_items') }}
where hours_to_close < 0 or hours_to_first_response < 0
