select repo_id, week_start, count(*) as row_count
from {{ ref('metrics_weekly') }}
group by repo_id, week_start
having count(*) > 1
