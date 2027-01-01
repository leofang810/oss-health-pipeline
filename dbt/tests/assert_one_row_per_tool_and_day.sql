select repo_id, activity_date, count(*) as row_count
from {{ ref('metrics_daily') }}
group by repo_id, activity_date
having count(*) > 1
