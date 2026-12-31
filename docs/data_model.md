# Data model

Built with dbt from the cleaned Parquet files.

## Tables

| Table | One row is | Purpose |
|---|---|---|
| `base_events` | one row of the source files | The only model that reads the source, so moving to Snowflake changes one place |
| `stg_events` | one GitHub event | Removes duplicates across files and works out the best date for each event |
| `fact_events` | one GitHub event | Counts of activity |
| `fact_items` | one issue or pull request | Opened, first response, and closed or merged times |
| `dim_repository` | one version of a repository's name | Tracks renames (type 2) |
| `dim_user` | one GitHub account | Bot flag |
| `dim_event_type` | one event type and action | Readable labels, such as "Pull request merged" |
| `dim_date` | one day | Week and month for grouping |
| `metrics_weekly` | one tool in one week | Feeds the dashboard |

Tables join on GitHub's numeric IDs, never on names.

## Which date to trust

| Event | Date to use | Why |
|---|---|---|
| Most events | `created_at` | The time GitHub recorded |
| Pushes | `created_at` | Arrive up to 41 hours late, so recent days are incomplete |
| Pull request closed without merging | `source_hour` | `created_at` was wrong for 96 of 128 checked. The real close time was in the file's hour for all 128 |
| Other pull request changes, such as labels | `source_hour` | Assumed to have the same problem. Many have dates weeks old, but there is no second source to check them against |

Checked on the files for 2026-12-27.

## Known limits

- Issues always include their opened and closed times. Most pull request events don't, so the opened time comes from an "opened" event or from any comment on that pull request.
- A pull request that was opened before the data starts and has no comments has no known opened time. It is left out of time-to-merge, and the number left out is reported.
- With one day loaded, 303 of 680 merged pull requests have no known opened time. That share should fall as more days are loaded. Until then, time-to-merge is unreliable.
- Time to first response only covers items that got a response. It says nothing about items nobody answered.
- Some projects, including Apache Spark, merge outside GitHub's merge button, so their pull requests look closed rather than merged.
- `metrics_weekly.is_complete` is false until all seven days of a week and the two days after it are loaded. The dashboard should only compare complete weeks.
