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
| `metrics_daily` | one tool on one day | Feeds the dashboard's daily charts |

Tables join on GitHub's numeric IDs, never on names.

## Which date to trust

| Event | Date to use | Why |
|---|---|---|
| Most events | `created_at` | The time GitHub recorded |
| Pushes | `created_at` | Arrive up to 56 hours late, so recent days are incomplete. The same goes for new and deleted branches |
| Pull request closed without merging | `source_hour` | `created_at` was wrong for 96 of 128 checked. The real close time was in the file's hour for all 128 |
| Any other event dated more than an hour before its file | `source_hour` | These events arrive promptly, so an old date is wrong. Discussion events, for example, carry the date the discussion started |
| Other pull request changes, such as labels | `source_hour` | Assumed to have the same problem. Many have dates weeks old, but there is no second source to check them against |

The closing times were checked on the files for 2026-12-27. The delays were measured on 2026-12-21 to 2026-12-29.

## Known limits

- **An account isn't always a person.** Known bots are flagged, but some people run AI agents through their personal accounts. From 2026-12-07 to 2026-12-27, several of the most active accounts had contributions at all 24 hours of the day, some with more than 200 in one day. Contributor and concentration measures therefore describe accounts, not people.
- **History starts on 2026-12-07.** The source, OpenDigger, was missing about half its events from 2026-11-03 to 2026-12-02. Its files stayed near 270 MB at every hour and on every day of the week, then jumped to 410-700 MB. Comparing weeks across that jump would show growth that didn't happen.

- **About 8% of pull requests are missing.** Ten spot checks of weekly pull request counts (Airflow, DuckDB, Milvus, Trino and LangChain, 2026-12-07 to 2026-12-27) found 1,863 of the 2,020 that GitHub's own search reports, or 92%. They ranged from 88% to 98%. Airflow stayed at 93-94% for three weeks, so trends within a tool are more reliable than exact counts.
- Issues always include their opened and closed times. Most pull request events don't, so the opened time comes from an "opened" event or from any comment on that pull request.
- A pull request that was opened before the data starts and has no comments has no known opened time. It is left out of time-to-merge, and the number left out is reported.
- For the week of 2026-12-21, 1,480 of 8,172 merged pull requests (18%) have no known opened time. With one day loaded, it was 45%, so the share falls as more days are loaded.
- Time to first response only covers items that got a response. It says nothing about items nobody answered.
- Some projects, including Apache Spark, merge outside GitHub's merge button, so their pull requests look closed rather than merged.
- `metrics_weekly.is_complete` is false until all seven days of a week and the three days after it are loaded. The dashboard should only compare complete weeks.
