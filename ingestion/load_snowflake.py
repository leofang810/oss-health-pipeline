"""Load finished days of cleaned events into Snowflake.

Run from the project root, after clean_events.py:
    python ingestion/load_snowflake.py 2026-12-27
    python ingestion/load_snowflake.py 2026-12-21 2026-12-30    # first and last day

A day has hundreds of tiny Parquet files, so they are merged into one before uploading.
Each day is replaced in a single transaction: a rerun never duplicates events, and a
failure leaves the old data in place.

Settings come from .env: SNOWFLAKE_ACCOUNT, SNOWFLAKE_USER, SNOWFLAKE_PRIVATE_KEY_PATH
"""
import argparse
import os
import sys
import tempfile
from datetime import date, timedelta
from pathlib import Path

import duckdb
import snowflake.connector
from dotenv import load_dotenv

import upload_day

COLUMNS = """event_id, event_type, action, actor_id, actor_login, is_bot, repo_id, repo_name,
    created_at, item_number, item_type, item_author_id, item_created_at, item_closed_at,
    item_merged_at, review_state, source_hour"""
SUMMARY = "count(*), count(distinct event_id), min(created_at), max(created_at)"


def merge_day(day: date, target: Path) -> tuple:
    """Write the day's events to one Parquet file and return a summary to check against."""
    upload_day.collect_files(day)  # raises NotReadyError unless all 24 hours are finished
    source = f"{upload_day.CLEAN_DIR}/source_hour={day.isoformat()}-*/*/*.parquet"
    with duckdb.connect() as db:
        db.execute(f"""
            copy (
                select {COLUMNS}
                from read_parquet('{source}', hive_partitioning = true, hive_types_autocast = false)
            ) to '{target}' (format parquet)
        """)
        return db.execute(f"select {SUMMARY} from read_parquet('{target}')").fetchone()


def load_day(connection, day: date) -> None:
    pattern = f"{day.isoformat()}-%"
    with tempfile.TemporaryDirectory() as folder, connection.cursor() as cursor:
        merged = Path(folder) / f"{day.isoformat()}.parquet"
        expected = merge_day(day, merged)
        # "@~" is the pipeline user's own private storage area inside Snowflake.
        cursor.execute(f"put 'file://{merged}' @~/oss_health/ overwrite = true auto_compress = false")
        try:
            cursor.execute("begin")
            cursor.execute("delete from raw.events where source_hour like %s", (pattern,))
            cursor.execute(f"""
                copy into raw.events from @~/oss_health/
                files = ('{merged.name}')
                file_format = (type = parquet use_logical_type = true)
                match_by_column_name = case_insensitive
                on_error = abort_statement
                force = true
            """)
            cursor.execute(f"select {SUMMARY} from raw.events where source_hour like %s", (pattern,))
            loaded = cursor.fetchone()
            if tuple(loaded) != tuple(expected):
                raise RuntimeError(f"{day}: expected {expected}, but Snowflake has {loaded}")
            cursor.execute("commit")
        except Exception:
            cursor.execute("rollback")
            raise
        cursor.execute(f"remove @~/oss_health/{merged.name}")
    print(f"{day}: {expected[0]:,} events in Snowflake")


def connect():
    """Sign in as the pipeline's service user, with its key file."""
    return snowflake.connector.connect(
        account=os.environ["SNOWFLAKE_ACCOUNT"],
        user=os.environ["SNOWFLAKE_USER"],
        private_key_file=os.environ["SNOWFLAKE_PRIVATE_KEY_PATH"],
        role="oss_health_role",
        warehouse="oss_health_wh",
        database="oss_health",
    )


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("first_day", type=date.fromisoformat, help="UTC date, YYYY-MM-DD")
    parser.add_argument("last_day", type=date.fromisoformat, nargs="?")
    args = parser.parse_args()
    last_day = args.last_day or args.first_day
    if last_day < args.first_day:
        parser.error("last_day is before first_day")

    load_dotenv()
    connection = connect()
    try:
        day = args.first_day
        while day <= last_day:
            load_day(connection, day)
            day += timedelta(days=1)
    except upload_day.NotReadyError as error:
        print(f"{day}: not loaded, {error}")
        return 1
    finally:
        connection.close()
    return 0


if __name__ == "__main__":
    sys.exit(main())
