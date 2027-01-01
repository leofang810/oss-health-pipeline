"""Export the finished metrics to small CSV files that the dashboard reads.

The dashboard never connects to Snowflake, so its public link costs nothing to run and
keeps working after the Snowflake trial ends.

Run from the project root:
    python dashboard/export_data.py                                   # from Snowflake
    python dashboard/export_data.py --duckdb data/warehouse.duckdb    # from a local build
"""
import argparse
import csv
import json
import os
import sys
from datetime import datetime, timezone
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "ingestion"))
OUTPUT_DIR = Path("dashboard/data")

QUERIES = {
    "metrics_weekly": "select * from {schema}.metrics_weekly order by week_start, repo_id",
    "metrics_daily": "select * from {schema}.metrics_daily order by activity_date, repo_id",
    "pipeline_days": """
        select
            cast(collected_at as date) as loaded_date,
            count(distinct collected_at) as hours_loaded,
            count(*) as events
        from {schema}.fact_events
        group by cast(collected_at as date)
        order by loaded_date
    """,
}


def dbt_results() -> dict:
    """How many dbt checks passed in the latest build, if its results file is available."""
    path = Path(os.environ.get("DBT_TARGET_PATH", "dbt/target")) / "run_results.json"
    if not path.exists():
        return {"checks_passed": None, "checks_total": None}
    results = json.loads(path.read_text())["results"]
    passed = sum(result["status"] in ("success", "pass") for result in results)
    return {"checks_passed": passed, "checks_total": len(results)}


def export(cursor, schema: str) -> None:
    OUTPUT_DIR.mkdir(parents=True, exist_ok=True)
    partials = []
    for name, query in QUERIES.items():
        cursor.execute(query.format(schema=schema))
        columns = [column[0].lower() for column in cursor.description]
        rows = cursor.fetchall()
        if not rows:
            raise RuntimeError(f"{name} is empty. The old export was kept.")
        partial = OUTPUT_DIR / f"{name}.csv.part"
        with open(partial, "w", newline="") as f:
            writer = csv.writer(f, lineterminator="\n")
            writer.writerow(columns)
            writer.writerows(rows)
        partials.append(partial)
        print(f"{name}: {len(rows):,} rows")

    # Replaced only after every query has worked, so the files always belong together.
    for partial in partials:
        partial.replace(partial.with_suffix(""))

    status = {"exported_at": datetime.now(timezone.utc).isoformat(timespec="seconds"), **dbt_results()}
    (OUTPUT_DIR / "status.json").write_text(json.dumps(status, indent=2) + "\n")


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--duckdb", help="path to a local DuckDB build")
    args = parser.parse_args()

    if args.duckdb:
        import duckdb

        connection, schema = duckdb.connect(args.duckdb, read_only=True), "main"
    else:
        from dotenv import load_dotenv

        from load_snowflake import connect

        load_dotenv()
        connection, schema = connect(), "analytics"
    try:
        export(connection.cursor(), schema)
    finally:
        connection.close()


if __name__ == "__main__":
    main()
