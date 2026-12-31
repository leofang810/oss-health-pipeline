"""Download a day of GitHub events, one hour at a time, and keep only tracked tools.

For each hour: download the file (about 600 MB), check it, save the tracked tools'
events with every field intact, then delete the download.

Run from the project root:
    python ingestion/ingest_day.py 2026-12-27                  # all 24 hours
    python ingestion/ingest_day.py 2026-12-27 --hours 14 15    # only some hours

Output: data/raw/tracked/2026-12-27-15.json.gz
Hours already saved are skipped, so a failed run can simply be started again.
"""
import argparse
import csv
import gzip
import json
import sys
import time
import zlib
from collections import Counter
from datetime import date
from pathlib import Path

import requests

BASE_URL = "https://gharchive.open-digger.cn"
TOOLS_PATH = Path("config/tools.csv")
DOWNLOAD_DIR = Path("data/downloads")
OUTPUT_DIR = Path("data/raw/tracked")

ATTEMPTS = 4
# Judging by file sizes, the quietest hour of 2026-12-03 to 2026-12-30 had about 557,000
# events. Incomplete hours in November had roughly 250,000 to 430,000, and a broken GH
# Archive hour had 3,295.
MIN_EVENTS = 500_000
REQUIRED_TYPES = {"PushEvent", "PullRequestEvent", "IssuesEvent", "WatchEvent"}


class BadFileError(Exception):
    """The file is missing, damaged or incomplete."""


def read_tracked_ids(path: Path = TOOLS_PATH) -> set[int]:
    with open(path, newline="") as f:
        return {int(row["repo_id"]) for row in csv.DictReader(f)}


def download(url: str, target: Path) -> None:
    """Download to target, retrying if the connection or the server fails."""
    target.parent.mkdir(parents=True, exist_ok=True)
    for attempt in range(1, ATTEMPTS + 1):
        try:
            with requests.get(url, stream=True, timeout=60) as response:
                if response.status_code == 404:
                    raise BadFileError(f"not available: {url}")
                response.raise_for_status()
                with open(target, "wb") as f:
                    for chunk in response.iter_content(chunk_size=1024 * 1024):
                        f.write(chunk)
                expected = int(response.headers.get("Content-Length", 0))
            if expected and target.stat().st_size != expected:
                raise requests.ConnectionError("download was cut off")
            return
        except requests.RequestException as error:
            if attempt == ATTEMPTS:
                raise BadFileError(f"download failed {ATTEMPTS} times: {error}") from error
            wait = 5 * 2 ** (attempt - 1)
            print(f"  attempt {attempt} failed ({error}), retrying in {wait}s")
            time.sleep(wait)


def check_counts(counts: Counter) -> None:
    """Catch files that open fine but are missing most of their events."""
    total = sum(counts.values())
    if total < MIN_EVENTS:
        raise BadFileError(f"only {total:,} events, expected at least {MIN_EVENTS:,}")
    missing = REQUIRED_TYPES - set(counts)
    if missing:
        raise BadFileError(f"no events of type: {', '.join(sorted(missing))}")


def filter_file(source: Path, target: Path, tracked_ids: set[int]) -> tuple[int, int]:
    """Copy tracked tools' events, unchanged, to target. Returns (total, kept)."""
    target.parent.mkdir(parents=True, exist_ok=True)
    partial = target.with_name(target.name + ".part")
    counts: Counter = Counter()
    kept = 0
    try:
        # Reading to the end also makes gzip verify the file's checksum.
        with gzip.open(source, "rb") as events, gzip.open(partial, "wb") as out:
            for line in events:
                event = json.loads(line)
                counts[event["type"]] += 1
                # A few events have no repo ID, so use .get
                if event["repo"].get("id") in tracked_ids:
                    out.write(line)
                    kept += 1
    except (OSError, EOFError, zlib.error, ValueError, KeyError) as error:
        partial.unlink(missing_ok=True)
        raise BadFileError(f"file is damaged: {error!r}") from error

    try:
        check_counts(counts)
    except BadFileError:
        partial.unlink(missing_ok=True)
        raise
    # Renamed only after every check passes, so a saved file is always a good file.
    partial.replace(target)
    return sum(counts.values()), kept


def ingest_hour(day: date, hour: int, tracked_ids: set[int]) -> None:
    name = f"{day.isoformat()}-{hour}.json.gz"
    target = OUTPUT_DIR / name
    if target.exists():
        print(f"{name}: already saved, skipping")
        return

    started = time.monotonic()
    downloaded = DOWNLOAD_DIR / name
    try:
        download(f"{BASE_URL}/{name}", downloaded)
        total, kept = filter_file(downloaded, target, tracked_ids)
    finally:
        downloaded.unlink(missing_ok=True)
    print(f"{name}: {total:,} events, kept {kept:,} ({time.monotonic() - started:.0f}s)")


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("day", type=date.fromisoformat, help="UTC date, YYYY-MM-DD")
    parser.add_argument("--hours", type=int, nargs="+", choices=range(24),
                        default=list(range(24)), metavar="HOUR", help="0 to 23, UTC")
    args = parser.parse_args()

    tracked_ids = read_tracked_ids()
    failed = []
    for hour in args.hours:
        try:
            ingest_hour(args.day, hour, tracked_ids)
        except BadFileError as error:
            print(f"{args.day}-{hour}: FAILED, {error}")
            failed.append(hour)

    print(f"done: {len(args.hours) - len(failed)} of {len(args.hours)} hours")
    if failed:
        print("failed hours:", *failed)
    # A non-zero exit code tells Airflow that the run failed.
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
