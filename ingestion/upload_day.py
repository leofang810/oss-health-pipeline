"""Upload one finished day to S3: the tracked tools' raw events and the cleaned Parquet.

Run from the project root, after ingest_day.py and clean_events.py:
    python ingestion/upload_day.py 2026-12-27

S3 layout:
    raw/2026-12-27-15.json.gz
    clean/source_hour=2026-12-27-15/event_date=2026-12-27/part-....parquet

Settings come from .env: AWS_PROFILE, AWS_REGION, S3_BUCKET
"""
import argparse
import os
import sys
from datetime import date
from pathlib import Path

import boto3
from dotenv import load_dotenv

RAW_DIR = Path("data/raw/tracked")
CLEAN_DIR = Path("data/clean")


class NotReadyError(Exception):
    """The day isn't complete on this laptop, so nothing should be uploaded."""


def collect_files(day: date) -> dict[str, Path]:
    """Map each S3 key to its local file. Fails unless all 24 hours are finished."""
    files, missing = {}, []
    for hour in range(24):
        name = f"{day.isoformat()}-{hour}"
        raw = RAW_DIR / f"{name}.json.gz"
        clean = CLEAN_DIR / f"source_hour={name}"
        parquet = sorted(clean.glob("event_date=*/*.parquet"))
        # Spark writes _SUCCESS only after all of a folder's files are complete.
        if not raw.exists() or not (clean / "_SUCCESS").exists() or not parquet:
            missing.append(str(hour))
            continue
        files[f"raw/{raw.name}"] = raw
        for path in parquet:
            files[f"clean/{path.relative_to(CLEAN_DIR).as_posix()}"] = path
    if missing:
        raise NotReadyError(f"hours not downloaded and cleaned yet: {', '.join(missing)}")
    return files


def list_day(s3, bucket: str, day: date) -> dict[str, int]:
    """Everything already in S3 for this day, as {key: size}."""
    found = {}
    for hour in range(24):
        name = f"{day.isoformat()}-{hour}"
        # The "." and "/" stop hour 1 from also matching hours 10 to 19.
        for prefix in (f"raw/{name}.", f"clean/source_hour={name}/"):
            pages = s3.get_paginator("list_objects_v2").paginate(Bucket=bucket, Prefix=prefix)
            for page in pages:
                found.update({item["Key"]: item["Size"] for item in page.get("Contents", [])})
    return found


def upload_day(s3, bucket: str, day: date) -> None:
    files = collect_files(day)
    for key, path in files.items():
        s3.upload_file(str(path), bucket, key)

    # Spark gives Parquet files new random names on every run. Without this step,
    # rerunning a day would leave the old copies behind and double its events.
    stale = sorted(set(list_day(s3, bucket, day)) - set(files))
    for key in stale:
        s3.delete_object(Bucket=bucket, Key=key)

    expected = {key: path.stat().st_size for key, path in files.items()}
    if list_day(s3, bucket, day) != expected:
        raise RuntimeError("S3 does not match the local files. Run the upload again.")
    size_mb = sum(expected.values()) / 1_000_000
    print(f"{day}: {len(files)} files, {size_mb:.1f} MB in S3 | old files removed: {len(stale)}")


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("day", type=date.fromisoformat, help="UTC date, YYYY-MM-DD")
    args = parser.parse_args()

    load_dotenv()
    # Indexing fails loudly if a setting is missing. Without a named profile, boto3
    # would silently use the laptop's default AWS login, which is another account.
    session = boto3.Session(
        profile_name=os.environ["AWS_PROFILE"], region_name=os.environ["AWS_REGION"]
    )
    try:
        upload_day(session.client("s3"), os.environ["S3_BUCKET"], args.day)
    except NotReadyError as error:
        print(f"Nothing uploaded: {error}")
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
