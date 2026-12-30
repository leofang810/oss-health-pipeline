from datetime import date
from pathlib import Path

import pytest

import upload_day as up

DAY = date(2026, 12, 27)


class FakeS3:
    """Stores {key: size} in memory instead of calling AWS."""

    def __init__(self):
        self.objects = {}

    def upload_file(self, path, bucket, key):
        self.objects[key] = Path(path).stat().st_size

    def delete_object(self, Bucket, Key):
        del self.objects[Key]

    def get_paginator(self, name):
        return self

    def paginate(self, Bucket, Prefix):
        yield {"Contents": [{"Key": k, "Size": s} for k, s in self.objects.items()
                            if k.startswith(Prefix)]}


def write_hour(hour, part="part-a"):
    name = f"{DAY}-{hour}"
    up.RAW_DIR.mkdir(parents=True, exist_ok=True)
    (up.RAW_DIR / f"{name}.json.gz").write_bytes(b"raw")
    folder = up.CLEAN_DIR / f"source_hour={name}"
    (folder / "event_date=2026-12-27").mkdir(parents=True, exist_ok=True)
    (folder / "event_date=2026-12-27" / f"{part}.parquet").write_bytes(b"clean")
    (folder / "_SUCCESS").touch()


@pytest.fixture
def full_day(monkeypatch, tmp_path):
    monkeypatch.setattr(up, "RAW_DIR", tmp_path / "raw")
    monkeypatch.setattr(up, "CLEAN_DIR", tmp_path / "clean")
    for hour in range(24):
        write_hour(hour)


def test_uploads_raw_and_clean_files(full_day):
    s3 = FakeS3()
    up.upload_day(s3, "bucket", DAY)
    assert len(s3.objects) == 48
    assert "raw/2026-12-27-5.json.gz" in s3.objects
    assert "clean/source_hour=2026-12-27-5/event_date=2026-12-27/part-a.parquet" in s3.objects


def test_rerun_replaces_old_files_and_leaves_other_days_alone(full_day):
    s3 = FakeS3()
    other_day = "clean/source_hour=2026-12-26-1/event_date=2026-12-26/part-z.parquet"
    s3.objects[other_day] = 1
    up.upload_day(s3, "bucket", DAY)

    folder = up.CLEAN_DIR / "source_hour=2026-12-27-1" / "event_date=2026-12-27"
    (folder / "part-a.parquet").unlink()
    write_hour(1, part="part-b")
    up.upload_day(s3, "bucket", DAY)

    prefix = "clean/source_hour=2026-12-27-1/"
    assert [Path(k).name for k in s3.objects if k.startswith(prefix)] == ["part-b.parquet"]
    assert other_day in s3.objects
    assert len(s3.objects) == 49


def test_incomplete_day_uploads_nothing(full_day):
    (up.CLEAN_DIR / "source_hour=2026-12-27-7" / "_SUCCESS").unlink()
    s3 = FakeS3()
    with pytest.raises(up.NotReadyError, match="7"):
        up.upload_day(s3, "bucket", DAY)
    assert s3.objects == {}
