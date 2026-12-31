from datetime import date

import duckdb
import pytest

import load_snowflake as load

DAY = date(2026, 12, 27)


@pytest.fixture
def full_day(monkeypatch, tmp_path):
    """24 finished hours with one event each. Hour 3 has a second, late event."""
    monkeypatch.setattr(load.upload_day, "RAW_DIR", tmp_path / "raw")
    monkeypatch.setattr(load.upload_day, "CLEAN_DIR", tmp_path / "clean")
    (tmp_path / "raw").mkdir()
    for hour in range(24):
        write_hour(tmp_path, hour, "2026-12-27")
    write_hour(tmp_path, 3, "2026-12-25")


def write_hour(root, hour, event_date):
    name = f"{DAY}-{hour}"
    (root / "raw" / f"{name}.json.gz").touch()
    folder = root / "clean" / f"source_hour={name}"
    (folder / f"event_date={event_date}").mkdir(parents=True)
    (folder / "_SUCCESS").touch()
    # Spark gives files in different event_date folders the same name.
    duckdb.sql(f"""
        copy (
            select '{hour}-{event_date}' as event_id, 'PushEvent' as event_type,
                null::varchar as action, 1::bigint as actor_id, 'ana' as actor_login,
                false as is_bot, 10::bigint as repo_id, 'a/b' as repo_name,
                timestamp '{event_date} 05:00:00' as created_at, null::bigint as item_number,
                null::varchar as item_type, null::bigint as item_author_id,
                null::timestamp as item_created_at, null::timestamp as item_closed_at,
                null::timestamp as item_merged_at, null::varchar as review_state
        ) to '{folder}/event_date={event_date}/part-0.parquet' (format parquet)
    """)


class FakeSnowflake:
    """Records statements, and answers the check query with a chosen summary."""

    def __init__(self, summary):
        self.summary, self.statements = summary, []

    def cursor(self):
        return self

    def __enter__(self):
        return self

    def __exit__(self, *args):
        pass

    def execute(self, sql, params=None):
        self.statements.append(sql.split()[0])

    def fetchone(self):
        return self.summary


def test_merge_keeps_every_event_and_its_source_hour(full_day, tmp_path):
    target = tmp_path / "day.parquet"
    summary = load.merge_day(DAY, target)
    assert summary[:2] == (25, 25)
    hours = duckdb.sql(f"select count(distinct source_hour) from '{target}'").fetchall()
    assert hours == [(24,)]


def test_day_is_replaced_in_one_transaction(full_day, tmp_path):
    summary = load.merge_day(DAY, tmp_path / "day.parquet")
    fake = FakeSnowflake(summary)
    load.load_day(fake, DAY)
    assert fake.statements == ["put", "begin", "delete", "copy", "select", "commit", "remove"]


def test_wrong_count_is_rolled_back(full_day):
    fake = FakeSnowflake((24, 24, None, None))
    with pytest.raises(RuntimeError, match="expected"):
        load.load_day(fake, DAY)
    assert fake.statements[-1] == "rollback"
    assert "commit" not in fake.statements
