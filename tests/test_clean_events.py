import pytest

import clean_events as ce


@pytest.fixture(scope="session")
def spark():
    session = ce.build_spark()
    yield session
    session.stop()


def make_events(spark, rows):
    columns = "event_id string, actor_login string, repo_id long, created_at string"
    df = spark.createDataFrame(rows, columns)
    return df.withColumn("created_at", ce.F.to_timestamp("created_at"))


def test_listing_a_tool_twice_does_not_duplicate_events(spark):
    events = make_events(spark, [
        ("1", "ana", 10, "2026-12-27T15:00:00Z"),
        ("2", "ana", 99, "2026-12-27T15:00:00Z"),
        ("3", "ana", None, "2026-12-27T15:00:00Z"),
    ])
    tools = spark.createDataFrame([(10,), (10,)], "repo_id long")
    kept = ce.keep_tracked_tools(events, tools).collect()
    assert [row.event_id for row in kept] == ["1"]


def test_remove_duplicates_keeps_one_row_per_event(spark):
    row = ("1", "ana", 10, "2026-12-27T15:00:00Z")
    events = make_events(spark, [row, row, ("2", "ana", 10, "2026-12-27T15:00:00Z")])
    assert ce.remove_duplicates(events).count() == 2


def test_flag_bots(spark):
    expected = {
        "dependabot[bot]": True,
        "duckdb-bot": True,
        "oss-ci-robot": True,
        "Copilot": True,
        "ana": False,
        "JoTalbot": False,
        "bottrall": False,
        None: False,
    }
    rows = [(str(i), login, 10, "2026-12-27T15:00:00Z") for i, login in enumerate(expected)]
    flagged = ce.flag_bots(make_events(spark, rows), ce.read_bots(spark)).collect()
    assert {row.actor_login: row.is_bot for row in flagged} == expected


def test_rerun_replaces_only_its_own_hour(spark, tmp_path):
    out = str(tmp_path)
    hour_15 = make_events(spark, [("1", "ana", 10, "2026-12-26T23:30:00Z")])
    hour_16 = make_events(spark, [("2", "ana", 10, "2026-12-26T23:45:00Z")])
    ce.write_events(hour_15, out, "2026-12-27-15")
    ce.write_events(hour_16, out, "2026-12-27-16")
    ce.write_events(hour_15, out, "2026-12-27-15")

    saved = spark.read.parquet(out).collect()
    assert sorted(row.event_id for row in saved) == ["1", "2"]
    # A late event is filed under the UTC day it happened, not the day it arrived.
    assert {str(row.event_date) for row in saved} == {"2026-12-26"}


def test_source_hour_comes_from_the_filename():
    assert ce.source_hour_from("data/raw/2026-12-27-5.json.gz") == "2026-12-27-5"
    with pytest.raises(ValueError):
        ce.source_hour_from("data/raw/events.json.gz")
