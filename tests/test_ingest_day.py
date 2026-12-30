import gzip
import json
from collections import Counter
from datetime import date

import pytest
import requests

import ingest_day as ing

DAY = date(2026, 12, 27)


@pytest.fixture(autouse=True)
def small_and_local(monkeypatch, tmp_path):
    monkeypatch.setattr(ing, "MIN_EVENTS", 4)
    monkeypatch.setattr(ing, "DOWNLOAD_DIR", tmp_path / "downloads")
    monkeypatch.setattr(ing, "OUTPUT_DIR", tmp_path / "tracked")
    monkeypatch.setattr(ing.time, "sleep", lambda seconds: None)


def good_events():
    repos = [{"id": 10}, {"id": 99}, {"id": 10}, {}]
    return [{"type": t, "repo": r, "payload": {"extra": 1}}
            for t, r in zip(sorted(ing.REQUIRED_TYPES), repos)]


def as_gzip(events):
    return gzip.compress(b"".join(json.dumps(e).encode() + b"\n" for e in events))


class FakeResponse:
    def __init__(self, body=b"", status=200, length=None):
        self.body, self.status_code = body, status
        self.headers = {"Content-Length": str(len(body) if length is None else length)}

    def __enter__(self):
        return self

    def __exit__(self, *args):
        pass

    def raise_for_status(self):
        if self.status_code >= 400:
            raise requests.HTTPError(str(self.status_code))

    def iter_content(self, chunk_size):
        yield self.body


def serve(monkeypatch, *responses):
    """Return each response in turn, and record how many requests were made."""
    calls = []

    def fake_get(url, **kwargs):
        calls.append(url)
        return responses[min(len(calls), len(responses)) - 1]

    monkeypatch.setattr(ing.requests, "get", fake_get)
    return calls


def saved_files():
    return [p.name for p in ing.OUTPUT_DIR.glob("*")] if ing.OUTPUT_DIR.exists() else []


def test_keeps_tracked_events_unchanged_and_deletes_the_download(monkeypatch):
    events = good_events()
    serve(monkeypatch, FakeResponse(as_gzip(events)))
    ing.ingest_hour(DAY, 5, {10})
    assert saved_files() == ["2026-12-27-5.json.gz"]
    with gzip.open(ing.OUTPUT_DIR / "2026-12-27-5.json.gz") as f:
        assert [json.loads(line) for line in f] == [events[0], events[2]]
    assert list(ing.DOWNLOAD_DIR.glob("*")) == []


def test_saved_hour_is_not_downloaded_again(monkeypatch):
    calls = serve(monkeypatch, FakeResponse(as_gzip(good_events())))
    ing.ingest_hour(DAY, 5, {10})
    ing.ingest_hour(DAY, 5, {10})
    assert len(calls) == 1


def test_retries_after_server_error_and_cut_off_download(monkeypatch):
    body = as_gzip(good_events())
    calls = serve(monkeypatch, FakeResponse(status=503),
                  FakeResponse(body[:20], length=len(body)), FakeResponse(body))
    ing.ingest_hour(DAY, 5, {10})
    assert len(calls) == 3
    assert saved_files() == ["2026-12-27-5.json.gz"]


def test_missing_file_fails_without_retrying(monkeypatch):
    calls = serve(monkeypatch, FakeResponse(status=404))
    with pytest.raises(ing.BadFileError, match="not available"):
        ing.ingest_hour(DAY, 5, {10})
    assert len(calls) == 1


@pytest.mark.parametrize("body", [
    as_gzip(good_events())[:-12],  # damaged gzip
    as_gzip(good_events()[:2]),    # too few events
    as_gzip([{"type": "IssuesEvent", "repo": {"id": 10}}] * 5),  # no pushes
    gzip.compress(b"not json\n"),
])
def test_bad_files_are_never_saved(monkeypatch, body):
    serve(monkeypatch, FakeResponse(body))
    with pytest.raises(ing.BadFileError):
        ing.ingest_hour(DAY, 5, {10})
    assert saved_files() == []


def test_the_broken_gh_archive_hour_would_be_rejected(monkeypatch):
    monkeypatch.setattr(ing, "MIN_EVENTS", 100_000)
    with pytest.raises(ing.BadFileError, match="only 3,295 events"):
        ing.check_counts(Counter({"PullRequestEvent": 3295}))
