"""Offline tests: a fake API stands in for OpenF1, so no network is needed."""

import gzip
import json
from datetime import datetime, timedelta, timezone

import yaml

from openf1_extract.client import OpenF1Client, ResponseTooLargeError
from openf1_extract.extract import Extractor
from openf1_extract.storage import LocalStore

END = (datetime.now(timezone.utc) - timedelta(days=3)).replace(microsecond=0)
START = END - timedelta(hours=2)

SESSIONS = [
    {"session_key": 1, "year": 2025, "session_type": "Race", "session_name": "Race",
     "circuit_short_name": "Monza", "is_cancelled": False,
     "date_start": START.isoformat(), "date_end": END.isoformat()},
    {"session_key": 2, "year": 2025, "session_type": "Practice", "session_name": "Practice 1",
     "circuit_short_name": "Monza", "is_cancelled": False,
     "date_start": (START - timedelta(days=2)).isoformat(),
     "date_end": (END - timedelta(days=2)).isoformat()},
    {"session_key": 3, "year": 2025, "session_type": "Race", "session_name": "Race",  # not finished
     "circuit_short_name": "Future", "is_cancelled": False,
     "date_start": datetime.now(timezone.utc).isoformat(),
     "date_end": (datetime.now(timezone.utc) + timedelta(hours=2)).isoformat()},
]


class FakeClient(OpenF1Client):
    """Returns canned data; car_data refuses windows longer than 1 hour."""

    def __init__(self):
        super().__init__(min_interval_s=0)
        self.calls = []

    def get(self, endpoint, params, ranges=None):
        self.calls.append((endpoint, dict(params), ranges))
        self.request_count += 1
        if endpoint == "sessions":
            return SESSIONS
        if endpoint == "drivers":
            return [{"driver_number": 1}, {"driver_number": 44}]
        if endpoint == "car_data":
            start, end = (datetime.fromisoformat(r[2]) for r in ranges)
            if end - start > timedelta(hours=1):
                raise ResponseTooLargeError("too much data")
            return [{"date": start.isoformat(), "speed": 300, "driver_number": params["driver_number"]}]
        return [{"session_key": params.get("session_key"), "v": 1}]


CFG = yaml.safe_load("""
seasons: [2025]
min_hours_since_session_end: 24
endpoints:
  - {name: sessions, scope: year}
  - {name: drivers, scope: session}
  - {name: laps, scope: session}
  - {name: intervals, scope: session, session_types: [Race]}
  - {name: car_data, scope: session_driver, session_types: [Race], split_by_time: true}
""")


def read_ndjson(path):
    return [json.loads(line) for line in gzip.decompress(path.read_bytes()).decode().splitlines()]


def test_full_run_layout_and_filters(tmp_path):
    client = FakeClient()
    Extractor(CFG, LocalStore(tmp_path), client).run([2025], None, None)

    # Unfinished session 3 is never touched (no live data).
    assert not any(p.get("session_key") == 3 for _, p, _ in client.calls)
    # intervals only for the race, not for practice.
    assert (tmp_path / "intervals/year=2025/session_key=1/part-000.json.gz").exists()
    assert not (tmp_path / "intervals/year=2025/session_key=2").exists()
    # car_data window (2h + 3h padding = 5h) was split into parts of <= 1h.
    parts = sorted((tmp_path / "car_data/year=2025/session_key=1/driver_number=44").glob("*.json.gz"))
    assert len(parts) >= 5
    assert read_ndjson(parts[0])[0]["driver_number"] == 44


def test_second_run_resumes_and_is_idempotent(tmp_path):
    store = LocalStore(tmp_path)
    Extractor(CFG, store, FakeClient()).run([2025], None, None)
    before = {p: p.read_bytes() for p in tmp_path.rglob("*.json.gz")}

    client2 = FakeClient()
    Extractor(CFG, store, client2).run([2025], None, None)
    # Only the year-level `sessions` call is repeated; every finished task is skipped.
    assert [c[0] for c in client2.calls] == ["sessions"]
    after = {p: p.read_bytes() for p in tmp_path.rglob("*.json.gz")}
    assert before == after  # same files, same bytes: no duplicates


def test_query_keeps_operators_and_encodes_plus():
    q = OpenF1Client.build_query({"session_key": 9158},
                                 [("date", ">=", "2023-09-16T13:00:00+00:00")])
    assert q == "session_key=9158&date>=2023-09-16T13%3A00%3A00%2B00%3A00"
