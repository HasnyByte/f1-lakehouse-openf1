"""Extract OpenF1 historical data into a landing zone (bronze source files).

Usage:
    python -m openf1_extract.extract --target local --root ./landing --seasons 2024 \
        --only sessions,meetings,drivers,laps --max-sessions 1
    python -m openf1_extract.extract --target volume --root /Volumes/f1/raw/landing \
        --max-minutes 330

Design:
  * Landing layout (deterministic, so re-runs overwrite instead of duplicating):
      {endpoint}/year={Y}/[session_key={K}/][driver_number={D}/]part-NNN.json.gz
    Each file is gzip NDJSON: one raw API record per line, unchanged.
  * Year-level reference data (meetings, sessions) is refetched every run, because
    the current season's calendar keeps changing. Everything else is skipped once
    the manifest marks it done.
  * Work is done session by session, so a run stopped by --max-minutes leaves
    whole sessions behind it and the next run continues where it stopped.
"""

from __future__ import annotations

import argparse
import gzip
import json
import logging
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

import yaml

from .client import OpenF1Client, ResponseTooLargeError
from .manifest import Manifest
from .storage import LocalStore, Store, VolumeStore

log = logging.getLogger("openf1_extract")

MIN_WINDOW = timedelta(minutes=5)
TELEMETRY_PAD_BEFORE = timedelta(hours=2)   # cars run before the official start
TELEMETRY_PAD_AFTER = timedelta(hours=1)


class TimeBudgetExceeded(Exception):
    pass


def parse_ts(value: str) -> datetime:
    return datetime.fromisoformat(value.replace("Z", "+00:00"))


def to_ndjson_gz(records: list[dict[str, Any]]) -> bytes:
    lines = "\n".join(json.dumps(r, separators=(",", ":"), ensure_ascii=False) for r in records)
    return gzip.compress(lines.encode("utf-8"), mtime=0)  # mtime=0: identical input -> identical bytes


class Extractor:
    def __init__(self, cfg: dict[str, Any], store: Store, client: OpenF1Client,
                 deadline: float | None = None):
        self.cfg = cfg
        self.store = store
        self.client = client
        self.manifest = Manifest(store)
        self.deadline = deadline

    # -- helpers ----------------------------------------------------------
    def _check_time(self) -> None:
        if self.deadline and time.monotonic() > self.deadline:
            raise TimeBudgetExceeded

    def _write(self, rel_dir: str, parts: list[list[dict[str, Any]]]) -> int:
        rows = 0
        for i, records in enumerate(parts):
            self.store.write_bytes(f"{rel_dir}/part-{i:03d}.json.gz", to_ndjson_gz(records))
            rows += len(records)
        return rows

    def _fetch_windowed(self, endpoint: str, params: dict[str, Any],
                        start: datetime, end: datetime) -> list[list[dict[str, Any]]]:
        """Fetch [start, end); if the API says it is too large, split it in half."""
        try:
            records = self.client.get(endpoint, params, ranges=[
                ("date", ">=", start.isoformat()), ("date", "<", end.isoformat())])
            return [records] if records else []
        except ResponseTooLargeError:
            if end - start <= MIN_WINDOW:
                raise
            mid = start + (end - start) / 2
            log.info("  %s too large, splitting %s .. %s", endpoint, start, end)
            return (self._fetch_windowed(endpoint, params, start, mid)
                    + self._fetch_windowed(endpoint, params, mid, end))

    # -- task runners -----------------------------------------------------
    def run_year(self, ep: dict[str, Any], year: int) -> list[dict[str, Any]]:
        records = self.client.get(ep["name"], {"year": year})
        rows = self._write(f"{ep['name']}/year={year}", [records])
        self.manifest.mark_done(f"{ep['name']}|{year}", rows=rows, year=year)
        log.info("%s %s: %d rows", ep["name"], year, rows)
        return records

    def run_session(self, ep: dict[str, Any], s: dict[str, Any]) -> None:
        task_id = f"{ep['name']}|{s['session_key']}"
        if self.manifest.is_done(task_id):
            return
        self._check_time()
        records = self.client.get(ep["name"], {"session_key": s["session_key"]})
        rel = f"{ep['name']}/year={s['year']}/session_key={s['session_key']}"
        rows = self._write(rel, [records] if records else [])
        info: dict[str, Any] = {"rows": rows, "year": s["year"]}
        if ep["name"] == "drivers":
            info["driver_numbers"] = sorted({r["driver_number"] for r in records})
        self.manifest.mark_done(task_id, **info)

    def run_session_driver(self, ep: dict[str, Any], s: dict[str, Any], driver: int) -> None:
        task_id = f"{ep['name']}|{s['session_key']}|{driver}"
        if self.manifest.is_done(task_id):
            return
        self._check_time()
        params = {"session_key": s["session_key"], "driver_number": driver}
        if ep.get("split_by_time"):
            parts = self._fetch_windowed(ep["name"], params,
                                         parse_ts(s["date_start"]) - TELEMETRY_PAD_BEFORE,
                                         parse_ts(s["date_end"]) + TELEMETRY_PAD_AFTER)
        else:
            records = self.client.get(ep["name"], params)
            parts = [records] if records else []
        rel = f"{ep['name']}/year={s['year']}/session_key={s['session_key']}/driver_number={driver}"
        rows = self._write(rel, parts)
        self.manifest.mark_done(task_id, rows=rows, files=len(parts), year=s["year"])

    # -- orchestration ----------------------------------------------------
    def eligible_sessions(self, sessions: list[dict[str, Any]]) -> list[dict[str, Any]]:
        cutoff = datetime.now(timezone.utc) - timedelta(hours=self.cfg["min_hours_since_session_end"])
        out = [s for s in sessions
               if not s.get("is_cancelled") and s.get("date_end") and parse_ts(s["date_end"]) <= cutoff]
        return sorted(out, key=lambda s: s["date_start"])

    def run(self, seasons: list[int], only: set[str] | None, max_sessions: int | None) -> None:
        endpoints = [e for e in self.cfg["endpoints"] if not only or e["name"] in only]
        by_scope = {sc: [e for e in endpoints if e["scope"] == sc]
                    for sc in ("year", "session", "session_driver")}
        done_sessions = 0
        try:
            for year in seasons:
                sessions: list[dict[str, Any]] = []
                for ep in self.cfg["endpoints"]:            # sessions are always needed
                    if ep["scope"] == "year" and (ep in by_scope["year"] or ep["name"] == "sessions"):
                        recs = self.run_year(ep, year)
                        if ep["name"] == "sessions":
                            sessions = recs
                for s in self.eligible_sessions(sessions):
                    if max_sessions is not None and done_sessions >= max_sessions:
                        return
                    self._run_one_session(s, by_scope)
                    done_sessions += 1
                    self.manifest.save()
        except TimeBudgetExceeded:
            log.warning("Time budget reached; stopping cleanly. The next run resumes from here.")
        finally:
            self.manifest.save(force=True)
            log.info("Requests this run: %d", self.client.request_count)

    def _run_one_session(self, s: dict[str, Any], by_scope: dict[str, list[dict[str, Any]]]) -> None:
        stype = s.get("session_type")
        log.info("Session %s %s %s (%s)", s["session_key"], s["year"],
                 s.get("circuit_short_name"), s.get("session_name"))
        for ep in by_scope["session"]:
            if ep.get("session_types") and stype not in ep["session_types"]:
                continue
            self.run_session(ep, s)

        telemetry = [ep for ep in by_scope["session_driver"]
                     if not ep.get("session_types") or stype in ep["session_types"]]
        if not telemetry:
            return
        drivers_task = f"drivers|{s['session_key']}"
        if not self.manifest.is_done(drivers_task):
            self.run_session({"name": "drivers", "scope": "session"}, s)
        for ep in telemetry:
            for d in self.manifest.tasks[drivers_task].get("driver_numbers", []):
                self.run_session_driver(ep, s, d)


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--config", default="config/endpoints.yml")
    ap.add_argument("--target", choices=["local", "volume"], default="local")
    ap.add_argument("--root", default="./landing", help="local folder or /Volumes/<catalog>/<schema>/<volume>")
    ap.add_argument("--seasons", help="comma-separated, overrides config")
    ap.add_argument("--only", help="comma-separated endpoint names")
    ap.add_argument("--max-sessions", type=int, help="stop after N sessions (for testing)")
    ap.add_argument("--max-minutes", type=float, help="stop cleanly after this many minutes")
    args = ap.parse_args()

    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    cfg = yaml.safe_load(Path(args.config).read_text())
    seasons = [int(y) for y in args.seasons.split(",")] if args.seasons else cfg["seasons"]
    only = set(args.only.split(",")) if args.only else None
    store: Store = LocalStore(args.root) if args.target == "local" else VolumeStore(args.root)
    deadline = time.monotonic() + args.max_minutes * 60 if args.max_minutes else None

    log.info("Extracting seasons %s into %s", seasons, store.describe())
    Extractor(cfg, store, OpenF1Client(), deadline).run(seasons, only, args.max_sessions)


if __name__ == "__main__":
    main()
