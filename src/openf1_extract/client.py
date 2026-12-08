"""HTTP client for the OpenF1 REST API with rate limiting and retries.

Free (unauthenticated) historical access is limited to 3 requests/second and
30 requests/minute, so the binding limit is one request every 2 seconds.
"""

from __future__ import annotations

import logging
import time
from dataclasses import dataclass, field
from typing import Any
from urllib.parse import quote

import requests

log = logging.getLogger(__name__)

BASE_URL = "https://api.openf1.org/v1"


class ResponseTooLargeError(Exception):
    """The API refused the query because it would return too much data."""


@dataclass
class OpenF1Client:
    base_url: str = BASE_URL
    min_interval_s: float = 2.1        # 30 req/min -> 2.0 s; small safety margin
    max_retries: int = 6
    timeout_s: float = 120.0
    session: requests.Session = field(default_factory=requests.Session)
    _last_request_at: float = 0.0
    request_count: int = 0

    def _throttle(self) -> None:
        wait = self.min_interval_s - (time.monotonic() - self._last_request_at)
        if wait > 0:
            time.sleep(wait)
        self._last_request_at = time.monotonic()

    @staticmethod
    def build_query(params: dict[str, Any], ranges: list[tuple[str, str, str]] | None = None) -> str:
        """Equality filters plus range filters such as ("date", ">=", "2024-03-02T15:00:00+00:00").

        OpenF1 expects the operator inside the key (`date>=...`), so the query
        string is built by hand: operators stay literal, values are URL-encoded
        (a "+" in a timezone offset must become %2B).
        """
        parts = [f"{k}={quote(str(v), safe='')}" for k, v in params.items()]
        parts += [f"{f}{op}{quote(v, safe='')}" for f, op, v in (ranges or [])]
        return "&".join(parts)

    def get(self, endpoint: str, params: dict[str, Any],
            ranges: list[tuple[str, str, str]] | None = None) -> list[dict[str, Any]]:
        """GET one endpoint. Returns a list of records ([] when no data exists)."""
        url = f"{self.base_url}/{endpoint}?{self.build_query(params, ranges)}"
        for attempt in range(1, self.max_retries + 1):
            self._throttle()
            self.request_count += 1
            try:
                resp = self.session.get(url, timeout=self.timeout_s)
            except requests.RequestException as exc:
                self._backoff(attempt, f"network error: {exc}")
                continue

            if resp.status_code == 200:
                data = resp.json()
                return data if isinstance(data, list) else [data]
            if resp.status_code == 404:
                # OpenF1 answers 404 "No results found" for an empty result set.
                return []
            if resp.status_code == 422:
                # Not documented on openf1.org; we assume 422 means the query is
                # too large. The splitter stops at a minimum window, so a 422 for
                # any other reason still fails instead of looping forever.
                raise ResponseTooLargeError(resp.text[:300])
            if resp.status_code == 429 or resp.status_code >= 500:
                retry_after = resp.headers.get("Retry-After")
                self._backoff(attempt, f"HTTP {resp.status_code}",
                              float(retry_after) if retry_after and retry_after.isdigit() else None)
                continue
            # Any other 4xx is a bug in our request: fail loudly.
            resp.raise_for_status()

        raise RuntimeError(f"Giving up on {url} after {self.max_retries} attempts")

    @staticmethod
    def _backoff(attempt: int, reason: str, retry_after: float | None = None) -> None:
        delay = retry_after if retry_after is not None else min(60.0, 2.0 ** attempt)
        log.warning("Retry %d in %.0fs (%s)", attempt, delay, reason)
        time.sleep(delay)
