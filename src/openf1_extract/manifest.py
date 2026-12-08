"""Checkpoint of finished extraction tasks.

A task is one (endpoint, year/session/driver) request unit. Once a task is
recorded as done it is skipped on the next run, which is what makes a
multi-day backfill resumable. Because file paths are deterministic and
writes overwrite, re-running a task is also safe (idempotent).
"""

from __future__ import annotations

import json
from datetime import datetime, timezone
from typing import Any

from .storage import Store

MANIFEST_PATH = "_state/manifest.json"


class Manifest:
    def __init__(self, store: Store):
        self.store = store
        raw = store.read_bytes(MANIFEST_PATH)
        self.tasks: dict[str, dict[str, Any]] = json.loads(raw) if raw else {}
        self._dirty = 0

    def is_done(self, task_id: str) -> bool:
        return self.tasks.get(task_id, {}).get("status") == "done"

    def mark_done(self, task_id: str, **info: Any) -> None:
        self.tasks[task_id] = {
            "status": "done",
            "finished_at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
            **info,
        }
        self._dirty += 1

    def save(self, force: bool = False, every: int = 25) -> None:
        if self._dirty and (force or self._dirty >= every):
            payload = json.dumps(self.tasks, indent=1, sort_keys=True).encode()
            self.store.write_bytes(MANIFEST_PATH, payload)
            self._dirty = 0
