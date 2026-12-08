"""Where raw files land: a local folder (dev) or a Unity Catalog Volume (prod).

Both stores expose the same three methods, so the extractor does not care
which one it writes to.
"""

from __future__ import annotations

import io
import os
from pathlib import Path
from typing import Protocol


class Store(Protocol):
    def write_bytes(self, rel_path: str, data: bytes) -> None: ...
    def read_bytes(self, rel_path: str) -> bytes | None: ...
    def describe(self) -> str: ...


class LocalStore:
    def __init__(self, root: str | Path):
        self.root = Path(root)

    def write_bytes(self, rel_path: str, data: bytes) -> None:
        path = self.root / rel_path
        path.parent.mkdir(parents=True, exist_ok=True)
        tmp = path.with_suffix(path.suffix + ".tmp")
        tmp.write_bytes(data)
        tmp.replace(path)          # atomic rename: no half-written files

    def read_bytes(self, rel_path: str) -> bytes | None:
        path = self.root / rel_path
        return path.read_bytes() if path.exists() else None

    def describe(self) -> str:
        return f"local:{self.root}"


class VolumeStore:
    """Unity Catalog Volume, e.g. /Volumes/f1/raw/landing.

    Auth comes from the environment (DATABRICKS_HOST + DATABRICKS_TOKEN),
    never from code.
    """

    def __init__(self, volume_root: str):
        from databricks.sdk import WorkspaceClient  # imported lazily for local dev

        self.root = volume_root.rstrip("/")
        self.ws = WorkspaceClient()

    def write_bytes(self, rel_path: str, data: bytes) -> None:
        self.ws.files.upload(f"{self.root}/{rel_path}", io.BytesIO(data), overwrite=True)

    def read_bytes(self, rel_path: str) -> bytes | None:
        from databricks.sdk.errors import NotFound

        try:
            return self.ws.files.download(f"{self.root}/{rel_path}").contents.read()
        except NotFound:
            return None

    def describe(self) -> str:
        return f"volume:{self.root} @ {os.environ.get('DATABRICKS_HOST', '?')}"
