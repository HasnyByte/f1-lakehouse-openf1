"""Coverage and volume report built from the extraction manifest.

Answers: which endpoints have data in which season, and how many rows?
Usage:
    python -m openf1_extract.profile --target local --root ./landing
"""

from __future__ import annotations

import argparse
from collections import defaultdict

from .manifest import Manifest
from .storage import LocalStore, VolumeStore


def build_report(tasks: dict[str, dict]) -> str:
    rows: dict[tuple[str, int], int] = defaultdict(int)
    units: dict[tuple[str, int], int] = defaultdict(int)
    empty: dict[tuple[str, int], int] = defaultdict(int)
    for task_id, info in tasks.items():
        key = (task_id.split("|")[0], int(info.get("year", 0)))
        rows[key] += info.get("rows", 0)
        units[key] += 1
        empty[key] += info.get("rows", 0) == 0

    endpoints = sorted({e for e, _ in rows})
    years = sorted({y for _, y in rows})
    header = f"{'endpoint':<22}" + "".join(f"{y:>22}" for y in years) + f"{'total rows':>14}"
    lines = [header, "-" * len(header)]
    for ep in endpoints:
        cells = []
        for y in years:
            k = (ep, y)
            cells.append(f"{rows[k]:>12,} ({empty[k]}/{units[k]} empty)" if units[k] else f"{'-':>22}")
        lines.append(f"{ep:<22}" + "".join(f"{c:>22}" for c in cells) + f"{sum(rows[(ep, y)] for y in years):>14,}")
    lines.append("\nCell = rows (tasks with no data / tasks run). Many empty tasks = endpoint not covered that season.")
    return "\n".join(lines)


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--target", choices=["local", "volume"], default="local")
    ap.add_argument("--root", default="./landing")
    args = ap.parse_args()
    store = LocalStore(args.root) if args.target == "local" else VolumeStore(args.root)
    print(build_report(Manifest(store).tasks))


if __name__ == "__main__":
    main()
