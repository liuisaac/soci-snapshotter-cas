#!/usr/bin/env python3
"""Summarize deterministic scas-eval runs into selection-summary.json."""
from __future__ import annotations

import json
import pathlib
import statistics
import sys


def summarize(rows: list[dict]) -> dict:
    return {
        "runs": len(rows),
        "candidate_build_ns_median": int(statistics.median(r["candidate_build"] for r in rows)),
        "reusable_fraction_median": statistics.median(r["reusable_fraction"] for r in rows),
        "reusable_bytes_median": int(statistics.median(r["reusable_bytes"] for r in rows)),
        "average_chunk_bytes_median": statistics.median(r["candidate_average_chunk_bytes"] for r in rows),
        "entries_median": int(statistics.median(r["candidate_entries"] for r in rows)),
    }


def main() -> int:
    if len(sys.argv) != 2:
        print("usage: summarize_selection.py RESULTS_DIR", file=sys.stderr)
        return 2
    root = pathlib.Path(sys.argv[1])
    by_algorithm: dict[str, list[dict]] = {}
    for path in sorted(root.glob("algorithms-*.json")):
        for row in json.loads(path.read_text()):
            by_algorithm.setdefault(row["algorithm"], []).append(row)

    grid_rows: list[dict] = []
    for line in (root / "fastcdc-target-grid.jsonl").read_text().splitlines():
        if line.strip():
            grid_rows.extend(json.loads(line))
    targets = [262144, 524288, 1048576, 2097152]
    if len(grid_rows) != 3 * len(targets):
        raise SystemExit(f"expected {3 * len(targets)} grid rows, got {len(grid_rows)}")

    result = {
        "selected": {
            "algorithm": "fastcdc",
            "min_bytes": 131072,
            "target_bytes": 524288,
            "max_bytes": 2097152,
            "whole_file_max_bytes": 1048576,
        },
        "algorithm_comparison": {name: summarize(rows) for name, rows in by_algorithm.items()},
        "fastcdc_target_grid": {
            str(target): summarize(grid_rows[i * 3 : (i + 1) * 3])
            for i, target in enumerate(targets)
        },
    }
    (root / "selection-summary.json").write_text(json.dumps(result, indent=2) + "\n")
    print(json.dumps(result, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
