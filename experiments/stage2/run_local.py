#!/usr/bin/env python3
from __future__ import annotations

import argparse
import json
import os
import subprocess
import sys
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

ROOT = Path(__file__).resolve().parents[2]
STAGE2 = Path(__file__).resolve().parent
DEFAULT_BATCH_ROOT = ROOT / "results/stage2/batches"


def atomic_json(path: Path, value: Any) -> None:
    temporary = path.with_suffix(".tmp")
    temporary.write_text(
        json.dumps(value, indent=2, sort_keys=True) + "\n", encoding="utf-8"
    )
    os.replace(temporary, path)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--batch-id", default=f"stage2-local-{datetime.now(UTC):%Y%m%dT%H%M%SZ}"
    )
    parser.add_argument("--batch-root", type=Path, default=DEFAULT_BATCH_ROOT)
    parser.add_argument("--stop-on-failure", action="store_true")
    args = parser.parse_args(argv)
    directory = args.batch_root.expanduser().resolve() / args.batch_id
    directory.mkdir(parents=True, exist_ok=False)
    (directory / "logs").mkdir()
    namespace = int(datetime.now(UTC).timestamp())
    batch: dict[str, Any] = {
        "schema_version": 1,
        "batch_id": args.batch_id,
        "environment": "local-compose",
        "status": "running",
        "started_at": datetime.now(UTC).isoformat(),
        "runs": [
            {"run": f"S2-{run:02d}", "status": "pending"} for run in range(27, 44)
        ],
    }
    manifest = directory / "manifest.json"
    atomic_json(manifest, batch)
    for run in batch["runs"]:
        number = int(run["run"].split("-")[1])
        run_id = f"{args.batch_id}-{run['run']}"
        command = [
            sys.executable,
            str(STAGE2 / f"s2_{number:02d}.py"),
            "--run-id",
            run_id,
            "--object-id",
            str(namespace * 100 + number),
        ]
        run.update(
            status="running",
            run_id=run_id,
            command=command,
            started_at=datetime.now(UTC).isoformat(),
        )
        atomic_json(manifest, batch)
        print(f"\n=== {run['run']} ===", flush=True)
        with (directory / "logs" / f"{run_id}.log").open(
            "x", encoding="utf-8"
        ) as output:
            result = subprocess.run(
                command,
                cwd=ROOT,
                text=True,
                stdout=output,
                stderr=subprocess.STDOUT,
                check=False,
            )
        run.update(
            status="complete"
            if result.returncode == 0
            else "inconclusive"
            if result.returncode == 2
            else "failed",
            returncode=result.returncode,
            completed_at=datetime.now(UTC).isoformat(),
        )
        atomic_json(manifest, batch)
        if result.returncode and args.stop_on_failure:
            break
    statuses = [run["status"] for run in batch["runs"]]
    batch["status"] = (
        "complete"
        if all(status == "complete" for status in statuses)
        else "stopped_early"
        if any(status in {"pending", "running"} for status in statuses)
        else "complete_with_failures"
    )
    batch["completed_at"] = datetime.now(UTC).isoformat()
    atomic_json(manifest, batch)
    print(f"\n{batch['status'].upper()}: {directory}")
    return 0 if batch["status"] == "complete" else 1


if __name__ == "__main__":
    raise SystemExit(main())
