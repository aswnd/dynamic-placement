#!/usr/bin/env python3
from __future__ import annotations

import argparse
import json
import os
import signal
import subprocess
import sys
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

ROOT = Path(__file__).resolve().parents[2]
STAGE2 = Path(__file__).resolve().parent
DEFAULT_BATCH_ROOT = ROOT / "results/stage2/batches"


def utc_now() -> str:
    return datetime.now(UTC).isoformat(timespec="seconds").replace("+00:00", "Z")


def atomic_json(path: Path, value: Any) -> None:
    temporary = path.with_suffix(".tmp")
    temporary.write_text(
        json.dumps(value, indent=2, sort_keys=True) + "\n", encoding="utf-8"
    )
    os.replace(temporary, path)


def schedule() -> list[tuple[int, int]]:
    result = []
    for repetition in range(1, 6):
        for pair in range(1, 12):
            release, precopy = pair, pair + 11
            result.extend(
                ((release, repetition), (precopy, repetition))
                if repetition % 2
                else ((precopy, repetition), (release, repetition))
            )
    result.extend(
        (run, repetition) for run in range(24, 27) for repetition in range(1, 6)
    )
    return result


def command_for(
    run: int, repetition: int, batch_id: str, namespace: int
) -> tuple[list[str], str, int, str]:
    if run not in {*range(1, 23), 24, 25, 26}:
        raise ValueError(f"Unknown Stage 2 performance run: S2-{run:02d}")
    name = f"S2-{run:02d}"
    suffix = f"-r{repetition:02d}"
    run_id = f"{batch_id}-{name}{suffix}"
    pair = run if run <= 11 else run - 11 if run <= 22 else run
    object_id = namespace * 100 + pair * 10 + repetition
    trace_seed = f"{batch_id}-pair-{pair:02d}-r{repetition:02d}"
    return (
        [
            sys.executable,
            str(STAGE2 / f"s2_{run:02d}.py"),
            "--repetition",
            str(repetition),
            "--run-id",
            run_id,
            "--object-id",
            str(object_id),
            "--trace-seed",
            trace_seed,
        ],
        run_id,
        object_id,
        trace_seed,
    )


def stream(command: list[str], log: Path, environment: dict[str, str]) -> int:
    with log.open("x", encoding="utf-8") as output:
        process = subprocess.Popen(
            command,
            cwd=ROOT,
            env=environment,
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
            text=True,
            bufsize=1,
        )
        try:
            assert process.stdout is not None
            for line in process.stdout:
                print(line, end="", flush=True)
                output.write(line)
                output.flush()
            return process.wait()
        except BaseException:
            process.send_signal(signal.SIGINT)
            try:
                process.wait(timeout=15)
            except subprocess.TimeoutExpired:
                process.terminate()
                process.wait(timeout=15)
            raise


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--batch-id", default=f"stage2-hetzner-{datetime.now(UTC):%Y%m%dT%H%M%SZ}"
    )
    parser.add_argument("--batch-root", type=Path, default=DEFAULT_BATCH_ROOT)
    parser.add_argument("--known-hosts-file", type=Path)
    parser.add_argument("--stop-on-failure", action="store_true")
    args = parser.parse_args(argv)
    directory = args.batch_root.expanduser().resolve() / args.batch_id
    directory.mkdir(parents=True, exist_ok=False)
    (directory / "logs").mkdir()
    namespace = int(datetime.now(UTC).timestamp())
    entries = schedule()
    batch: dict[str, Any] = {
        "schema_version": 1,
        "batch_id": args.batch_id,
        "environment": "hetzner",
        "status": "running",
        "started_at": utc_now(),
        "object_namespace": namespace,
        "executions": [
            {"run": f"S2-{run:02d}", "repetition": repetition, "status": "pending"}
            for run, repetition in entries
        ],
    }
    manifest = directory / "manifest.json"
    atomic_json(manifest, batch)
    environment = os.environ.copy()
    if args.known_hosts_file:
        path = args.known_hosts_file.expanduser().resolve()
        if not path.is_file():
            parser.error(f"known-hosts file does not exist: {path}")
        environment["SSH_KNOWN_HOSTS_FILE"] = str(path)
    for entry, (run, repetition) in zip(batch["executions"], entries, strict=True):
        command, run_id, object_id, trace_seed = command_for(
            run, repetition, args.batch_id, namespace
        )
        entry.update(
            status="running",
            started_at=utc_now(),
            run_id=run_id,
            object_id=object_id,
            trace_seed=trace_seed,
            command=command,
        )
        atomic_json(manifest, batch)
        print(f"\n=== {entry['run']} repetition {repetition} ===", flush=True)
        try:
            returncode = stream(
                command, directory / "logs" / f"{run_id}.log", environment
            )
        except KeyboardInterrupt:
            entry.update(status="interrupted", completed_at=utc_now())
            batch.update(status="interrupted", completed_at=utc_now())
            atomic_json(manifest, batch)
            return 130
        entry.update(
            status="complete"
            if returncode == 0
            else "inconclusive"
            if returncode == 2
            else "failed",
            returncode=returncode,
            completed_at=utc_now(),
        )
        atomic_json(manifest, batch)
        if returncode and args.stop_on_failure:
            break
    statuses = [entry["status"] for entry in batch["executions"]]
    batch["status"] = (
        "complete"
        if all(status == "complete" for status in statuses)
        else "stopped_early"
        if any(status in {"pending", "running"} for status in statuses)
        else "complete_with_failures"
    )
    batch["completed_at"] = utc_now()
    atomic_json(manifest, batch)
    print(f"\n{batch['status'].upper()}: {directory}")
    return 0 if batch["status"] == "complete" else 1


if __name__ == "__main__":
    raise SystemExit(main())
