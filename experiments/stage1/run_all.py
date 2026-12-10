#!/usr/bin/env python3
from __future__ import annotations

import argparse
import json
import os
import re
import signal
import subprocess
import sys
import threading
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

ROOT = Path(__file__).resolve().parents[2]
STAGE1 = Path(__file__).resolve().parent
DEFAULT_BATCH_ROOT = ROOT / "results" / "stage1" / "batches"
RUN_PATTERN = re.compile(r"S1-(0[1-9]|1[0-9]|2[0-9])")
IMPLEMENTATION_COHORT = "after-placement-cache-updates"
HETZNER_RUNS = {*range(1, 16), 29}
LOCAL_RUNS = set(range(19, 29))
RUNS = HETZNER_RUNS | LOCAL_RUNS


def utc_now() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="seconds").replace("+00:00", "Z")


def run_number(value: str) -> int:
    if RUN_PATTERN.fullmatch(value) is None or int(value.split("-", 1)[1]) not in RUNS:
        raise argparse.ArgumentTypeError("must be S1-01 through S1-15 or S1-19 through S1-29")
    return int(value.split("-", 1)[1])


def atomic_json(path: Path, value: Any) -> None:
    temporary = path.with_suffix(path.suffix + ".tmp")
    temporary.write_text(json.dumps(value, indent=2, sort_keys=True) + "\n", encoding="utf-8")
    os.replace(temporary, path)


def command_for(run: int, batch: dict[str, Any], attempt: int) -> tuple[list[str], str, int]:
    if run not in RUNS:
        raise ValueError(f"Unknown Stage 1 run: S1-{run:02d}")
    name = f"S1-{run:02d}"
    run_id = f"{batch['batch_id']}-{name}-a{attempt:02d}"
    script = STAGE1 / f"s1_{run:02d}.py"
    namespace = int(batch["object_namespace"])
    if run in HETZNER_RUNS:
        object_value = namespace * 1_000_000 + run * 10_000 + attempt * 100
        object_argument = "--object-id-offset"
    else:
        object_value = namespace * 1_000 + run * 10 + attempt
        object_argument = "--object-id"
    return [
        sys.executable,
        str(script),
        "--run-id",
        run_id,
        object_argument,
        str(object_value),
    ], run_id, object_value


def stream_process(command: list[str], log_path: Path, environment: dict[str, str]) -> int:
    with log_path.open("x", encoding="utf-8") as log:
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
                sys.stdout.write(line)
                sys.stdout.flush()
                log.write(line)
                log.flush()
            return process.wait()
        except BaseException:
            process.send_signal(signal.SIGINT)
            try:
                process.wait(timeout=15)
            except subprocess.TimeoutExpired:
                process.terminate()
                try:
                    process.wait(timeout=10)
                except subprocess.TimeoutExpired:
                    process.kill()
                    process.wait()
            raise


def new_batch(args: argparse.Namespace) -> tuple[Path, dict[str, Any]]:
    now = datetime.now(timezone.utc)
    batch_id = args.batch_id or f"stage1-{IMPLEMENTATION_COHORT}-{now:%Y%m%dT%H%M%SZ}"
    if re.fullmatch(r"[A-Za-z0-9_.-]+", batch_id) is None:
        raise ValueError("batch ID may contain only letters, digits, '.', '_' and '-'")
    first, last = run_number(args.from_run), run_number(args.through_run)
    if first > last:
        raise ValueError("--from-run must not be after --through-run")
    known_hosts = args.known_hosts_file.expanduser().resolve() if args.known_hosts_file else None
    if known_hosts is not None and not known_hosts.is_file():
        raise ValueError(f"known-hosts file does not exist: {known_hosts}")
    directory = args.batch_root.expanduser().resolve() / batch_id
    directory.mkdir(parents=True, exist_ok=False)
    (directory / "logs").mkdir()
    batch = {
        "schema_version": 1,
        "batch_id": batch_id,
        "status": "running",
        "started_at": utc_now(),
        "implementation_cohort": IMPLEMENTATION_COHORT,
        "object_namespace": int(now.timestamp()),
        "known_hosts_file": str(known_hosts) if known_hosts else None,
        "continue_on_failure": not args.stop_on_failure,
        "command": [str(Path(sys.argv[0]).resolve()), *sys.argv[1:]],
        "runs": [
            {"run": f"S1-{number:02d}", "status": "pending", "attempts": []}
            for number in sorted(RUNS) if first <= number <= last
        ],
    }
    atomic_json(directory / "manifest.json", batch)
    return directory, batch


def resumed_batch(args: argparse.Namespace) -> tuple[Path, dict[str, Any]]:
    directory = args.resume.expanduser().resolve()
    manifest = directory / "manifest.json"
    batch = json.loads(manifest.read_text(encoding="utf-8"))
    if batch.get("schema_version") != 1 or not isinstance(batch.get("runs"), list):
        raise ValueError(f"unsupported batch manifest: {manifest}")
    for run in batch["runs"]:
        run_number(run["run"])
    if args.known_hosts_file:
        known_hosts = args.known_hosts_file.expanduser().resolve()
        if not known_hosts.is_file():
            raise ValueError(f"known-hosts file does not exist: {known_hosts}")
        batch["known_hosts_file"] = str(known_hosts)
    for run in batch["runs"]:
        if run.get("status") == "running":
            run["status"] = "interrupted"
            attempts = run.get("attempts", [])
            if attempts and attempts[-1].get("status") == "running":
                attempts[-1].update(status="interrupted", finished_at=utc_now())
    batch.update(status="running", resumed_at=utc_now())
    atomic_json(manifest, batch)
    return directory, batch


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--batch-id", help="unique batch ID; defaults to a UTC timestamp")
    parser.add_argument("--batch-root", type=Path, default=DEFAULT_BATCH_ROOT)
    parser.add_argument("--from-run", default="S1-01", metavar="S1-NN")
    parser.add_argument("--through-run", default="S1-29", metavar="S1-NN")
    parser.add_argument("--stop-on-failure", action="store_true")
    parser.add_argument(
        "--known-hosts-file", type=Path, metavar="PATH",
        help="verify SSH hosts using PATH instead of discarding host keys",
    )
    parser.add_argument("--resume", type=Path, help="resume an existing batch directory")
    parser.add_argument(
        "--retry-failed", action="store_true",
        help="when resuming, retry runs previously marked failed",
    )
    args = parser.parse_args(argv)
    for option in (args.from_run, args.through_run):
        try:
            run_number(option)
        except argparse.ArgumentTypeError as error:
            parser.error(str(error))
    if args.resume and (args.batch_id or args.batch_root != DEFAULT_BATCH_ROOT
                        or args.from_run != "S1-01" or args.through_run != "S1-29"):
        parser.error("--resume cannot be combined with batch creation options")
    return args


def run_group(
    records: list[dict[str, Any]],
    batch: dict[str, Any],
    directory: Path,
    environment: dict[str, str],
    retry_failed: bool,
    manifest_lock: threading.Lock,
    stop: threading.Event,
) -> None:
    manifest = directory / "manifest.json"
    for record in records:
        if stop.is_set():
            break
        if record["status"] == "complete" or record.get("closed") is True:
            continue
        if record["status"] in {"failed", "inconclusive"} and not retry_failed:
            continue
        run = run_number(record["run"])
        attempt_number = len(record["attempts"]) + 1
        command, run_id, object_value = command_for(run, batch, attempt_number)
        log_relative = Path("logs") / f"{record['run']}-a{attempt_number:02d}.log"
        attempt = {
            "attempt": attempt_number,
            "status": "running",
            "started_at": utc_now(),
            "run_id": run_id,
            "object_id_offset" if run in HETZNER_RUNS else "object_id": object_value,
            "command": command,
            "log": str(log_relative),
        }
        with manifest_lock:
            if stop.is_set():
                return
            record["status"] = "running"
            record["attempts"].append(attempt)
            atomic_json(manifest, batch)
        print(f"\n=== {record['run']} (attempt {attempt_number}) ===", flush=True)
        try:
            returncode = stream_process(command, directory / log_relative, environment)
        except BaseException:
            with manifest_lock:
                attempt.update(status="interrupted", finished_at=utc_now())
                record["status"] = "interrupted"
                atomic_json(manifest, batch)
                stop.set()
            raise
        with manifest_lock:
            attempt.update(
                status="complete" if returncode == 0 else "inconclusive" if returncode == 2 else "failed",
                returncode=returncode,
                finished_at=utc_now(),
            )
            record["status"] = attempt["status"]
            atomic_json(manifest, batch)
            if returncode != 0 and not batch["continue_on_failure"]:
                stop.set()
                break


def execute_runs(
    batch: dict[str, Any],
    directory: Path,
    environment: dict[str, str],
    retry_failed: bool,
    stop: threading.Event,
) -> None:
    groups = [
        [record for record in batch["runs"] if run_number(record["run"]) in HETZNER_RUNS],
        [record for record in batch["runs"] if run_number(record["run"]) in LOCAL_RUNS],
    ]
    groups = [group for group in groups if group]
    manifest_lock = threading.Lock()
    with ThreadPoolExecutor(max_workers=len(groups), thread_name_prefix="stage1") as executor:
        futures = [
            executor.submit(
                run_group, group, batch, directory, environment, retry_failed,
                manifest_lock, stop,
            )
            for group in groups
        ]
        try:
            for future in as_completed(futures):
                future.result()
        except BaseException:
            stop.set()
            for future in futures:
                future.cancel()
            raise


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)
    try:
        directory, batch = resumed_batch(args) if args.resume else new_batch(args)
    except (OSError, ValueError, json.JSONDecodeError, subprocess.CalledProcessError) as error:
        print(f"Cannot initialize Stage 1 batch: {error}", file=sys.stderr)
        return 2

    manifest = directory / "manifest.json"
    print(f"Stage 1 batch: {directory}")
    child_environment = os.environ.copy()
    if batch.get("known_hosts_file"):
        child_environment["SSH_KNOWN_HOSTS_FILE"] = batch["known_hosts_file"]
    interrupted = False
    stop = threading.Event()
    try:
        execute_runs(batch, directory, child_environment, args.retry_failed, stop)
    except KeyboardInterrupt:
        interrupted = True
        stop.set()
        print("\nBatch interrupted; resume it with:", file=sys.stderr)
        print(f"  {Path(sys.argv[0])} --resume {directory}", file=sys.stderr)
    finally:
        statuses = [record["status"] for record in batch["runs"]]
        if interrupted:
            batch["status"] = "interrupted"
        elif all(status == "complete" for status in statuses):
            batch["status"] = "complete"
        elif any(status in {"pending", "running", "interrupted"} for status in statuses):
            batch["status"] = "stopped_early"
        else:
            batch["status"] = "complete_with_failures"
        batch["finished_at"] = utc_now()
        atomic_json(manifest, batch)

    complete = sum(record["status"] == "complete" for record in batch["runs"])
    failed = sum(record["status"] != "complete" for record in batch["runs"])
    print(f"\nBatch status: {batch['status']} ({complete} complete, {failed} not complete)")
    return 0 if batch["status"] == "complete" else 1


if __name__ == "__main__":
    raise SystemExit(main())
