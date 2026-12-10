#!/usr/bin/env python3
from __future__ import annotations

import argparse
import csv
import json
import os
import signal
import subprocess
import sys
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Iterable

SERVICE_LABEL = "com.docker.swarm.service.name"
DEFAULT_STACK_PREFIX = "prototype_"


def utc_now() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="microseconds").replace("+00:00", "Z")


def selected_service(labels: dict[str, str], prefix: str, services: set[str]) -> str | None:
    service = labels.get(SERVICE_LABEL)
    if service is None:
        return None
    if services:
        return service if service in services else None
    return service if service.startswith(prefix) else None


def start_iostat(path: Path) -> tuple[subprocess.Popen[str], Any]:
    output = path.open("x")
    try:
        process = subprocess.Popen(
            ["iostat", "-dx", "1", "-o", "JSON"],
            stdout=output,
            stderr=subprocess.PIPE,
            text=True,
        )
    except Exception:
        output.close()
        raise
    return process, output


def stop_iostat(process: subprocess.Popen[str], output: Any) -> None:
    if process.poll() is None:
        process.send_signal(signal.SIGINT)
        try:
            process.wait(timeout=5)
        except subprocess.TimeoutExpired:
            process.terminate()
            process.wait(timeout=5)
    output.close()
    stderr = process.stderr.read().strip() if process.stderr else ""
    if process.returncode not in {0, -signal.SIGINT}:
        raise RuntimeError(f"iostat exited with status {process.returncode}: {stderr}")


def collect(args: argparse.Namespace) -> None:
    try:
        import docker
    except ImportError as error:
        raise SystemExit("Docker SDK missing; install the python3-docker package") from error

    output_dir = args.output_dir
    output_dir.mkdir(parents=True, exist_ok=True)
    stats_path = output_dir / "container-stats.jsonl"
    iostat_path = output_dir / "iostat.json"
    metadata_path = output_dir / "metadata.json"
    for path in (stats_path, iostat_path, metadata_path):
        if path.exists():
            raise SystemExit(f"Refusing to overwrite {path}")

    services = set(args.service)
    started_at = utc_now()
    metadata_path.write_text(
        json.dumps(
            {
                "schema_version": 1,
                "started_at": started_at,
                "hostname": os.uname().nodename,
                "region": args.region,
                "interval_seconds": args.interval,
                "duration_seconds": args.duration,
                "service_label": SERVICE_LABEL,
                "service_names": sorted(services),
                "stack_prefix": None if services else args.stack_prefix,
                "docker_stats_options": {"stream": False, "one_shot": True},
                "iostat_command": ["iostat", "-dx", "1", "-o", "JSON"],
            },
            indent=2,
        )
        + "\n"
    )

    client = docker.from_env()
    client.ping()
    iostat, iostat_output = start_iostat(iostat_path)
    stop_requested = False

    def request_stop(_signum: int, _frame: Any) -> None:
        nonlocal stop_requested
        stop_requested = True

    old_handlers = {
        signum: signal.signal(signum, request_stop)
        for signum in (signal.SIGINT, signal.SIGTERM)
    }
    deadline = time.monotonic() + args.duration if args.duration is not None else None
    next_sample = time.monotonic()
    try:
        with stats_path.open("x", buffering=1) as stats_file:
            while not stop_requested and (deadline is None or time.monotonic() < deadline):
                sample_started_ns = time.monotonic_ns()
                collected_at = utc_now()
                containers = client.containers.list(
                    filters={"label": SERVICE_LABEL},
                    sparse=True,
                    ignore_removed=True,
                )
                for container in containers:
                    service = selected_service(container.attrs.get("Labels", {}), args.stack_prefix, services)
                    if service is None:
                        continue
                    record = {
                        "schema_version": 1,
                        "event": "container_stats",
                        "collected_at": collected_at,
                        "collected_monotonic_ns": sample_started_ns,
                        "region": args.region,
                        "service": service,
                        "container_id": container.id,
                        "container_name": container.name,
                    }
                    try:
                        record["stats"] = container.stats(stream=False, one_shot=True)
                    except docker.errors.DockerException as error:
                        record["event"] = "container_stats_error"
                        record["error"] = str(error)
                    stats_file.write(json.dumps(record, separators=(",", ":")) + "\n")

                next_sample += args.interval
                sleep_for = next_sample - time.monotonic()
                if sleep_for > 0:
                    time.sleep(sleep_for)
                else:
                    next_sample = time.monotonic()
    finally:
        for signum, handler in old_handlers.items():
            signal.signal(signum, handler)
        try:
            stop_iostat(iostat, iostat_output)
        finally:
            client.close()


def nested_number(value: dict[str, Any], *path: str) -> int | float | None:
    current: Any = value
    for component in path:
        if not isinstance(current, dict) or component not in current:
            return None
        current = current[component]
    return current if isinstance(current, (int, float)) else None


def network_totals(stats: dict[str, Any]) -> tuple[int, int]:
    networks = stats.get("networks") or {}
    return (
        sum(int(interface.get("rx_bytes", 0)) for interface in networks.values()),
        sum(int(interface.get("tx_bytes", 0)) for interface in networks.values()),
    )


def block_totals(stats: dict[str, Any]) -> tuple[int, int]:
    entries = (stats.get("blkio_stats") or {}).get("io_service_bytes_recursive") or []
    totals = {"read": 0, "write": 0}
    for entry in entries:
        operation = str(entry.get("op", "")).lower()
        if operation in totals:
            totals[operation] += int(entry.get("value", 0))
    return totals["read"], totals["write"]


def counter_rate(current: int | float, previous: int | float, seconds: float) -> float | None:
    delta = current - previous
    return delta / seconds if seconds > 0 and delta >= 0 else None


def rate_rows(records: Iterable[dict[str, Any]]) -> Iterable[dict[str, Any]]:
    previous_by_container: dict[str, dict[str, Any]] = {}
    for record in records:
        if record.get("event") != "container_stats" or not isinstance(record.get("stats"), dict):
            continue
        stats = record["stats"]
        cpu_total = nested_number(stats, "cpu_stats", "cpu_usage", "total_usage")
        system_cpu = nested_number(stats, "cpu_stats", "system_cpu_usage")
        online_cpus = nested_number(stats, "cpu_stats", "online_cpus") or 1
        memory_usage = nested_number(stats, "memory_stats", "usage")
        memory_limit = nested_number(stats, "memory_stats", "limit")
        network_rx, network_tx = network_totals(stats)
        block_read, block_write = block_totals(stats)
        monotonic_ns = int(record["collected_monotonic_ns"])

        row = {
            "collected_at": record["collected_at"],
            "region": record.get("region", ""),
            "service": record["service"],
            "container_id": record["container_id"],
            "container_name": record.get("container_name", ""),
            "interval_seconds": None,
            "cpu_percent": None,
            "memory_usage_bytes": memory_usage,
            "memory_limit_bytes": memory_limit,
            "memory_percent": (
                100 * memory_usage / memory_limit
                if memory_usage is not None and memory_limit not in {None, 0}
                else None
            ),
            "network_rx_bytes": network_rx,
            "network_tx_bytes": network_tx,
            "network_rx_bytes_per_second": None,
            "network_tx_bytes_per_second": None,
            "block_read_bytes": block_read,
            "block_write_bytes": block_write,
            "block_read_bytes_per_second": None,
            "block_write_bytes_per_second": None,
        }

        previous = previous_by_container.get(record["container_id"])
        if previous is not None:
            seconds = (monotonic_ns - previous["monotonic_ns"]) / 1_000_000_000
            row["interval_seconds"] = seconds
            if cpu_total is not None and system_cpu is not None:
                cpu_delta = cpu_total - previous["cpu_total"]
                system_delta = system_cpu - previous["system_cpu"]
                if cpu_delta >= 0 and system_delta > 0:
                    row["cpu_percent"] = 100 * cpu_delta / system_delta * online_cpus
            row["network_rx_bytes_per_second"] = counter_rate(network_rx, previous["network_rx"], seconds)
            row["network_tx_bytes_per_second"] = counter_rate(network_tx, previous["network_tx"], seconds)
            row["block_read_bytes_per_second"] = counter_rate(block_read, previous["block_read"], seconds)
            row["block_write_bytes_per_second"] = counter_rate(block_write, previous["block_write"], seconds)

        if cpu_total is not None and system_cpu is not None:
            previous_by_container[record["container_id"]] = {
                "monotonic_ns": monotonic_ns,
                "cpu_total": cpu_total,
                "system_cpu": system_cpu,
                "network_rx": network_rx,
                "network_tx": network_tx,
                "block_read": block_read,
                "block_write": block_write,
            }
        yield row


def read_jsonl(path: Path) -> Iterable[dict[str, Any]]:
    with path.open() as source:
        for line_number, line in enumerate(source, start=1):
            try:
                yield json.loads(line)
            except json.JSONDecodeError as error:
                raise SystemExit(f"Invalid JSON at {path}:{line_number}: {error}") from error


def write_rates(args: argparse.Namespace) -> None:
    rows = rate_rows(read_jsonl(args.input))
    fieldnames = [
        "collected_at", "region", "service", "container_id", "container_name",
        "interval_seconds", "cpu_percent", "memory_usage_bytes", "memory_limit_bytes",
        "memory_percent", "network_rx_bytes", "network_tx_bytes",
        "network_rx_bytes_per_second", "network_tx_bytes_per_second",
        "block_read_bytes", "block_write_bytes", "block_read_bytes_per_second",
        "block_write_bytes_per_second",
    ]
    destination = sys.stdout if args.output is None else args.output.open("x", newline="")
    try:
        writer = csv.DictWriter(destination, fieldnames=fieldnames)
        writer.writeheader()
        writer.writerows(rows)
    finally:
        if destination is not sys.stdout:
            destination.close()


def positive_float(value: str) -> float:
    parsed = float(value)
    if parsed <= 0:
        raise argparse.ArgumentTypeError("must be greater than zero")
    return parsed


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    subparsers = parser.add_subparsers(dest="command", required=True)
    collect_parser = subparsers.add_parser("collect", help="collect raw metrics on a system VM")
    collect_parser.add_argument("--output-dir", type=Path, required=True)
    collect_parser.add_argument("--region", required=True, help="physical or logical region recorded in each row")
    collect_parser.add_argument("--duration", type=positive_float, help="seconds to collect; otherwise run until signalled")
    collect_parser.add_argument("--interval", type=positive_float, default=1.0)
    collect_parser.add_argument("--stack-prefix", default=DEFAULT_STACK_PREFIX)
    collect_parser.add_argument(
        "--service",
        action="append",
        default=[],
        help="exact Swarm service label to include; repeatable and overrides --stack-prefix",
    )
    collect_parser.set_defaults(function=collect)

    rates_parser = subparsers.add_parser("rates", help="derive rates from raw container counter samples")
    rates_parser.add_argument("input", type=Path)
    rates_parser.add_argument("--output", type=Path)
    rates_parser.set_defaults(function=write_rates)
    return parser.parse_args()


if __name__ == "__main__":
    arguments = parse_args()
    arguments.function(arguments)
