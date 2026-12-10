from __future__ import annotations

import csv
import json
import math
import platform
import time
from collections import defaultdict
from dataclasses import dataclass, field
from datetime import datetime, timezone
from importlib.metadata import PackageNotFoundError, version
from pathlib import Path
from typing import Any, TYPE_CHECKING

from scenario import Scenario, Workload

if TYPE_CHECKING:
    from benchmark import BenchmarkEvidence


@dataclass
class Interval:
    offered: int = 0
    started: int = 0
    completed: int = 0
    succeeded: int = 0
    failed: int = 0
    dropped: int = 0
    max_in_flight: int = 0
    latencies: list[float] = field(default_factory=list)
    start_delays: list[float] = field(default_factory=list)


class Recorder:
    def __init__(
        self,
        root: str,
        run_id: str,
        scenario: Scenario,
        region: str,
        target: str,
        configured_start: str | None,
        max_in_flight: int,
        rpc_timeout: float,
    ) -> None:
        self.directory = Path(root) / scenario.name / region / run_id
        self.directory.mkdir(parents=True, exist_ok=False)
        self._scenario = scenario
        self._region = region
        self._target = target
        self._configured_start = configured_start
        self._max_in_flight = max_in_flight
        self._rpc_timeout = rpc_timeout
        self._actual_start: str | None = None
        self._closed = False
        self._in_flight = 0
        self._intervals: dict[int, Interval] = defaultdict(Interval)
        self._samples_file = (self.directory / "samples.csv").open(
            "w", encoding="utf-8", newline="", buffering=1024 * 1024
        )
        self._samples = csv.writer(self._samples_file)
        self._samples.writerow(
            [
                "workload",
                "object_kind",
                "object_id",
                "method",
                "request_id",
                "operation_id",
                "scheduled_at_s",
                "started_at_s",
                "completed_at_s",
                "start_delay_ms",
                "latency_ms",
                "status",
                "response_bytes",
                "state_sequence",
                "state_digest",
                "operation_sequence",
                "previous_state_digest",
                "operation_state_digest",
            ]
        )

    def mark_started(self) -> float:
        started = time.perf_counter()
        self._actual_start = datetime.now(timezone.utc).isoformat()
        return started

    def offer(self, scheduled_at: float) -> None:
        self._intervals[_second(scheduled_at)].offered += 1

    def started(self, started_at: float, start_delay_ms: float) -> None:
        interval = self._intervals[_second(started_at)]
        self._in_flight += 1
        interval.started += 1
        interval.max_in_flight = max(interval.max_in_flight, self._in_flight)
        interval.start_delays.append(start_delay_ms)

    def completed(
        self,
        workload: Workload,
        method: str,
        request_id: str,
        operation_id: str,
        scheduled_at: float,
        started_at: float,
        completed_at: float,
        latency_ms: float,
        status: str,
        response_bytes: int,
        evidence: BenchmarkEvidence | None = None,
    ) -> None:
        interval = self._intervals[_second(completed_at)]
        interval.completed += 1
        interval.latencies.append(latency_ms)
        if status == "OK":
            interval.succeeded += 1
        else:
            interval.failed += 1
        interval.max_in_flight = max(interval.max_in_flight, self._in_flight)
        self._in_flight -= 1
        self._samples.writerow(
            [
                workload.name,
                workload.target.kind,
                workload.target.object_id,
                method,
                request_id,
                operation_id,
                f"{scheduled_at:.6f}",
                f"{started_at:.6f}",
                f"{completed_at:.6f}",
                f"{(started_at - scheduled_at) * 1000:.3f}",
                f"{latency_ms:.3f}",
                status,
                response_bytes,
                evidence.state_sequence if evidence else "",
                evidence.state_digest if evidence else "",
                evidence.operation_sequence if evidence and evidence.operation_sequence is not None else "",
                evidence.previous_state_digest if evidence else "",
                evidence.operation_state_digest if evidence else "",
            ]
        )

    def dropped(
        self, workload: Workload, method: str, request_id: str, operation_id: str, scheduled_at: float
    ) -> None:
        self._intervals[_second(scheduled_at)].dropped += 1
        self._samples.writerow(
            [
                workload.name,
                workload.target.kind,
                workload.target.object_id,
                method,
                request_id,
                operation_id,
                f"{scheduled_at:.6f}",
                "",
                "",
                "",
                "",
                "DROPPED_MAX_IN_FLIGHT",
                0,
                "",
                "",
                "",
                "",
                "",
            ]
        )

    def close(self) -> None:
        if self._closed:
            return
        self._closed = True
        self._samples_file.close()
        self._write_intervals()
        metadata = {
            "run_id": self.directory.name,
            "scenario": self._scenario.name,
            "scenario_description": self._scenario.description,
            "scenario_file": str(self._scenario.path),
            "scenario_definition": self._scenario.raw,
            "region": self._region,
            "target": self._target,
            "configured_start_utc": self._configured_start,
            "actual_start_utc": self._actual_start,
            "max_in_flight": self._max_in_flight,
            "rpc_timeout_seconds": self._rpc_timeout,
            "generator": {
                "python": platform.python_version(),
                "locust": _package_version("locust"),
                "grpcio": _package_version("grpcio"),
            },
        }
        with (self.directory / "metadata.json").open("w", encoding="utf-8") as handle:
            json.dump(metadata, handle, indent=2, sort_keys=True)
            handle.write("\n")

    def _write_intervals(self) -> None:
        with (self.directory / "intervals.csv").open("w", encoding="utf-8", newline="") as handle:
            writer = csv.writer(handle)
            writer.writerow(
                [
                    "second",
                    "offered",
                    "started",
                    "completed",
                    "succeeded",
                    "failed",
                    "dropped",
                    "max_in_flight",
                    "latency_p50_ms",
                    "latency_p95_ms",
                    "latency_p99_ms",
                    "latency_max_ms",
                    "start_delay_p95_ms",
                ]
            )
            final_second = max(
                math.ceil(self._scenario.duration),
                max(self._intervals, default=0),
            )
            for second in range(final_second + 1):
                interval = self._intervals[second]
                writer.writerow(
                    [
                        second,
                        interval.offered,
                        interval.started,
                        interval.completed,
                        interval.succeeded,
                        interval.failed,
                        interval.dropped,
                        interval.max_in_flight,
                        _quantile(interval.latencies, 0.50),
                        _quantile(interval.latencies, 0.95),
                        _quantile(interval.latencies, 0.99),
                        _quantile(interval.latencies, 1.0),
                        _quantile(interval.start_delays, 0.95),
                    ]
                )


def _second(value: float) -> int:
    return max(0, math.floor(value))


def _quantile(values: list[float], quantile: float) -> str:
    if not values:
        return ""
    ordered = sorted(values)
    index = max(0, math.ceil(quantile * len(ordered)) - 1)
    return f"{ordered[index]:.3f}"


def _package_version(name: str) -> str:
    try:
        return version(name)
    except PackageNotFoundError:
        return "unknown"
