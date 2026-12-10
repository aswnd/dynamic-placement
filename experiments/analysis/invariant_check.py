#!/usr/bin/env python3
from __future__ import annotations

import argparse
import csv
from dataclasses import dataclass
from datetime import datetime, timedelta
from pathlib import Path
from typing import Any, Iterable

from helpers import json_records


ZERO_DIGEST = "0" * 64


@dataclass(frozen=True)
class Execution:
    execution_id: str
    request_id: str
    object_kind: str
    object_id: int
    object_epoch: int
    runtime_id: str
    cluster_id: str
    method: str
    started: datetime
    ended: datetime

    @property
    def object_key(self) -> tuple[str, int]:
        return self.object_kind, self.object_id

    @property
    def owner(self) -> tuple[str, str, int]:
        return self.runtime_id, self.cluster_id, self.object_epoch


@dataclass(frozen=True)
class Evidence:
    request_id: str
    object_key: tuple[str, int]
    method: str
    state_sequence: int
    state_digest: str
    operation_id: str
    operation_sequence: int | None
    previous_digest: str
    operation_digest: str


@dataclass
class Report:
    executions: int
    evidence_records: int
    violations: list[str]
    inconclusive: list[str]


def check_invariant(log_paths: Iterable[Path], sample_paths: Iterable[Path], clock_skew_ms: float) -> Report:
    starts: dict[str, dict[str, Any]] = {}
    ends: dict[str, dict[str, Any]] = {}
    deliberate_crashes: list[dict[str, Any]] = []
    violations: list[str] = []
    inconclusive: list[str] = []
    for record in _json_records(log_paths):
        if record.get("schema_version") != 1:
            continue
        if record.get("event") == "failpoint_triggered" and record.get("action") == "crash":
            deliberate_crashes.append(record)
            continue
        if record.get("event") != "object_execution":
            continue
        execution_id = str(record.get("execution_id", ""))
        if not execution_id:
            inconclusive.append("object_execution record has no execution_id")
            continue
        destination = starts if record.get("phase") == "start" else ends if record.get("phase") == "end" else None
        if destination is None:
            continue
        if execution_id in destination:
            violations.append(f"execution_id {execution_id} has duplicate {record.get('phase')} records")
        destination[execution_id] = record

    executions: list[Execution] = []
    for execution_id in sorted(starts.keys() | ends.keys()):
        start, end = starts.get(execution_id), ends.get(execution_id)
        if start is not None and end is None:
            crash = _matching_deliberate_crash(start, deliberate_crashes)
            if crash is not None:
                end = {**start, "phase": "end", "time": crash["time"]}
        if start is None or end is None:
            inconclusive.append(f"execution_id {execution_id} has no {'start' if start is None else 'end'} record")
            continue
        try:
            executions.append(
                Execution(
                    execution_id=execution_id,
                    request_id=str(start.get("request_id", "")),
                    object_kind=str(start["object_kind"]),
                    object_id=int(start["object_id"]),
                    object_epoch=int(start["object_epoch"]),
                    runtime_id=str(start["serving_runtime_id"]),
                    cluster_id=str(start["serving_cluster_id"]),
                    method=str(start["method"]),
                    started=_timestamp(start["time"]),
                    ended=_timestamp(end["time"]),
                )
            )
        except (KeyError, TypeError, ValueError) as error:
            inconclusive.append(f"execution_id {execution_id} is malformed: {error}")

    _check_execution_ownership(executions, timedelta(milliseconds=clock_skew_ms), violations)
    evidence = _read_evidence(sample_paths, violations, inconclusive)
    _check_evidence_coverage(executions, evidence, violations, inconclusive)
    _check_state_chain(evidence, violations)
    _check_state_monotonicity(executions, evidence, timedelta(milliseconds=clock_skew_ms), violations)
    return Report(len(executions), len(evidence), violations, inconclusive)


def _matching_deliberate_crash(
    start: dict[str, Any], crashes: list[dict[str, Any]]
) -> dict[str, Any] | None:
    runtime_id = str(start.get("serving_runtime_id", ""))
    lease_id = start.get("serving_lease_id")
    if not runtime_id or lease_id is None:
        return None
    try:
        started = _timestamp(start["time"])
    except (KeyError, TypeError, ValueError):
        return None
    matching: list[tuple[datetime, dict[str, Any]]] = []
    for crash in crashes:
        if str(crash.get("runtime_id", "")) != runtime_id:
            continue
        if crash.get("serving_lease_id") != lease_id:
            continue
        try:
            crashed = _timestamp(crash["time"])
        except (KeyError, TypeError, ValueError):
            continue
        if crashed >= started:
            matching.append((crashed, crash))
    return min(matching, key=lambda value: value[0])[1] if matching else None


def _check_execution_ownership(executions: list[Execution], skew: timedelta, violations: list[str]) -> None:
    epoch_owners: dict[tuple[str, int, int], set[tuple[str, str]]] = {}
    requests: dict[str, list[Execution]] = {}
    by_object: dict[tuple[str, int], list[Execution]] = {}
    for execution in executions:
        epoch_owners.setdefault((*execution.object_key, execution.object_epoch), set()).add(
            (execution.runtime_id, execution.cluster_id)
        )
        if execution.request_id:
            requests.setdefault(execution.request_id, []).append(execution)
        by_object.setdefault(execution.object_key, []).append(execution)

    for key, owners in epoch_owners.items():
        if len(owners) > 1:
            violations.append(f"{key[0]}/{key[1]} epoch {key[2]} executed on multiple owners: {sorted(owners)}")
    for request_id, values in requests.items():
        if len(values) > 1:
            locations = sorted({value.owner for value in values})
            violations.append(f"request_id {request_id} touched object state {len(values)} times on {locations}")

    margin = skew * 2
    for object_key, values in by_object.items():
        ordered = sorted(values, key=lambda value: value.started)
        active: list[Execution] = []
        for current in ordered:
            active = [previous for previous in active if previous.ended > current.started + margin]
            for previous in active:
                if previous.owner != current.owner:
                    violations.append(
                        f"{object_key[0]}/{object_key[1]} state-touch intervals overlap across "
                        f"{previous.owner} and {current.owner} ({previous.request_id}, {current.request_id})"
                    )
            active.append(current)


def _read_evidence(
    paths: Iterable[Path], violations: list[str], inconclusive: list[str]
) -> dict[str, Evidence]:
    result: dict[str, Evidence] = {}
    for path in paths:
        with path.open(encoding="utf-8", newline="") as handle:
            for line_number, row in enumerate(csv.DictReader(handle), 2):
                if row.get("object_kind") != "benchmark" or row.get("status") != "OK":
                    continue
                request_id = row.get("request_id", "")
                try:
                    evidence = Evidence(
                        request_id=request_id,
                        object_key=("benchmark", int(row["object_id"])),
                        method=row["method"],
                        state_sequence=int(row["state_sequence"]),
                        state_digest=_required_digest(row["state_digest"]),
                        operation_id=row.get("operation_id", ""),
                        operation_sequence=int(row["operation_sequence"]) if row.get("operation_sequence") else None,
                        previous_digest=_optional_digest(row.get("previous_state_digest", "")),
                        operation_digest=_optional_digest(row.get("operation_state_digest", "")),
                    )
                except (KeyError, TypeError, ValueError) as error:
                    inconclusive.append(f"{path}:{line_number} has invalid benchmark evidence: {error}")
                    continue
                if not request_id:
                    inconclusive.append(f"{path}:{line_number} has no request_id")
                    continue
                if request_id in result:
                    violations.append(f"request_id {request_id} has multiple successful client responses")
                result[request_id] = evidence
    return result


def _check_state_chain(evidence: dict[str, Evidence], violations: list[str]) -> None:
    states: dict[tuple[tuple[str, int], int], str] = {}
    transitions: dict[tuple[tuple[str, int], int], tuple[str, str, str]] = {}
    for value in evidence.values():
        state_key = value.object_key, value.state_sequence
        existing = states.setdefault(state_key, value.state_digest)
        if existing != value.state_digest:
            violations.append(
                f"{value.object_key[0]}/{value.object_key[1]} sequence {value.state_sequence} has divergent digests"
            )
        if value.operation_sequence is None:
            continue
        if value.operation_sequence != value.state_sequence or value.operation_digest != value.state_digest:
            violations.append(f"request_id {value.request_id} write evidence is not the observed state head")
        transition_key = value.object_key, value.operation_sequence
        transition = (value.previous_digest, value.operation_digest, value.operation_id)
        previous = transitions.setdefault(transition_key, transition)
        if previous != transition:
            violations.append(
                f"{value.object_key[0]}/{value.object_key[1]} sequence {value.operation_sequence} forks"
            )

    for (object_key, sequence), (previous, _, _) in transitions.items():
        expected = ZERO_DIGEST if sequence == 1 else states.get((object_key, sequence - 1))
        if expected is not None and previous != expected:
            violations.append(f"{object_key[0]}/{object_key[1]} sequence {sequence} does not extend sequence {sequence - 1}")


def _check_evidence_coverage(
    executions: list[Execution],
    evidence: dict[str, Evidence],
    violations: list[str],
    inconclusive: list[str],
) -> None:
    by_request: dict[str, list[Execution]] = {}
    for execution in executions:
        if execution.request_id:
            by_request.setdefault(execution.request_id, []).append(execution)
    for request_id, observed in evidence.items():
        matches = by_request.get(request_id, [])
        if not matches:
            inconclusive.append(f"successful benchmark request_id {request_id} has no object_execution record")
            continue
        if not any(
            execution.object_key == observed.object_key and execution.method == observed.method
            for execution in matches
        ):
            violations.append(
                f"request_id {request_id} execution identity does not match its benchmark response evidence"
            )


def _check_state_monotonicity(
    executions: list[Execution], evidence: dict[str, Evidence], skew: timedelta, violations: list[str]
) -> None:
    by_object: dict[tuple[str, int], list[tuple[Execution, Evidence]]] = {}
    for execution in executions:
        observed = evidence.get(execution.request_id)
        if observed is not None and observed.object_key == execution.object_key:
            by_object.setdefault(execution.object_key, []).append((execution, observed))
    margin = skew * 2
    for object_key, values in by_object.items():
        ordered = sorted(values, key=lambda value: value[0].started)
        completed: list[tuple[datetime, int]] = []
        highest_completed = 0
        for execution, observed in ordered:
            still_pending: list[tuple[datetime, int]] = []
            for ended, sequence in completed:
                if ended + margin < execution.started:
                    highest_completed = max(highest_completed, sequence)
                else:
                    still_pending.append((ended, sequence))
            completed = still_pending
            if observed.state_sequence < highest_completed:
                violations.append(
                    f"{object_key[0]}/{object_key[1]} request {execution.request_id} observed stale sequence "
                    f"{observed.state_sequence} after sequence {highest_completed} completed"
                )
            completed.append((execution.ended, observed.state_sequence))


def _json_records(paths: Iterable[Path]) -> Iterable[dict[str, Any]]:
    yield from json_records(paths)


def _timestamp(value: Any) -> datetime:
    if not isinstance(value, str):
        raise ValueError("timestamp is absent")
    return datetime.fromisoformat(value[:-1] + "+00:00" if value.endswith("Z") else value)


def _required_digest(value: str) -> str:
    if len(value) != 64:
        raise ValueError("digest must contain 64 hexadecimal characters")
    bytes.fromhex(value)
    return value


def _optional_digest(value: str) -> str:
    return _required_digest(value) if value else ""


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("logs", nargs="+", type=Path, help="captured node JSONL logs")
    parser.add_argument("--samples", nargs="+", required=True, type=Path, help="regional samples.csv files")
    parser.add_argument(
        "--clock-skew-ms", type=float, default=0.0,
        help="maximum absolute node clock error; only overlaps larger than twice this value fail",
    )
    args = parser.parse_args()
    if args.clock_skew_ms < 0:
        parser.error("--clock-skew-ms must be non-negative")
    try:
        report = check_invariant(args.logs, args.samples, args.clock_skew_ms)
    except (OSError, ValueError) as error:
        parser.error(str(error))
    for violation in report.violations:
        print(f"VIOLATION: {violation}")
    for reason in report.inconclusive:
        print(f"INCONCLUSIVE: {reason}")
    if report.violations:
        print(f"FAIL: {len(report.violations)} violation(s); {report.executions} executions checked")
        return 1
    if report.inconclusive:
        print(f"INCONCLUSIVE: {len(report.inconclusive)} issue(s); no violation proven")
        return 2
    print(
        f"PASS: no single-active violation found in {report.executions} executions "
        f"and {report.evidence_records} benchmark observations"
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
