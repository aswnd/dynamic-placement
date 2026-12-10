#!/usr/bin/env python3
from __future__ import annotations

import argparse
import csv
import json
import statistics
import sys
from collections import defaultdict
from datetime import datetime, timedelta
from pathlib import Path
from typing import Any, Iterable

from helpers import json_records, linear_percentile, nearest_rank


TIMED_EVENTS = {"recovery_postgres", "recovery_garage", "replay", "activation_startup"}
POINT_EVENTS = {"failure_detected", "placement_reassigned", "activation_ready"}
FIELDS = (
    "time", "recovery_id", "event", "stage", "object_kind", "object_id",
    "source_object_epoch", "source_cluster_id", "target_object_epoch",
    "target_runtime_id", "target_cluster_id", "activation_generation",
    "startup_mode", "outcome", "duration_ms", "error",
)
TIMELINE_FIELDS = (
    "recovery_id", "event", "stage", "phase", "start_time", "end_time",
    "duration_ms", "outcome", "error", "source_object_epoch",
    "source_cluster_id", "target_object_epoch", "target_runtime_id",
    "target_cluster_id",
)
TRIAL_FIELDS = (
    "recovery_id", "injection_time", "failure_detected_time",
    "placement_reassigned_time", "activation_ready_time", "detection_delay_ms",
    "post_detection_recovery_ms", "end_to_end_recovery_ms",
    "reassignment_to_ready_ms", "timed_stage_union_ms",
    "last_success_before_injection_time", "first_replacement_success_time",
    "application_interruption_ms", "application_interruption_status",
)


def _json_records(paths: Iterable[Path]) -> Iterable[dict[str, Any]]:
    yield from json_records(paths)


def _read_log_records(paths: Iterable[Path]) -> list[dict[str, Any]]:
    return [
        record for record in _json_records(paths)
        if (record.get("schema_version") == 1 and record.get("recovery_id")
            and record.get("event") in TIMED_EVENTS | POINT_EVENTS
            and not (record.get("event") in {"activation_startup", "activation_ready"}
                     and record.get("startup_mode") == "creation"))
    ]


def parse_records(paths: Iterable[Path]) -> list[dict[str, Any]]:
    result: list[dict[str, Any]] = []
    for record in _read_log_records(paths):
        event = record.get("event")
        completed_stage = event in TIMED_EVENTS and record.get("phase") == "end"
        activation_ready = event == "activation_ready"
        if not (completed_stage or activation_ready):
            continue
        record = dict(record)
        record["duration_ms"] = int(record["duration_ns"]) / 1_000_000
        if activation_ready:
            record.setdefault("stage", f"startup_{record.get('startup_mode', 'unknown')}")
            record.setdefault("outcome", "ok")
        result.append(record)
    return result


def write_csv(records: list[dict[str, Any]], destination) -> None:
    writer = csv.DictWriter(destination, fieldnames=FIELDS, extrasaction="ignore")
    writer.writeheader()
    for record in records:
        writer.writerow({field: record.get(field, "") for field in FIELDS})


def _percentile(values: list[float], fraction: float) -> float:
    return linear_percentile(values, fraction)


def summarize(records: list[dict[str, Any]]) -> list[dict[str, Any]]:
    groups: dict[tuple[str, str], list[dict[str, Any]]] = defaultdict(list)
    for record in records:
        groups[(str(record["event"]), str(record["stage"]))].append(record)
    result: list[dict[str, Any]] = []
    for (event, stage), values in sorted(groups.items()):
        durations = sorted(float(value["duration_ms"]) for value in values)
        q1, q3 = _percentile(durations, .25), _percentile(durations, .75)
        result.append({
            "event": event, "stage": stage, "count": len(values),
            "errors": sum(value.get("outcome") != "ok" for value in values),
            "median_ms": statistics.median(durations), "q1_ms": q1,
            "q3_ms": q3, "iqr_ms": q3 - q1, "min_ms": durations[0],
            "p95_ms": nearest_rank(durations, .95),
            "max_ms": durations[-1],
        })
    return result


def _time(value: Any) -> datetime:
    if not value:
        raise ValueError("timestamp is absent")
    return datetime.fromisoformat(str(value).replace("Z", "+00:00"))


def build_timeline(raw: list[dict[str, Any]]) -> list[dict[str, Any]]:
    rows = []
    for record in raw:
        event = str(record["event"])
        if event in TIMED_EVENTS and record.get("phase") != "end":
            continue
        end = _time(record["time"])
        duration_ms = float(record.get("duration_ns", 0)) / 1_000_000
        start = end - timedelta(milliseconds=duration_ms) if event in TIMED_EVENTS else end
        row = dict(record)
        row.update(start_time=start.isoformat(), end_time=end.isoformat(), duration_ms=duration_ms,
                   phase="interval" if event in TIMED_EVENTS else "point")
        rows.append(row)
    return sorted(rows, key=lambda row: (row["recovery_id"], row["start_time"], row["event"]))


def read_injections(path: Path | None) -> dict[str, datetime]:
    if path is None:
        return {}
    with path.open(encoding="utf-8", newline="") as handle:
        rows = list(csv.DictReader(handle))
    result = {}
    for row_number, row in enumerate(rows, 2):
        try:
            result[row["recovery_id"]] = _time(row["injection_time"])
        except (KeyError, ValueError) as error:
            raise ValueError(f"{path}:{row_number}: expected recovery_id and injection_time: {error}") from error
    return result


def read_execution_owners(paths: Iterable[Path]) -> dict[str, tuple[str, int]]:
    result: dict[str, tuple[str, int]] = {}
    for record in _json_records(paths):
        if (record.get("schema_version") != 1 or record.get("event") != "object_execution"
                or record.get("phase") != "start" or not record.get("request_id")):
            continue
        owner = str(record["serving_runtime_id"]), int(record["object_epoch"])
        request_id = str(record["request_id"])
        previous = result.setdefault(request_id, owner)
        if previous != owner:
            raise ValueError(f"request_id {request_id} executed at multiple owners")
    return result


def read_client_responses(
    paths: Iterable[Path], execution_owners: dict[str, tuple[str, int]]
) -> list[dict[str, Any]]:
    result: list[dict[str, Any]] = []
    seen: set[str] = set()
    for path in paths:
        metadata_path = path.with_name("metadata.json")
        with metadata_path.open(encoding="utf-8") as handle:
            actual_start = _time(json.load(handle)["actual_start_utc"])
        with path.open(encoding="utf-8", newline="") as handle:
            for line_number, row in enumerate(csv.DictReader(handle), 2):
                if row.get("status") != "OK" or not row.get("completed_at_s"):
                    continue
                request_id = row.get("request_id", "")
                owner = execution_owners.get(request_id)
                if owner is None:
                    continue
                if request_id in seen:
                    raise ValueError(f"{path}:{line_number}: duplicate successful request_id {request_id}")
                seen.add(request_id)
                result.append({
                    "request_id": request_id,
                    "object_kind": row["object_kind"],
                    "object_id": int(row["object_id"]),
                    "completed_at": actual_start + timedelta(seconds=float(row["completed_at_s"])),
                    "runtime_id": owner[0],
                    "object_epoch": owner[1],
                })
    return result


def _union_ms(intervals: list[tuple[datetime, datetime]]) -> float | None:
    if not intervals:
        return None
    total = timedelta(0)
    start, end = sorted(intervals)[0]
    for next_start, next_end in sorted(intervals)[1:]:
        if next_start <= end:
            end = max(end, next_end)
        else:
            total += end - start
            start, end = next_start, next_end
    return (total + end - start).total_seconds() * 1000


def build_trials(
    timeline: list[dict[str, Any]],
    injections: dict[str, datetime],
    client_responses: list[dict[str, Any]] | None = None,
) -> list[dict[str, Any]]:
    groups: dict[str, list[dict[str, Any]]] = defaultdict(list)
    for row in timeline:
        groups[str(row["recovery_id"])].append(row)
    trials = []
    for recovery_id, rows in sorted(groups.items()):
        if injections and recovery_id not in injections:
            continue
        points = {row["event"]: _time(row["end_time"]) for row in rows if row["phase"] == "point"}
        injected, detected = injections.get(recovery_id), points.get("failure_detected")
        reassigned, ready = points.get("placement_reassigned"), points.get("activation_ready")
        elapsed = lambda a, b: (b - a).total_seconds() * 1000 if a and b else ""
        intervals = [(_time(row["start_time"]), _time(row["end_time"])) for row in rows
                     if row["phase"] == "interval" and row.get("outcome") == "ok"]
        assignment = next((row for row in rows if row["event"] == "placement_reassigned"), None)
        before = after = None
        interruption_status = "ok"
        if injected is None:
            interruption_status = "missing injection time"
        elif client_responses is None:
            interruption_status = "missing reliable client samples"
        elif assignment is None:
            interruption_status = "missing replacement identity"
        else:
            object_responses = [
                response for response in client_responses
                if response["object_kind"] == assignment.get("object_kind")
                and response["object_id"] == int(assignment["object_id"])
            ]
            before = max(
                (response for response in object_responses if response["completed_at"] < injected),
                key=lambda response: response["completed_at"], default=None,
            )
            after = min(
                (response for response in object_responses
                 if response["completed_at"] >= injected
                 and response["runtime_id"] == assignment.get("target_runtime_id")
                 and response["object_epoch"] == int(assignment["target_object_epoch"])),
                key=lambda response: response["completed_at"], default=None,
            )
            if before is None:
                interruption_status = "missing successful pre-injection response"
            elif after is None:
                interruption_status = "missing successful replacement response"
        trials.append({
            "recovery_id": recovery_id,
            "injection_time": injected.isoformat() if injected else "",
            "failure_detected_time": detected.isoformat() if detected else "",
            "placement_reassigned_time": reassigned.isoformat() if reassigned else "",
            "activation_ready_time": ready.isoformat() if ready else "",
            "detection_delay_ms": elapsed(injected, detected),
            "post_detection_recovery_ms": elapsed(detected, ready),
            "end_to_end_recovery_ms": elapsed(injected, ready),
            "reassignment_to_ready_ms": elapsed(reassigned, ready),
            "timed_stage_union_ms": _union_ms(intervals) if intervals else "",
            "last_success_before_injection_time": before["completed_at"].isoformat() if before else "",
            "first_replacement_success_time": after["completed_at"].isoformat() if after else "",
            "application_interruption_ms": elapsed(
                before["completed_at"] if before else None,
                after["completed_at"] if after else None,
            ),
            "application_interruption_status": interruption_status,
        })
    return trials


def interval_summary(trials: list[dict[str, Any]]) -> list[dict[str, Any]]:
    rows = []
    for field in ("detection_delay_ms", "post_detection_recovery_ms", "end_to_end_recovery_ms",
                  "reassignment_to_ready_ms", "timed_stage_union_ms", "application_interruption_ms"):
        values = [{"event": "recovery_interval", "stage": field.removesuffix("_ms"),
                   "duration_ms": row[field], "outcome": "ok"}
                  for row in trials if row[field] != ""]
        if values:
            rows.extend(summarize(values))
    return rows


def _write_rows(path: Path, fields: tuple[str, ...], rows: list[dict[str, Any]]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", encoding="utf-8", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=fields, extrasaction="ignore")
        writer.writeheader()
        writer.writerows(rows)


def print_summary(rows: list[dict[str, Any]]) -> None:
    if not rows:
        print("No completed recovery stages found.", file=sys.stderr)
        return
    fields = ("event", "stage", "count", "errors", "median_ms", "q1_ms", "q3_ms",
              "iqr_ms", "min_ms", "p95_ms", "max_ms")
    writer = csv.DictWriter(sys.stdout, fieldnames=fields)
    writer.writeheader()
    writer.writerows(rows)


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("logs", nargs="+", type=Path, help="JSONL node log files")
    parser.add_argument("--csv", type=Path, help="write legacy one-row-per-completed-stage CSV")
    parser.add_argument("--timeline-csv", type=Path, help="write overlap-visible interval/point timeline")
    parser.add_argument("--trials-csv", type=Path, help="write one row per recovery_id")
    parser.add_argument("--summary-csv", type=Path, help="write stage and recovery-interval distributions")
    parser.add_argument("--injections", type=Path,
                        help="CSV with recovery_id,injection_time (RFC3339 actual fault times)")
    parser.add_argument("--samples", nargs="+", type=Path,
                        help="regional samples.csv files used for application-visible interruption")
    args = parser.parse_args()
    try:
        raw = _read_log_records(args.logs)
        records = parse_records(args.logs)
        timeline = build_timeline(raw)
        responses = read_client_responses(args.samples, read_execution_owners(args.logs)) if args.samples else None
        trials = build_trials(timeline, read_injections(args.injections), responses)
    except (OSError, ValueError, KeyError, TypeError) as error:
        parser.error(str(error))
    summary = summarize(records) + interval_summary(trials)
    if args.csv:
        args.csv.parent.mkdir(parents=True, exist_ok=True)
        with args.csv.open("w", encoding="utf-8", newline="") as handle:
            write_csv(records, handle)
    if args.timeline_csv:
        _write_rows(args.timeline_csv, TIMELINE_FIELDS, timeline)
    if args.trials_csv:
        _write_rows(args.trials_csv, TRIAL_FIELDS, trials)
    if args.summary_csv:
        _write_rows(args.summary_csv, tuple(summary[0].keys()) if summary else (
            "event", "stage", "count", "errors", "median_ms", "q1_ms", "q3_ms",
            "iqr_ms", "min_ms", "p95_ms", "max_ms"), summary)
    print_summary(summary)
    return 0 if records else 1


if __name__ == "__main__":
    raise SystemExit(main())
