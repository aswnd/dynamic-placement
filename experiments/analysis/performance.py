#!/usr/bin/env python3
from __future__ import annotations

import argparse
import csv
import json
from collections import Counter, defaultdict
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Iterable

from helpers import json_records, nearest_rank, write_json


REJECTED = {
    "ABORTED", "ALREADY_EXISTS", "FAILED_PRECONDITION", "INVALID_ARGUMENT",
    "NOT_FOUND", "OUT_OF_RANGE", "PERMISSION_DENIED", "RESOURCE_EXHAUSTED",
    "UNAUTHENTICATED", "UNIMPLEMENTED",
}

BREAKDOWN_METRICS = (
    "ingress_duration_ms",
    "placement_lookup_duration_ms",
    "routing_duration_ms",
    "activation_lookup_duration_ms",
    "activation_enqueue_wait_ms",
    "activation_output_queue_wait_ms",
    "execution_persistence_duration_ms",
    "return_duration_ms",
    "unattributed_duration_ms",
)
RPC_TIMEOUT_MS = 30_000.0


def _region(path: Path) -> str:
    metadata = path.with_name("metadata.json")
    if metadata.exists():
        value = json.loads(metadata.read_text(encoding="utf-8")).get("region")
        if isinstance(value, str) and value:
            return value
    return path.parent.parent.name


def read_samples(paths: Iterable[Path]) -> list[dict[str, Any]]:
    rows: list[dict[str, Any]] = []
    for path in paths:
        region = _region(path)
        metadata_path = path.with_name("metadata.json")
        metadata = json.loads(metadata_path.read_text(encoding="utf-8")) if metadata_path.exists() else {}
        actual_start = metadata.get("actual_start_utc")
        origin = (
            datetime.fromisoformat(actual_start.replace("Z", "+00:00")).timestamp()
            if isinstance(actual_start, str) and actual_start else None
        )
        with path.open(encoding="utf-8", newline="") as handle:
            for line_number, row in enumerate(csv.DictReader(handle), 2):
                try:
                    row["region"] = region
                    row["scheduled_at_s"] = float(row["scheduled_at_s"])
                    row["started_at_s"] = float(row["started_at_s"]) if row.get("started_at_s") else None
                    row["completed_at_s"] = float(row["completed_at_s"]) if row.get("completed_at_s") else None
                    row["latency_ms"] = float(row["latency_ms"]) if row.get("latency_ms") else None
                    row["start_delay_ms"] = float(row["start_delay_ms"]) if row.get("start_delay_ms") else None
                except (KeyError, ValueError) as error:
                    raise ValueError(f"{path}:{line_number}: malformed sample: {error}") from error
                row["_started_at_utc"] = (
                    origin + row["started_at_s"] if origin is not None and row["started_at_s"] is not None else None
                )
                row["_scheduled_at_utc"] = (
                    origin + row["scheduled_at_s"] if origin is not None else None
                )
                row["_completed_at_utc"] = (
                    origin + row["completed_at_s"] if origin is not None and row["completed_at_s"] is not None else None
                )
                rows.append(row)
    return rows


def _outcomes(rows: list[dict[str, Any]]) -> dict[str, Any]:
    statuses = Counter(str(row.get("status", "")) for row in rows)
    requests = len(rows)
    values = {
        "requests": len(rows),
        "successful": statuses["OK"],
        "rejected": sum(statuses[status] for status in REJECTED),
        "timed_out": statuses["DEADLINE_EXCEEDED"],
        "dropped": statuses["DROPPED_MAX_IN_FLIGHT"],
        "transport_or_unknown_failed": sum(
            count for status, count in statuses.items()
            if status not in REJECTED | {"OK", "DEADLINE_EXCEEDED", "DROPPED_MAX_IN_FLIGHT"}
        ),
    }
    values["ambiguous"] = values["timed_out"] + values["transport_or_unknown_failed"]
    return {
        **values,
        **{
            f"{name}_fraction": count / requests if requests else None
            for name, count in values.items() if name != "requests"
        },
        "status_counts": dict(sorted(statuses.items())),
    }


def _latency_summary(rows: list[dict[str, Any]], duration: float) -> dict[str, Any]:
    successful = [row for row in rows if row["status"] == "OK" and row["latency_ms"] is not None]
    latencies = [float(row["latency_ms"]) for row in successful]
    delays = [float(row["start_delay_ms"]) for row in rows if row["start_delay_ms"] is not None]
    unsuccessful = len(rows) - len(successful)
    successful_over_250 = sum(value > 250 for value in latencies)
    successful_over_1000 = sum(value > 1000 for value in latencies)
    offered_over_250 = unsuccessful + successful_over_250
    offered_over_1000 = unsuccessful + successful_over_1000
    penalized = [
        float(row["latency_ms"])
        if row["status"] == "OK" and row["latency_ms"] is not None
        else RPC_TIMEOUT_MS
        for row in rows
    ]
    no_success_interval = _maximum_no_success_interval(rows, duration)
    return {
        **_outcomes(rows),
        "offered_rps": len(rows) / duration,
        "achieved_rps": len(successful) / duration,
        "latency_p50_ms": nearest_rank(latencies, .50) if latencies else None,
        "latency_p90_ms": nearest_rank(latencies, .90) if latencies else None,
        "latency_p95_ms": nearest_rank(latencies, .95) if latencies else None,
        "latency_p99_ms": nearest_rank(latencies, .99) if latencies else None,
        "scheduling_delay_p95_ms": nearest_rank(delays, .95) if delays else None,
        "successful_over_250_ms": successful_over_250,
        "successful_over_250_ms_fraction": successful_over_250 / len(successful) if successful else None,
        "successful_over_1000_ms": successful_over_1000,
        "successful_over_1000_ms_fraction": successful_over_1000 / len(successful) if successful else None,
        "offered_over_250_ms": offered_over_250,
        "offered_over_250_ms_fraction": offered_over_250 / len(rows) if rows else None,
        "offered_over_1000_ms": offered_over_1000,
        "offered_over_1000_ms_fraction": offered_over_1000 / len(rows) if rows else None,
        "penalized_mean_latency_ms": sum(penalized) / len(penalized) if penalized else None,
        "penalized_cumulative_excess_over_250_ms": sum(max(0.0, value - 250) for value in penalized),
        "successful_cumulative_excess_over_250_ms": sum(max(0.0, value - 250) for value in latencies),
        "maximum_continuous_no_success_interval_ms": no_success_interval * 1000,
    }


def _maximum_no_success_interval(rows: list[dict[str, Any]], duration: float) -> float:
    if not rows:
        return 0.0
    use_utc = all(row.get("_scheduled_at_utc") is not None for row in rows)
    schedule_field = "_scheduled_at_utc" if use_utc else "scheduled_at_s"
    completion_field = "_completed_at_utc" if use_utc else "completed_at_s"
    window_start = min(float(row[schedule_field]) for row in rows)
    window_end = window_start + duration
    completions = sorted(
        float(row[completion_field])
        for row in rows
        if row["status"] == "OK" and row[completion_field] is not None
    )
    previous = window_start
    maximum = 0.0
    for completion in completions:
        maximum = max(maximum, completion - previous)
        previous = max(previous, completion)
    return max(maximum, window_end - previous)


def _record_time(record: dict[str, Any]) -> float:
    value = record.get("time")
    if not isinstance(value, str) or not value:
        raise ValueError(f"{record.get('event', 'timing')} record has no wall-clock time")
    return datetime.fromisoformat(value.replace("Z", "+00:00")).timestamp()


def _wall_duration_ms(start: float, end: float, clock_error_ms: float, label: str) -> float:
    duration = (end - start) * 1000
    # Each endpoint can be wrong by the recorded maximum clock error, so their
    # difference has twice that uncertainty. Small negative values are zero at
    # the available precision; larger ones indicate invalid timing evidence.
    uncertainty = 2 * clock_error_ms
    if duration < -uncertainty:
        raise ValueError(f"{label} is {duration:.3f} ms, outside the {uncertainty:.3f} ms clock bound")
    return max(0.0, duration)


def _request_timings(
    log_paths: Iterable[Path], rows: list[dict[str, Any]], clock_error_ms: float,
    allow_negative_cross_process: bool = False,
) -> dict[str, dict[str, Any]]:
    samples = {
        str(row["request_id"]): row
        for row in rows if row["status"] == "OK" and row.get("request_id")
    }
    events: dict[str, dict[str, list[Any]]] = defaultdict(lambda: defaultdict(list))
    for record in json_records(log_paths):
        if record.get("schema_version") != 1:
            continue
        request_id = str(record.get("request_id", ""))
        if request_id not in samples:
            continue
        event = record.get("event")
        duration = record.get("duration_ns")
        if event == "placement_cache_lookup" and duration is not None:
            events[request_id]["placement"].append((
                _record_time(record), float(duration) / 1_000_000,
                str(record.get("cache_result", "")),
            ))
        elif event == "activation_lookup" and duration is not None:
            events[request_id]["activation_lookup"].append(float(duration) / 1_000_000)
        elif event == "activation_enqueue_wait" and duration is not None:
            events[request_id]["enqueue"].append((_record_time(record), float(duration) / 1_000_000))
        elif event == "activation_output_queue_wait" and duration is not None:
            events[request_id]["output"].append(float(duration) / 1_000_000)
        elif event == "object_execution" and record.get("phase") == "start":
            events[request_id]["execution_start"].append(_record_time(record))
        elif (event == "object_execution" and record.get("phase") == "end"
              and record.get("outcome") == "ok" and duration is not None):
            events[request_id]["execution_end"].append(
                (_record_time(record), float(duration) / 1_000_000)
            )

    timings: dict[str, dict[str, Any]] = {}
    for request_id, sample in samples.items():
        observed = events.get(request_id, {})
        execution_ends = observed.get("execution_end", [])
        if not execution_ends:
            continue
        execution_end, server_duration = execution_ends[-1]
        timing: dict[str, Any] = {
            "request_id": request_id,
            "region": str(sample["region"]),
            "method": str(sample["method"]),
            "object_id": str(sample.get("object_id", "")),
            "server_duration_ms": server_duration,
            "residual_overhead_ms": float(sample["latency_ms"]) - server_duration,
            "complete": False,
        }
        required = (
            observed.get("placement"), observed.get("activation_lookup"),
            observed.get("enqueue"), observed.get("output"), observed.get("execution_start"),
            sample.get("_started_at_utc") is not None, sample.get("_completed_at_utc") is not None,
        )
        if not all(required):
            timings[request_id] = timing
            continue

        placement = observed["placement"]
        enqueue_end, enqueue_wait = observed["enqueue"][-1]
        route_start = min(end - duration / 1000 for end, duration, _ in placement)
        enqueue_started = enqueue_end - enqueue_wait / 1000
        execution_start = observed["execution_start"][-1]
        output_wait = observed["output"][-1]
        if allow_negative_cross_process:
            negative = [
                {"segment": segment, "duration_ms": (end - start) * 1000,
                 "reason": "negative cross-process wall-clock duration"}
                for segment, start, end in (
                    ("ingress", float(sample["_started_at_utc"]), route_start),
                    ("return", execution_end, float(sample["_completed_at_utc"])),
                )
                if end < start
            ]
            if negative:
                # Routing remains strict: it is not necessarily a cross-process
                # clock comparison. Do not conceal another invalid segment.
                _wall_duration_ms(route_start, enqueue_started, clock_error_ms,
                                  f"request {request_id} routing duration")
                timing["negative_wall_clock"] = negative
                timings[request_id] = timing
                continue
        ingress = _wall_duration_ms(
            float(sample["_started_at_utc"]), route_start, clock_error_ms,
            f"request {request_id} ingress duration",
        )
        routing = _wall_duration_ms(
            route_start, enqueue_started, clock_error_ms,
            f"request {request_id} routing duration",
        )
        returned = _wall_duration_ms(
            execution_end, float(sample["_completed_at_utc"]), clock_error_ms,
            f"request {request_id} return duration",
        )
        execution_persistence = max(0.0, server_duration - output_wait)
        accounted = ingress + routing + enqueue_wait + server_duration + returned
        timing.update({
            "complete": True,
            "ingress_duration_ms": ingress,
            "placement_lookup_duration_ms": sum(duration for _, duration, _ in placement),
            "placement_cache_hits": sum(result == "hit" for _, _, result in placement),
            "placement_cache_misses": sum(result == "miss" for _, _, result in placement),
            "routing_duration_ms": routing,
            "activation_lookup_duration_ms": sum(observed["activation_lookup"]),
            "activation_enqueue_wait_ms": enqueue_wait,
            "activation_output_queue_wait_ms": output_wait,
            "execution_persistence_duration_ms": execution_persistence,
            "return_duration_ms": returned,
            "unattributed_duration_ms": float(sample["latency_ms"]) - accounted,
            "execution_start_utc": datetime.fromtimestamp(execution_start, timezone.utc).isoformat(),
        })
        timings[request_id] = timing
    return timings


def write_latency_breakdown(
    destination: Path,
    sample_paths: Iterable[Path],
    log_paths: Iterable[Path],
    start_s: float,
    end_s: float,
    clock_error_ms: float,
    require_breakdown: bool = False,
    *, allow_negative_cross_process: bool = False,
) -> None:
    sample_paths = list(sample_paths)
    log_paths = list(log_paths)
    rows = [
        row for row in read_samples(sample_paths)
        if start_s <= row["scheduled_at_s"] < end_s
    ]
    timings = _request_timings(log_paths, rows, clock_error_ms, allow_negative_cross_process)
    successful_rows = [row for row in rows if row["status"] == "OK"]
    successful_ids = {
        str(row["request_id"]) for row in successful_rows if row.get("request_id")
    }
    complete_ids = {request_id for request_id, timing in timings.items() if timing["complete"]}
    skipped_ids = {
        request_id for request_id, timing in timings.items()
        if timing.get("negative_wall_clock")
    }
    if require_breakdown and (
        len(successful_ids) != len(successful_rows)
        or successful_ids - complete_ids != (skipped_ids if allow_negative_cross_process else set())
    ):
        missing = sorted(successful_ids - complete_ids)
        incomplete = len(successful_rows) - len(complete_ids)
        raise ValueError(
            f"latency breakdown CSV is incomplete for {incomplete} successful requests"
            + (f" (first missing request_id {missing[0]})" if missing else "")
        )
    fieldnames = [
        "request_id", "region", "method", "object_id", "server_duration_ms",
        "residual_overhead_ms", "placement_cache_hits", "placement_cache_misses",
        *BREAKDOWN_METRICS,
    ]
    destination.parent.mkdir(parents=True, exist_ok=True)
    with destination.open("w", encoding="utf-8", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=fieldnames)
        writer.writeheader()
        for timing in timings.values():
            if timing["complete"]:
                writer.writerow({name: timing.get(name, "") for name in fieldnames})


def _placement_refresh_summary(
    log_paths: Iterable[Path], start_utc: float | None, end_utc: float | None,
) -> list[dict[str, Any]]:
    groups: dict[bool, list[dict[str, Any]]] = defaultdict(list)
    for record in json_records(log_paths):
        if (record.get("schema_version") != 1
                or record.get("event") != "placement_etcd_refresh"
                or record.get("duration_ns") is None):
            continue
        timestamp = _record_time(record)
        if start_utc is not None and timestamp < start_utc:
            continue
        if end_utc is not None and timestamp >= end_utc:
            continue
        groups[bool(record.get("background"))].append(record)
    summaries = []
    for background, records in sorted(groups.items()):
        durations = [float(record["duration_ns"]) / 1_000_000 for record in records]
        summaries.append({
            "background": background,
            "attempts": len(records),
            "successful": sum(record.get("outcome") == "ok" for record in records),
            "installed": sum(bool(record.get("installed")) for record in records),
            "duration_p50_ms": nearest_rank(durations, .50),
            "duration_p95_ms": nearest_rank(durations, .95),
            "duration_p99_ms": nearest_rank(durations, .99),
        })
    return summaries


def summarize(
    sample_paths: Iterable[Path], log_paths: Iterable[Path], start_s: float, end_s: float,
    clock_error_ms: float = 0.0, require_breakdown: bool = False,
    *, allow_negative_cross_process: bool = False,
) -> dict[str, Any]:
    sample_paths = list(sample_paths)
    log_paths = list(log_paths)
    all_rows = read_samples(sample_paths)
    rows = [row for row in all_rows if start_s <= row["scheduled_at_s"] < end_s]
    duration = end_s - start_s
    groups: dict[tuple[str, str], list[dict[str, Any]]] = defaultdict(list)
    for row in rows:
        groups[(str(row["region"]), str(row["method"]))].append(row)
    timings = _request_timings(log_paths, rows, clock_error_ms, allow_negative_cross_process)
    successful_rows = [row for row in rows if row["status"] == "OK"]
    successful_ids = {
        str(row["request_id"]) for row in successful_rows if row.get("request_id")
    }
    complete_ids = {request_id for request_id, timing in timings.items() if timing["complete"]}
    skipped = [
        {"request_id": request_id, **negative}
        for request_id, timing in timings.items()
        for negative in timing.get("negative_wall_clock", [])
    ]
    skipped_ids = {item["request_id"] for item in skipped}
    if require_breakdown and (
        len(successful_ids) != len(successful_rows)
        or successful_ids - complete_ids != (skipped_ids if allow_negative_cross_process else set())
    ):
        missing = sorted(successful_ids - complete_ids)
        incomplete = len(successful_rows) - len(complete_ids)
        raise ValueError(
            f"latency breakdown is incomplete for {incomplete} successful requests"
            + (f" (first missing request_id {missing[0]})" if missing else "")
        )
    origins = [
        float(row["_started_at_utc"]) - float(row["started_at_s"])
        for row in all_rows
        if row.get("_started_at_utc") is not None and row.get("started_at_s") is not None
    ]
    origin = min(origins) if origins else None
    grouped: list[dict[str, Any]] = []
    for key, values in sorted(groups.items()):
        group_timings = [
            timing for timing in timings.values()
            if (timing["region"], timing["method"]) == key
        ]
        durations = [timing["server_duration_ms"] for timing in group_timings]
        overhead = [timing["residual_overhead_ms"] for timing in group_timings]
        complete = [timing for timing in group_timings if timing["complete"]]
        summary = {
            "region": key[0],
            "method": key[1],
            **_latency_summary(values, duration),
            "server_samples": len(durations),
            "latency_breakdown_samples": len(complete),
            "placement_cache_hits": sum(timing["placement_cache_hits"] for timing in complete),
            "placement_cache_misses": sum(timing["placement_cache_misses"] for timing in complete),
            "server_duration_p50_ms": nearest_rank(durations, .50) if durations else None,
            "server_duration_p95_ms": nearest_rank(durations, .95) if durations else None,
            "server_duration_p99_ms": nearest_rank(durations, .99) if durations else None,
            "residual_overhead_p50_ms": nearest_rank(overhead, .50) if overhead else None,
            "residual_overhead_p95_ms": nearest_rank(overhead, .95) if overhead else None,
            "residual_overhead_p99_ms": nearest_rank(overhead, .99) if overhead else None,
        }
        for metric in BREAKDOWN_METRICS:
            observed = [timing[metric] for timing in complete]
            prefix = metric.removesuffix("_ms")
            summary[f"{prefix}_p50_ms"] = nearest_rank(observed, .50) if observed else None
            summary[f"{prefix}_p95_ms"] = nearest_rank(observed, .95) if observed else None
            summary[f"{prefix}_p99_ms"] = nearest_rank(observed, .99) if observed else None
        grouped.append(summary)
    return {
        "schema_version": 1,
        "analysis_window": {"start_s": start_s, "end_s": end_s, "duration_s": duration},
        "latency_breakdown": {
            "clock_error_bound_ms": clock_error_ms,
            "successful_samples": len(successful_rows),
            "complete_samples": len(complete_ids),
            **({"skipped_negative_wall_clock": skipped} if allow_negative_cross_process else {}),
        },
        "placement_refresh": _placement_refresh_summary(
            log_paths,
            origin + start_s if origin is not None else None,
            origin + end_s if origin is not None else None,
        ),
        "whole_run_outcomes": _outcomes(all_rows),
        "steady_window": _latency_summary(rows, duration),
        "by_region_and_method": grouped,
    }


def summarize_client(
    sample_paths: Iterable[Path], start_s: float, end_s: float,
) -> dict[str, Any]:
    all_rows = read_samples(sample_paths)
    rows = [row for row in all_rows if start_s <= row["scheduled_at_s"] < end_s]
    duration = end_s - start_s
    groups: dict[tuple[str, str], list[dict[str, Any]]] = defaultdict(list)
    for row in rows:
        groups[(str(row["region"]), str(row["method"]))].append(row)
    return {
        "schema_version": 1,
        "analysis_window": {"start_s": start_s, "end_s": end_s, "duration_s": duration},
        "whole_run_outcomes": _outcomes(all_rows),
        "window": _latency_summary(rows, duration),
        "by_region_and_method": [
            {"region": region, "method": method, **_latency_summary(values, duration)}
            for (region, method), values in sorted(groups.items())
        ],
    }


def combine_intervals(paths: Iterable[Path], destination: Path) -> None:
    rows: list[dict[str, str]] = []
    fieldnames: list[str] = []
    for path in paths:
        region = _region(path)
        with path.open(encoding="utf-8", newline="") as handle:
            reader = csv.DictReader(handle)
            if reader.fieldnames and not fieldnames:
                fieldnames = ["region", *reader.fieldnames]
            for row in reader:
                rows.append({"region": region, **row})
    destination.parent.mkdir(parents=True, exist_ok=True)
    with destination.open("w", encoding="utf-8", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=fieldnames)
        writer.writeheader()
        writer.writerows(rows)


def summarize_resources(
    paths: Iterable[Path], start_at: str, start_s: float, end_s: float,
) -> dict[str, Any]:
    origin = datetime.fromisoformat(start_at.replace("Z", "+00:00")).astimezone(timezone.utc).timestamp()
    metrics = (
        "cpu_percent", "memory_usage_bytes", "memory_percent",
        "network_rx_bytes_per_second", "network_tx_bytes_per_second",
        "block_read_bytes_per_second", "block_write_bytes_per_second",
    )
    groups: dict[tuple[str, str], dict[str, list[float]]] = defaultdict(lambda: defaultdict(list))
    for path in paths:
        with path.open(encoding="utf-8", newline="") as handle:
            for line_number, row in enumerate(csv.DictReader(handle), 2):
                try:
                    timestamp = datetime.fromisoformat(row["collected_at"].replace("Z", "+00:00")).timestamp()
                except (KeyError, ValueError) as error:
                    raise ValueError(f"{path}:{line_number}: malformed resource timestamp") from error
                elapsed = timestamp - origin
                if not start_s <= elapsed < end_s:
                    continue
                key = (row.get("region", ""), row.get("service", ""))
                for metric in metrics:
                    value = row.get(metric, "")
                    if value not in {None, ""}:
                        groups[key][metric].append(float(value))
    rows = []
    for (region, service), values in sorted(groups.items()):
        summary: dict[str, Any] = {"region": region, "service": service}
        for metric in metrics:
            observed = values.get(metric, [])
            summary[f"{metric}_p50"] = nearest_rank(observed, .50) if observed else None
            summary[f"{metric}_p95"] = nearest_rank(observed, .95) if observed else None
            summary[f"{metric}_max"] = max(observed) if observed else None
        rows.append(summary)
    return {
        "schema_version": 1,
        "analysis_window": {"start_s": start_s, "end_s": end_s},
        "by_region_and_service": rows,
    }


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--samples", nargs="+", required=True, type=Path)
    parser.add_argument("--logs", nargs="+", required=True, type=Path)
    parser.add_argument("--start-s", type=float, default=60)
    parser.add_argument("--end-s", type=float, default=600)
    parser.add_argument("--clock-error-ms", type=float, default=0)
    parser.add_argument("--require-breakdown", action="store_true")
    parser.add_argument("--breakdown-output", type=Path)
    parser.add_argument("--output", required=True, type=Path)
    args = parser.parse_args()
    if args.end_s <= args.start_s:
        parser.error("--end-s must be greater than --start-s")
    try:
        write_json(args.output, summarize(
            args.samples, args.logs, args.start_s, args.end_s,
            args.clock_error_ms, args.require_breakdown,
        ))
        if args.breakdown_output:
            write_latency_breakdown(
                args.breakdown_output, args.samples, args.logs,
                args.start_s, args.end_s, args.clock_error_ms, args.require_breakdown,
            )
    except (OSError, ValueError, json.JSONDecodeError) as error:
        parser.error(str(error))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
