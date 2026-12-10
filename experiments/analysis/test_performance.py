import csv
import json
from pathlib import Path

import pytest

from performance import combine_intervals, summarize, summarize_client, summarize_resources, write_latency_breakdown


FIELDS = [
    "workload", "object_kind", "object_id", "method", "request_id", "operation_id",
    "scheduled_at_s", "started_at_s", "completed_at_s", "start_delay_ms", "latency_ms",
    "status", "response_bytes", "state_sequence", "state_digest", "operation_sequence",
    "previous_state_digest", "operation_state_digest",
]


def write_region(root: Path, region: str, rows: list[list[object]]) -> Path:
    directory = root / region / "run"
    directory.mkdir(parents=True)
    (directory / "metadata.json").write_text(json.dumps({
        "region": region,
        "actual_start_utc": "2026-09-22T10:00:00Z",
    }))
    path = directory / "samples.csv"
    with path.open("w", newline="") as handle:
        writer = csv.writer(handle)
        writer.writerow(FIELDS)
        writer.writerows(rows)
    return path


def test_summarizes_only_the_requested_window_and_joins_server_time(tmp_path: Path) -> None:
    eu = write_region(tmp_path, "eu", [
        ["w", "benchmark", 1, "read", "warm", "", 10, 10, 10.1, 1, 100, "OK", 1, 1, "a" * 64, "", "", ""],
        ["w", "benchmark", 1, "read", "eu-read", "", 61, 61, 61.3, 3, 300, "OK", 1, 1, "a" * 64, "", "", ""],
        ["w", "benchmark", 1, "write", "eu-write", "op", 62, 62, 63.2, 4, 1200, "OK", 1, 2, "b" * 64, 2, "a" * 64, "b" * 64],
    ])
    us = write_region(tmp_path, "us", [
        ["w", "benchmark", 1, "read", "drop", "", 63, "", "", "", "", "DROPPED_MAX_IN_FLIGHT", 0, "", "", "", "", ""],
    ])
    log = tmp_path / "node.jsonl"
    records = [
        {
            "time": "2026-09-22T10:01:01.030Z", "schema_version": 1,
            "event": "placement_cache_lookup", "outcome": "ok",
            "request_id": "eu-read", "duration_ns": 20_000_000, "cache_result": "hit",
        },
        {
            "time": "2026-09-22T10:01:01.085Z", "schema_version": 1,
            "event": "activation_lookup", "outcome": "ok",
            "request_id": "eu-read", "duration_ns": 3_000_000,
        },
        {
            "time": "2026-09-22T10:01:01.100Z", "schema_version": 1,
            "event": "activation_enqueue_wait", "outcome": "ok",
            "request_id": "eu-read", "duration_ns": 10_000_000,
        },
        {
            "time": "2026-09-22T10:01:01.105Z", "schema_version": 1,
            "event": "object_execution", "phase": "start",
            "request_id": "eu-read",
        },
        {
            "time": "2026-09-22T10:01:01.110Z", "schema_version": 1,
            "event": "activation_output_queue_wait", "outcome": "ok",
            "request_id": "eu-read", "duration_ns": 5_000_000,
        },
        {
            "time": "2026-09-22T10:01:01.125Z", "schema_version": 1,
            "event": "object_execution", "phase": "end", "outcome": "ok",
            "request_id": "eu-read", "duration_ns": 20_000_000,
        },
        {
            "time": "2026-09-22T10:01:01.050Z", "schema_version": 1,
            "event": "placement_etcd_refresh", "outcome": "ok",
            "background": True, "installed": True, "duration_ns": 7_000_000,
        },
        {
            "time": "2026-09-22T10:01:01.060Z", "schema_version": 1,
            "event": "placement_etcd_refresh", "outcome": "error",
            "background": False, "installed": False, "duration_ns": 9_000_000,
        },
    ]
    log.write_text("".join(json.dumps(record) + "\n" for record in records))

    result = summarize([eu, us], [log], 60, 120)

    assert result["whole_run_outcomes"]["requests"] == 4
    assert result["steady_window"]["requests"] == 3
    assert result["steady_window"]["successful_over_250_ms"] == 2
    assert result["steady_window"]["successful_over_1000_ms"] == 1
    assert result["steady_window"]["offered_over_250_ms"] == 3
    assert result["steady_window"]["offered_over_1000_ms"] == 2
    assert result["steady_window"]["offered_over_250_ms_fraction"] == 1
    assert result["steady_window"]["penalized_mean_latency_ms"] == pytest.approx(10_500)
    assert result["steady_window"]["penalized_cumulative_excess_over_250_ms"] == pytest.approx(30_750)
    assert result["steady_window"]["successful_cumulative_excess_over_250_ms"] == 1000
    assert result["steady_window"]["latency_p90_ms"] == 1200
    assert result["steady_window"]["dropped"] == 1
    assert result["steady_window"]["dropped_fraction"] == 1 / 3
    eu_read = next(row for row in result["by_region_and_method"] if row["region"] == "eu" and row["method"] == "read")
    assert eu_read["server_duration_p95_ms"] == pytest.approx(20)
    assert eu_read["residual_overhead_p95_ms"] == pytest.approx(280)
    assert eu_read["latency_breakdown_samples"] == 1
    assert eu_read["placement_cache_hits"] == 1
    assert eu_read["placement_cache_misses"] == 0
    assert eu_read["ingress_duration_p95_ms"] == pytest.approx(10)
    assert eu_read["placement_lookup_duration_p95_ms"] == pytest.approx(20)
    assert eu_read["routing_duration_p95_ms"] == pytest.approx(80)
    assert eu_read["activation_lookup_duration_p95_ms"] == pytest.approx(3)
    assert eu_read["activation_enqueue_wait_p95_ms"] == pytest.approx(10)
    assert eu_read["activation_output_queue_wait_p95_ms"] == pytest.approx(5)
    assert eu_read["execution_persistence_duration_p95_ms"] == pytest.approx(15)
    assert eu_read["return_duration_p95_ms"] == pytest.approx(175)
    assert eu_read["unattributed_duration_p95_ms"] == pytest.approx(5, abs=0.001)
    assert result["placement_refresh"] == [
        {
            "background": False, "attempts": 1, "successful": 0, "installed": 0,
            "duration_p50_ms": 9, "duration_p95_ms": 9, "duration_p99_ms": 9,
        },
        {
            "background": True, "attempts": 1, "successful": 1, "installed": 1,
            "duration_p50_ms": 7, "duration_p95_ms": 7, "duration_p99_ms": 7,
        },
    ]

    breakdown = tmp_path / "latency-breakdown.csv"
    write_latency_breakdown(breakdown, [eu, us], [log], 60, 120, 0)
    breakdown_rows = list(csv.DictReader(breakdown.open()))
    assert len(breakdown_rows) == 1
    assert breakdown_rows[0]["request_id"] == "eu-read"
    assert float(breakdown_rows[0]["routing_duration_ms"]) == pytest.approx(80)
    assert breakdown_rows[0]["placement_cache_hits"] == "1"


def test_failures_use_the_timeout_penalty_and_extend_no_success_time(tmp_path: Path) -> None:
    eu = write_region(tmp_path, "eu", [
        ["w", "benchmark", 1, "read", "ok-1", "", 0, 0, 1, 0, 1000, "OK", 1, 1, "a" * 64, "", "", ""],
        ["w", "benchmark", 1, "read", "failed", "", 2, 2, 3, 0, 1000, "UNAVAILABLE", 0, "", "", "", "", ""],
        ["w", "benchmark", 1, "read", "ok-2", "", 8, 8, 9, 0, 1000, "OK", 1, 1, "a" * 64, "", "", ""],
    ])
    result = summarize([eu], [], 0, 10)["steady_window"]

    assert result["offered_over_250_ms"] == 3
    assert result["offered_over_1000_ms"] == 1
    assert result["penalized_mean_latency_ms"] == pytest.approx(32_000 / 3)
    assert result["penalized_cumulative_excess_over_250_ms"] == 31_250
    assert result["maximum_continuous_no_success_interval_ms"] == 8000

    client = summarize_client([eu], 2, 10)
    assert client["window"]["requests"] == 2
    assert client["window"]["offered_over_250_ms"] == 2
    assert client["window"]["maximum_continuous_no_success_interval_ms"] == 7000


def test_requires_complete_latency_breakdown(tmp_path: Path) -> None:
    eu = write_region(tmp_path, "eu", [
        ["w", "benchmark", 1, "read", "missing", "", 61, 61, 61.1, 1, 100, "OK", 1, 1, "a" * 64, "", "", ""],
    ])
    log = tmp_path / "node.jsonl"
    log.write_text(json.dumps({
        "time": "2026-09-22T10:01:01.1Z", "schema_version": 1,
        "event": "object_execution", "phase": "end", "outcome": "ok",
        "request_id": "missing", "duration_ns": 1_000_000,
    }) + "\n")

    with pytest.raises(ValueError, match="incomplete for 1 successful requests"):
        summarize([eu], [log], 60, 120, require_breakdown=True)
    with pytest.raises(ValueError, match="incomplete for 1 successful requests"):
        summarize([eu], [log], 60, 120, require_breakdown=True,
                  allow_negative_cross_process=True)


def test_opt_in_skips_only_negative_cross_process_breakdown(tmp_path: Path) -> None:
    eu = write_region(tmp_path, "eu", [
        ["w", "benchmark", 1, "read", "negative", "", 61, 61.015, 61.3, 0, 285, "OK", 1, 1, "a" * 64, "", "", ""],
        ["w", "benchmark", 1, "read", "valid", "", 62, 62, 62.3, 0, 300, "OK", 1, 1, "a" * 64, "", "", ""],
    ])
    log = tmp_path / "node.jsonl"
    records = []
    def event(request_id: str, second: int, event_name: str, millis: int, **extra: object) -> dict:
        return {
            "time": f"2026-09-22T10:01:{second:02d}.{millis:03d}Z",
            "schema_version": 1, "event": event_name,
            "request_id": request_id, **extra,
        }
    for request_id, second in (("negative", 1), ("valid", 2)):
        records.extend([
            event(request_id, second, "placement_cache_lookup", 30, duration_ns=20_000_000, cache_result="hit"),
            event(request_id, second, "activation_lookup", 85, duration_ns=3_000_000),
            event(request_id, second, "activation_enqueue_wait", 100, duration_ns=10_000_000),
            event(request_id, second, "object_execution", 105, phase="start"),
            event(request_id, second, "activation_output_queue_wait", 110, duration_ns=5_000_000),
            event(request_id, second, "object_execution", 125, phase="end", outcome="ok", duration_ns=20_000_000),
        ])
    log.write_text("".join(json.dumps(record) + "\n" for record in records))

    with pytest.raises(ValueError, match="request negative ingress duration is -5.000 ms"):
        summarize([eu], [log], 60, 120, require_breakdown=True)
    with pytest.raises(ValueError, match="request negative ingress duration is -5.000 ms"):
        write_latency_breakdown(tmp_path / "strict.csv", [eu], [log], 60, 120, 0,
                                require_breakdown=True)

    result = summarize([eu], [log], 60, 120, require_breakdown=True,
                       allow_negative_cross_process=True)
    breakdown = result["latency_breakdown"]
    assert breakdown["successful_samples"] == 2
    assert breakdown["complete_samples"] == 1
    assert breakdown["skipped_negative_wall_clock"] == [{
        "request_id": "negative", "segment": "ingress",
        "duration_ms": pytest.approx(-5, abs=0.001),
        "reason": "negative cross-process wall-clock duration",
    }]
    assert result["whole_run_outcomes"]["requests"] == 2
    assert result["steady_window"]["successful"] == 2
    path = tmp_path / "partial.csv"
    write_latency_breakdown(path, [eu], [log], 60, 120, 0,
                            require_breakdown=True, allow_negative_cross_process=True)
    rows = list(csv.DictReader(path.open()))
    assert len(rows) == 1
    assert rows[0]["request_id"] == "valid"
    assert float(rows[0]["ingress_duration_ms"]) == pytest.approx(10)

    # Opt-in is not a blanket waiver for negative node-side routing evidence.
    for record in records:
        if record["request_id"] == "valid" and record["event"] == "activation_enqueue_wait":
            record["time"] = "2026-09-22T10:01:02.005Z"
    log.write_text("".join(json.dumps(record) + "\n" for record in records))
    with pytest.raises(ValueError, match="request valid routing duration is -15.000 ms"):
        summarize([eu], [log], 60, 120, require_breakdown=True,
                  allow_negative_cross_process=True)

    for record in records:
        if record["request_id"] == "valid" and record["event"] == "activation_enqueue_wait":
            record["time"] = "2026-09-22T10:01:02.100Z"
        if (record["request_id"] == "valid" and record["event"] == "object_execution"
                and record.get("phase") == "end"):
            record["time"] = "2026-09-22T10:01:02.325Z"
    log.write_text("".join(json.dumps(record) + "\n" for record in records))
    partial = summarize([eu], [log], 60, 120, require_breakdown=True,
                        allow_negative_cross_process=True)["latency_breakdown"]
    assert partial["complete_samples"] == 0
    assert {item["segment"] for item in partial["skipped_negative_wall_clock"]} == {
        "ingress", "return",
    }


def test_combines_interval_files_with_region(tmp_path: Path) -> None:
    paths = []
    for region in ("eu", "us"):
        directory = tmp_path / region / "run"
        directory.mkdir(parents=True)
        (directory / "metadata.json").write_text(json.dumps({"region": region}))
        path = directory / "intervals.csv"
        path.write_text("second,offered\n0,2\n")
        paths.append(path)
    destination = tmp_path / "combined.csv"
    combine_intervals(paths, destination)
    assert destination.read_text().splitlines() == ["region,second,offered", "eu,0,2", "us,0,2"]


def test_summarizes_resources_in_the_warm_window(tmp_path: Path) -> None:
    path = tmp_path / "container-rates.csv"
    path.write_text(
        "collected_at,region,service,cpu_percent,memory_usage_bytes,memory_percent,"
        "network_rx_bytes_per_second,network_tx_bytes_per_second,"
        "block_read_bytes_per_second,block_write_bytes_per_second\n"
        "2026-09-22T10:00:30Z,fsn,prototype_node-fsn,90,1,10,1,2,3,4\n"
        "2026-09-22T10:01:01Z,fsn,prototype_node-fsn,10,100,20,10,20,30,40\n"
        "2026-09-22T10:01:02Z,fsn,prototype_node-fsn,20,200,40,20,40,60,80\n"
    )
    result = summarize_resources([path], "2026-09-22T10:00:00Z", 60, 600)
    row = result["by_region_and_service"][0]
    assert row["cpu_percent_p50"] == 10
    assert row["cpu_percent_p95"] == 20
    assert row["memory_usage_bytes_max"] == 200
