import io
import json
from datetime import datetime, timezone
from pathlib import Path

from recovery_logs import build_timeline, build_trials, parse_records, summarize, write_csv


def test_parse_and_summarize_recovery_and_activation_durations(tmp_path: Path) -> None:
    path = tmp_path / "node.jsonl"
    records = [
        {"schema_version": 1, "event": "failure_detected", "recovery_id": "benchmark/7/2"},
        {
            "schema_version": 1,
            "event": "recovery_postgres",
            "phase": "start",
            "stage": "read_tail",
            "recovery_id": "benchmark/7/2",
        },
        {
            "schema_version": 1,
            "event": "recovery_postgres",
            "phase": "end",
            "stage": "read_tail",
            "recovery_id": "benchmark/7/2",
            "outcome": "ok",
            "duration_ns": 2_500_000,
        },
        {
            "schema_version": 1,
            "event": "activation_ready",
            "recovery_id": "benchmark/7/2",
            "target_object_epoch": 2,
            "target_runtime_id": "RT-US-1",
            "target_cluster_id": "us",
            "duration_ns": 8_000_000,
        },
        {
            "schema_version": 1,
            "event": "activation_startup",
            "phase": "end",
            "stage": "prepare_storage",
            "recovery_id": "benchmark/7/2",
            "startup_mode": "prepared_relocation",
            "outcome": "ok",
            "duration_ns": 6_000_000,
        },
        {
            "schema_version": 1,
            "event": "activation_ready",
            "recovery_id": "benchmark/7/1",
            "startup_mode": "creation",
            "duration_ns": 3_000_000,
        },
        {
            "schema_version": 1,
            "event": "activation_startup",
            "phase": "end",
            "stage": "prepare_storage",
            "recovery_id": "benchmark/7/1",
            "startup_mode": "creation",
            "outcome": "ok",
            "duration_ns": 2_000_000,
        },
    ]
    path.write_text("".join(f"node | {json.dumps(record)}\n" for record in records), encoding="utf-8")

    parsed = parse_records([path])
    assert [(record["event"], record["stage"]) for record in parsed] == [
        ("recovery_postgres", "read_tail"),
        ("activation_ready", "startup_unknown"),
        ("activation_startup", "prepare_storage"),
    ]
    summary = {(record["event"], record["stage"]): record for record in summarize(parsed)}
    assert summary[("recovery_postgres", "read_tail")]["median_ms"] == 2.5
    assert summary[("activation_startup", "prepare_storage")]["median_ms"] == 6.0
    assert parsed[1]["target_runtime_id"] == "RT-US-1"

    output = io.StringIO()
    write_csv(parsed, output)
    assert "recovery_id" in output.getvalue()
    assert "benchmark/7/2" in output.getvalue()


def test_timeline_and_union_do_not_sum_overlapping_stages() -> None:
    raw = [
        {"schema_version": 1, "recovery_id": "k/1/2", "event": "failure_detected",
         "time": "2026-09-21T12:00:01Z"},
        {"schema_version": 1, "recovery_id": "k/1/2", "event": "placement_reassigned",
         "time": "2026-09-21T12:00:01.100Z"},
        # 100--500 ms and 200--900 ms: 800 ms union, not the 1,100 ms sum.
        {"schema_version": 1, "recovery_id": "k/1/2", "event": "recovery_postgres",
         "stage": "read_tail", "phase": "end", "outcome": "ok",
         "duration_ns": 400_000_000, "time": "2026-09-21T12:00:01.500Z"},
        {"schema_version": 1, "recovery_id": "k/1/2", "event": "recovery_garage",
         "stage": "download_source", "phase": "end", "outcome": "ok",
         "duration_ns": 700_000_000, "time": "2026-09-21T12:00:01.900Z"},
        {"schema_version": 1, "recovery_id": "k/1/2", "event": "activation_ready",
         "duration_ns": 850_000_000, "time": "2026-09-21T12:00:01.950Z"},
    ]
    timeline = build_timeline(raw)
    trial = build_trials(timeline, {})[0]
    assert trial["timed_stage_union_ms"] == 800
    assert trial["reassignment_to_ready_ms"] == 850
    assert trial["detection_delay_ms"] == ""
    assert trial["application_interruption_ms"] == ""
    assert trial["application_interruption_status"] == "missing injection time"


def test_injections_limit_trials_to_measured_recoveries() -> None:
    raw = [
        {"schema_version": 1, "recovery_id": "k/old/2", "event": "failure_detected",
         "time": "2026-09-21T11:00:01Z"},
        {"schema_version": 1, "recovery_id": "k/measured/2", "event": "failure_detected",
         "time": "2026-09-21T12:00:01Z"},
    ]
    injection = datetime(2026, 9, 21, 12, 0, tzinfo=timezone.utc)

    trials = build_trials(build_timeline(raw), {"k/measured/2": injection})

    assert [trial["recovery_id"] for trial in trials] == ["k/measured/2"]


def test_application_interruption_uses_only_replacement_responses() -> None:
    raw = [
        {"schema_version": 1, "recovery_id": "k/1/2", "event": "failure_detected",
         "time": "2026-09-21T12:00:01Z"},
        {"schema_version": 1, "recovery_id": "k/1/2", "event": "placement_reassigned",
         "object_kind": "k", "object_id": 1, "target_runtime_id": "new",
         "target_object_epoch": 2, "time": "2026-09-21T12:00:01.100Z"},
        {"schema_version": 1, "recovery_id": "k/1/2", "event": "activation_ready",
         "duration_ns": 850_000_000, "time": "2026-09-21T12:00:01.950Z"},
    ]
    responses = [
        {"object_kind": "k", "object_id": 1, "completed_at": datetime(2026, 9, 21, 11, 59, 59, 900000,
                                                                          tzinfo=timezone.utc),
         "runtime_id": "old", "object_epoch": 1},
        # This post-injection old-owner response must not end the interruption.
        {"object_kind": "k", "object_id": 1, "completed_at": datetime(2026, 9, 21, 12, 0, 1, 960000,
                                                                          tzinfo=timezone.utc),
         "runtime_id": "old", "object_epoch": 1},
        {"object_kind": "k", "object_id": 1, "completed_at": datetime(2026, 9, 21, 12, 0, 2,
                                                                          tzinfo=timezone.utc),
         "runtime_id": "new", "object_epoch": 2},
    ]
    trial = build_trials(
        build_timeline(raw),
        {"k/1/2": datetime(2026, 9, 21, 12, 0, tzinfo=timezone.utc)},
        responses,
    )[0]
    assert trial["application_interruption_ms"] == 2100
    assert trial["application_interruption_status"] == "ok"


def test_summary_has_quartiles_iqr_and_range() -> None:
    records = [{"event": "replay", "stage": "merge", "duration_ms": value, "outcome": "ok"}
               for value in range(1, 11)]
    result = summarize(records)[0]
    assert result["median_ms"] == 5.5
    assert result["q1_ms"] == 3.25
    assert result["q3_ms"] == 7.75
    assert result["iqr_ms"] == 4.5
    assert result["min_ms"] == 1
    assert result["max_ms"] == 10
