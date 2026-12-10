import io
import json
from pathlib import Path

import pytest
from policy_relocations import compare_records, write_csv


def _decision(identifier: str, *, decision: str = "relocate") -> dict:
    return {
        "time": "2026-01-01T00:00:00Z",
        "schema_version": 1,
        "event": "policy_decision",
        "recommendation_id": identifier,
        "policy": "proactive",
        "object_kind": "benchmark",
        "object_id": 7,
        "object_epoch": 3,
        "current_cluster_id": "eu",
        "candidate_cluster_id": "us",
        "decision": decision,
        "estimated_relocation_total_seconds": 4.0,
        "estimated_relocation_downtime_seconds": 1.0,
    }


def _write(path: Path, records: list[dict]) -> None:
    path.write_text(
        "".join(json.dumps(record) + "\n" for record in records), encoding="utf-8"
    )


def test_compare_policy_estimate_with_observed_stages(tmp_path: Path) -> None:
    path = tmp_path / "node.jsonl"
    records = [
        _decision("complete"),
        {
            "time": "2026-01-01T00:00:00.1Z",
            "schema_version": 1,
            "event": "policy_action",
            "recommendation_id": "complete",
            "decision": "execute",
            "reason": "recommendation_accepted",
        },
        {
            "schema_version": 1,
            "event": "relocation_stage",
            "recommendation_id": "complete",
            "operation_id": "operation-1",
            "phase": "end",
            "stage": "total",
            "outcome": "ok",
            "duration_ns": 5_000_000_000,
        },
        {
            "schema_version": 1,
            "event": "relocation_stage",
            "recommendation_id": "complete",
            "operation_id": "operation-1",
            "phase": "end",
            "stage": "downtime",
            "outcome": "ok",
            "duration_ns": 500_000_000,
        },
        _decision("skipped"),
        {
            "schema_version": 1,
            "event": "policy_action",
            "recommendation_id": "skipped",
            "decision": "skip",
            "reason": "object_epoch_changed",
        },
    ]
    _write(path, records)

    comparisons = compare_records([path])
    assert len(comparisons) == 2
    complete = comparisons[0]
    assert complete["status"] == "complete"
    assert complete["operation_id"] == "operation-1"
    assert complete["observed_total_seconds"] == 5.0
    assert complete["total_error_seconds"] == 1.0
    assert complete["total_relative_error"] == 0.25
    assert complete["observed_downtime_seconds"] == 0.5
    assert complete["downtime_error_seconds"] == -0.5
    assert complete["downtime_relative_error"] == -0.5
    assert comparisons[1]["status"] == "action_skipped"
    assert comparisons[1]["observed_total_seconds"] == ""

    output = io.StringIO()
    write_csv(comparisons, output)
    assert "recommendation_id" in output.getvalue()
    assert "operation-1" in output.getvalue()


def test_comparison_rejects_uncorrelated_relocating_decision(tmp_path: Path) -> None:
    path = tmp_path / "node.jsonl"
    _write(path, [_decision("")])

    with pytest.raises(ValueError, match="no recommendation_id"):
        compare_records([path])
