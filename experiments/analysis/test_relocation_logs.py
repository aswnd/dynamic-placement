import io
import json
from pathlib import Path

from relocation_logs import parse_records, summarize, write_csv


def test_parse_and_summarize_completed_relocation_stages(tmp_path: Path) -> None:
    path = tmp_path / "node.jsonl"
    records = [
        {"event": "other"},
        {
            "schema_version": 1,
            "event": "relocation_stage",
            "phase": "start",
            "operation_id": "one",
            "stage": "drain",
        },
        {
            "schema_version": 1,
            "event": "relocation_stage",
            "phase": "end",
            "operation_id": "one",
            "mode": "precopy",
            "stage": "drain",
            "outcome": "ok",
            "duration_ns": 2_500_000,
            "committed_target_epoch": 2,
            "activated_epoch": 3,
        },
        {
            "schema_version": 1,
            "event": "activation_drain",
            "phase": "end",
            "operation_id": "one",
            "stage": "final_upload",
            "outcome": "ok",
            "duration_ns": 2_000_000,
        },
        {
            "schema_version": 1,
            "event": "precopy_target_stage",
            "phase": "end",
            "session_id": "session-1",
            "stage": "download_garage_baseline",
            "outcome": "ok",
            "duration_ns": 3_000_000,
        },
        {
            "schema_version": 1,
            "event": "activation_upload",
            "phase": "end",
            "operation_id": "one",
            "stage": "garage_batch",
            "outcome": "ok",
            "duration_ns": 4_000_000,
            "attempts": 1,
            "first_sequence": 7,
            "last_sequence": 9,
        },
    ]
    path.write_text("".join(f"node-1 | {json.dumps(record)}\n" for record in records), encoding="utf-8")

    parsed = parse_records([path])
    assert len(parsed) == 4
    assert parsed[0]["duration_ms"] == 2.5
    assert parsed[0]["committed_target_epoch"] == 2
    assert parsed[0]["activated_epoch"] == 3
    assert parsed[1]["duration_ms"] == 2.0
    assert parsed[2]["duration_ms"] == 3.0
    assert parsed[2]["session_id"] == "session-1"
    assert parsed[3]["duration_ms"] == 4.0
    assert parsed[3]["attempts"] == 1
    assert summarize(parsed) == [
        {
            "mode": "precopy",
            "stage": "drain",
            "count": 1,
            "errors": 0,
            "median_ms": 2.5,
            "p95_ms": 2.5,
            "max_ms": 2.5,
        },
        {
            "mode": "precopy",
            "stage": "drain.final_upload",
            "count": 1,
            "errors": 0,
            "median_ms": 2.0,
            "p95_ms": 2.0,
            "max_ms": 2.0,
        },
        {
            "mode": "precopy",
            "stage": "target.download_garage_baseline",
            "count": 1,
            "errors": 0,
            "median_ms": 3.0,
            "p95_ms": 3.0,
            "max_ms": 3.0,
        },
        {
            "mode": "precopy",
            "stage": "upload.garage_batch",
            "count": 1,
            "errors": 0,
            "median_ms": 4.0,
            "p95_ms": 4.0,
            "max_ms": 4.0,
        },
    ]

    output = io.StringIO()
    write_csv(parsed, output)
    assert "operation_id" in output.getvalue()
    assert "one" in output.getvalue()
    assert "session-1" in output.getvalue()
    assert "committed_target_epoch" in output.getvalue()
    assert ",2,3," in output.getvalue()
