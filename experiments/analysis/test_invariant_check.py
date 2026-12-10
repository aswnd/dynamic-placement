import csv
import json
from pathlib import Path

from invariant_check import check_invariant


def _execution(execution_id: str, request_id: str, runtime: str, epoch: int, start: str, end: str) -> list[dict]:
    common = {
        "schema_version": 1,
        "event": "object_execution",
        "execution_id": execution_id,
        "request_id": request_id,
        "object_kind": "benchmark",
        "object_id": 7,
        "object_epoch": epoch,
        "serving_runtime_id": runtime,
        "serving_cluster_id": runtime.split("-")[1].lower(),
        "serving_lease_id": 11,
        "activation_generation": 1,
        "method": "write",
    }
    return [{**common, "phase": "start", "time": start}, {**common, "phase": "end", "time": end}]


def _write_inputs(tmp_path: Path, records: list[dict], samples: list[dict]) -> tuple[Path, Path]:
    log = tmp_path / "node.jsonl"
    log.write_text("".join(json.dumps(record) + "\n" for record in records), encoding="utf-8")
    sample = tmp_path / "samples.csv"
    fields = [
        "object_kind", "object_id", "method", "request_id", "operation_id", "status",
        "state_sequence", "state_digest", "operation_sequence", "previous_state_digest",
        "operation_state_digest",
    ]
    with sample.open("w", encoding="utf-8", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=fields)
        writer.writeheader()
        writer.writerows(samples)
    return log, sample


def _sample(request: str, sequence: int, previous: str, result: str) -> dict:
    return {
        "object_kind": "benchmark",
        "object_id": 7,
        "method": "write",
        "request_id": request,
        "operation_id": request,
        "status": "OK",
        "state_sequence": sequence,
        "state_digest": result,
        "operation_sequence": sequence,
        "previous_state_digest": previous,
        "operation_state_digest": result,
    }


def test_accepts_one_owner_and_one_linear_chain(tmp_path: Path) -> None:
    first, second = "1" * 64, "2" * 64
    records = _execution("e1", "a" * 32, "RT-EU-1", 1, "2026-01-01T00:00:00Z", "2026-01-01T00:00:00.001Z")
    records += _execution("e2", "b" * 32, "RT-EU-1", 1, "2026-01-01T00:00:00.002Z", "2026-01-01T00:00:00.003Z")
    log, sample = _write_inputs(
        tmp_path,
        records,
        [_sample("a" * 32, 1, "0" * 64, first), _sample("b" * 32, 2, first, second)],
    )
    report = check_invariant([log], [sample], 0)
    assert report.violations == []
    assert report.inconclusive == []


def test_detects_overlapping_owners_and_state_fork(tmp_path: Path) -> None:
    records = _execution("e1", "a" * 32, "RT-EU-1", 1, "2026-01-01T00:00:00Z", "2026-01-01T00:00:00.010Z")
    records += _execution("e2", "b" * 32, "RT-US-1", 2, "2026-01-01T00:00:00.002Z", "2026-01-01T00:00:00.008Z")
    log, sample = _write_inputs(
        tmp_path,
        records,
        [_sample("a" * 32, 1, "0" * 64, "1" * 64), _sample("b" * 32, 1, "0" * 64, "2" * 64)],
    )
    report = check_invariant([log], [sample], 0)
    assert any("intervals overlap" in violation for violation in report.violations)
    assert any("divergent digests" in violation for violation in report.violations)
    assert any("sequence 1 forks" in violation for violation in report.violations)


def test_missing_execution_for_successful_response_is_inconclusive(tmp_path: Path) -> None:
    request_id = "a" * 32
    log, sample = _write_inputs(
        tmp_path,
        [],
        [_sample(request_id, 1, "0" * 64, "1" * 64)],
    )
    report = check_invariant([log], [sample], 0)
    assert report.violations == []
    assert report.inconclusive == [
        f"successful benchmark request_id {request_id} has no object_execution record"
    ]


def test_deliberate_crash_closes_execution_on_same_incarnation(tmp_path: Path) -> None:
    request_id = "a" * 32
    records = _execution(
        "e1", request_id, "RT-EU-1", 1,
        "2026-01-01T00:00:00Z", "2026-01-01T00:00:00.001Z",
    )[:1]
    records.append({
        "schema_version": 1,
        "event": "failpoint_triggered",
        "action": "crash",
        "name": "normal.after_execution",
        "runtime_id": "RT-EU-1",
        "serving_lease_id": 11,
        "time": "2026-01-01T00:00:00.001Z",
    })
    log, sample = _write_inputs(tmp_path, records, [])

    report = check_invariant([log], [sample], 0)

    assert report.executions == 1
    assert report.violations == []
    assert report.inconclusive == []


def test_deliberate_crash_boundary_still_exposes_overlap(tmp_path: Path) -> None:
    records = _execution(
        "e1", "a" * 32, "RT-EU-1", 1,
        "2026-01-01T00:00:00Z", "2026-01-01T00:00:00.010Z",
    )[:1]
    records.append({
        "schema_version": 1,
        "event": "failpoint_triggered",
        "action": "crash",
        "runtime_id": "RT-EU-1",
        "serving_lease_id": 11,
        "time": "2026-01-01T00:00:00.010Z",
    })
    records += _execution(
        "e2", "b" * 32, "RT-US-1", 2,
        "2026-01-01T00:00:00.005Z", "2026-01-01T00:00:00.006Z",
    )
    log, sample = _write_inputs(tmp_path, records, [])

    report = check_invariant([log], [sample], 0)

    assert any("intervals overlap" in violation for violation in report.violations)
    assert report.inconclusive == []


def test_crash_from_other_incarnation_does_not_close_execution(tmp_path: Path) -> None:
    records = _execution(
        "e1", "a" * 32, "RT-EU-1", 1,
        "2026-01-01T00:00:00Z", "2026-01-01T00:00:00.001Z",
    )[:1]
    records.append({
        "schema_version": 1,
        "event": "failpoint_triggered",
        "action": "crash",
        "runtime_id": "RT-EU-1",
        "serving_lease_id": 12,
        "time": "2026-01-01T00:00:00.001Z",
    })
    log, sample = _write_inputs(tmp_path, records, [])

    report = check_invariant([log], [sample], 0)

    assert report.executions == 0
    assert report.inconclusive == ["execution_id e1 has no end record"]


def test_non_crashing_failpoint_does_not_close_execution(tmp_path: Path) -> None:
    records = _execution(
        "e1", "a" * 32, "RT-EU-1", 1,
        "2026-01-01T00:00:00Z", "2026-01-01T00:00:00.001Z",
    )[:1]
    records.append({
        "schema_version": 1,
        "event": "failpoint_triggered",
        "action": "return_error",
        "runtime_id": "RT-EU-1",
        "serving_lease_id": 11,
        "time": "2026-01-01T00:00:00.001Z",
    })
    log, sample = _write_inputs(tmp_path, records, [])

    report = check_invariant([log], [sample], 0)

    assert report.executions == 0
    assert report.inconclusive == ["execution_id e1 has no end record"]
