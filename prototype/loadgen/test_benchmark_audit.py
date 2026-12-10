import csv
import json
from pathlib import Path

import pytest

from benchmark_audit import load_samples, verify_benchmark


SUCCESSFUL = "00112233445566778899aabbccddeeff"
AMBIGUOUS = "102132435465768798a9bacbdcedfe0f"
ABSENT = "ffeeddccbbaa99887766554433221100"


def _write_samples(path: Path) -> None:
    path.parent.mkdir(parents=True)
    (path.parent / "metadata.json").write_text(json.dumps({"region": "eu"}), encoding="utf-8")
    with path.open("w", encoding="utf-8", newline="") as handle:
        writer = csv.DictWriter(
            handle,
            fieldnames=["object_kind", "object_id", "method", "operation_id", "status", "latency_ms"],
        )
        writer.writeheader()
        writer.writerows(
            [
                {"object_kind": "benchmark", "object_id": 101, "method": "read", "status": "OK", "latency_ms": 10},
                {"object_kind": "benchmark", "object_id": 101, "method": "read", "status": "OK", "latency_ms": 300},
                {"object_kind": "benchmark", "object_id": 101, "method": "read", "status": "INVALID_ARGUMENT"},
                {"object_kind": "benchmark", "object_id": 101, "method": "write", "operation_id": SUCCESSFUL, "status": "OK", "latency_ms": 20},
                {"object_kind": "benchmark", "object_id": 101, "method": "write", "operation_id": AMBIGUOUS, "status": "DEADLINE_EXCEEDED"},
                {"object_kind": "benchmark", "object_id": 101, "method": "write", "operation_id": ABSENT, "status": "UNAVAILABLE"},
            ]
        )


def test_verify_benchmark_reconciles_audit_membership_and_outcomes(tmp_path: Path) -> None:
    path = tmp_path / "eu" / "run" / "samples.csv"
    _write_samples(path)
    samples = load_samples([path], 101)

    def invoke(method: str, payload: bytes) -> bytes:
        if method == "contains":
            operation_ids = json.loads(payload)["operation_ids"]
            return json.dumps(
                {
                    "version": 2,
                    "operation_ids": operation_ids,
                    "present": [value != ABSENT for value in operation_ids],
                }
            ).encode()
        assert method == "audit"
        return json.dumps(
            {
                "version": 2,
                "configured": True,
                "state_valid": True,
                "operation_count": 2,
                "actual_operation_count": 2,
                "operation_digest": "a" * 64,
                "actual_operation_digest": "a" * 64,
            }
        ).encode()

    report = verify_benchmark(invoke, samples, 101, [path], 2, 250)

    assert report["passed"] is True
    assert report["writes"]["missing_successful_count"] == 0
    assert report["writes"]["ambiguous_present_non_successful_operation_ids"] == [AMBIGUOUS]
    assert report["writes"]["absent_non_successful_count"] == 1
    assert report["outcomes"]["total"] == {
        "requests": 6,
        "successful": 3,
        "rejected": 1,
        "timed_out": 1,
        "dropped": 0,
        "transport_or_unknown_failed": 1,
        "delayed_successful": 1,
        "status_counts": {"DEADLINE_EXCEEDED": 1, "INVALID_ARGUMENT": 1, "OK": 3, "UNAVAILABLE": 1},
    }
    assert report["outcomes"]["by_region"]["eu"]["requests"] == 6


def test_verify_benchmark_fails_when_acknowledged_write_is_missing(tmp_path: Path) -> None:
    path = tmp_path / "eu" / "run" / "samples.csv"
    _write_samples(path)
    samples = load_samples([path], 101)

    def invoke(method: str, payload: bytes) -> bytes:
        if method == "contains":
            operation_ids = json.loads(payload)["operation_ids"]
            return json.dumps({"version": 2, "operation_ids": operation_ids, "present": [False] * len(operation_ids)}).encode()
        return json.dumps(
            {
                "version": 2,
                "configured": True,
                "state_valid": True,
                "operation_count": 0,
                "actual_operation_count": 0,
                "operation_digest": "0" * 64,
                "actual_operation_digest": "0" * 64,
            }
        ).encode()

    report = verify_benchmark(invoke, samples, 101, [path], 500, 250)

    assert report["passed"] is False
    assert report["writes"]["missing_successful_operation_ids"] == [SUCCESSFUL]
    assert "1 acknowledged write(s) are absent" in report["failures"]


def test_load_samples_rejects_duplicate_write_ids(tmp_path: Path) -> None:
    path = tmp_path / "eu" / "run" / "samples.csv"
    _write_samples(path)
    duplicate = tmp_path / "us" / "run" / "samples.csv"
    _write_samples(duplicate)

    with pytest.raises(ValueError, match="appears in both"):
        load_samples([path, duplicate], 101)
