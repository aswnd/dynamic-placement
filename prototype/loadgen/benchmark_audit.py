#!/usr/bin/env python3
from __future__ import annotations

import argparse
import csv
import json
import secrets
import sys
from collections import Counter
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Callable, Iterable


BENCHMARK_VERSION = 2
REJECTED_STATUSES = {
    "ABORTED",
    "ALREADY_EXISTS",
    "FAILED_PRECONDITION",
    "INVALID_ARGUMENT",
    "NOT_FOUND",
    "OUT_OF_RANGE",
    "PERMISSION_DENIED",
    "RESOURCE_EXHAUSTED",
    "UNAUTHENTICATED",
    "UNIMPLEMENTED",
}


@dataclass(frozen=True)
class Sample:
    region: str
    method: str
    status: str
    operation_id: str
    latency_ms: float | None


def load_samples(paths: Iterable[Path], object_id: int) -> list[Sample]:
    samples: list[Sample] = []
    operation_sources: dict[str, str] = {}
    for path in paths:
        region = _sample_region(path)
        with path.open(encoding="utf-8", newline="") as handle:
            for line_number, row in enumerate(csv.DictReader(handle), 2):
                if row.get("object_kind") != "benchmark":
                    continue
                try:
                    row_object_id = int(row["object_id"])
                except (KeyError, TypeError, ValueError) as error:
                    raise ValueError(f"{path}:{line_number} has an invalid object_id") from error
                if row_object_id != object_id:
                    continue
                method = row.get("method", "")
                operation_id = row.get("operation_id", "")
                if method == "write":
                    if len(operation_id) != 32:
                        raise ValueError(f"{path}:{line_number} has an invalid write operation_id")
                    try:
                        bytes.fromhex(operation_id)
                    except ValueError as error:
                        raise ValueError(f"{path}:{line_number} has an invalid write operation_id") from error
                    source = f"{path}:{line_number}"
                    if operation_id in operation_sources:
                        raise ValueError(
                            f"write operation_id {operation_id} appears in both "
                            f"{operation_sources[operation_id]} and {source}"
                        )
                    operation_sources[operation_id] = source
                latency = row.get("latency_ms", "")
                try:
                    latency_ms = float(latency) if latency else None
                except ValueError as error:
                    raise ValueError(f"{path}:{line_number} has an invalid latency_ms") from error
                samples.append(Sample(region, method, row.get("status", ""), operation_id, latency_ms))
    if not samples:
        raise ValueError(f"no benchmark samples found for object {object_id}")
    return samples


def verify_benchmark(
    invoke: Callable[[str, bytes], bytes],
    samples: list[Sample],
    object_id: int,
    sample_paths: Iterable[Path],
    batch_size: int,
    delayed_threshold_ms: float,
) -> dict[str, Any]:
    writes = [sample for sample in samples if sample.method == "write"]
    presence: dict[str, bool] = {}
    operation_ids = [sample.operation_id for sample in writes]
    for offset in range(0, len(operation_ids), batch_size):
        batch = operation_ids[offset : offset + batch_size]
        response = _json_response(
            invoke("contains", json.dumps({"operation_ids": batch}, separators=(",", ":")).encode()),
            "contains",
        )
        if response.get("version") != BENCHMARK_VERSION:
            raise ValueError("contains response has an unsupported version")
        returned_ids = response.get("operation_ids")
        returned_presence = response.get("present")
        if returned_ids != batch or not isinstance(returned_presence, list) or len(returned_presence) != len(batch):
            raise ValueError("contains response does not match its request")
        if not all(isinstance(value, bool) for value in returned_presence):
            raise ValueError("contains response has invalid membership values")
        presence.update(zip(batch, returned_presence))

    audit = _json_response(invoke("audit", b""), "audit")
    successful = [sample for sample in writes if sample.status == "OK"]
    unsuccessful = [sample for sample in writes if sample.status != "OK"]
    missing_successful = [sample.operation_id for sample in successful if not presence[sample.operation_id]]
    present_unsuccessful = [sample.operation_id for sample in unsuccessful if presence[sample.operation_id]]
    absent_unsuccessful = [sample.operation_id for sample in unsuccessful if not presence[sample.operation_id]]
    present_count = sum(presence.values())

    failures: list[str] = []
    if audit.get("version") != BENCHMARK_VERSION or audit.get("configured") is not True:
        failures.append("audit response does not describe a configured benchmark-v2 object")
    if audit.get("state_valid") is not True:
        failures.append("benchmark state audit failed")
    if audit.get("operation_count") != audit.get("actual_operation_count"):
        failures.append("recorded and reconstructed audit operation counts differ")
    if audit.get("operation_digest") != audit.get("actual_operation_digest"):
        failures.append("recorded and reconstructed audit operation digests differ")
    if missing_successful:
        failures.append(f"{len(missing_successful)} acknowledged write(s) are absent")
    if audit.get("actual_operation_count") != present_count:
        failures.append(
            "audited operation count differs from writes present among the supplied samples "
            f"({audit.get('actual_operation_count')} != {present_count})"
        )

    return {
        "schema_version": 1,
        "passed": not failures,
        "failures": failures,
        "target": {"object_kind": "benchmark", "object_id": object_id},
        "sample_files": [str(path) for path in sample_paths],
        "outcomes": _outcome_summary(samples, delayed_threshold_ms),
        "writes": {
            "observed": len(writes),
            "successful": len(successful),
            "non_successful": len(unsuccessful),
            "present": present_count,
            "missing_successful_count": len(missing_successful),
            "missing_successful_operation_ids": missing_successful,
            "ambiguous_present_non_successful_count": len(present_unsuccessful),
            "ambiguous_present_non_successful_operation_ids": present_unsuccessful,
            "absent_non_successful_count": len(absent_unsuccessful),
        },
        "audit": audit,
    }


def _outcome_summary(samples: list[Sample], delayed_threshold_ms: float) -> dict[str, Any]:
    def summarize(values: list[Sample]) -> dict[str, Any]:
        statuses = Counter(sample.status for sample in values)
        rejected = sum(statuses.get(status, 0) for status in REJECTED_STATUSES)
        return {
            "requests": len(values),
            "successful": statuses.get("OK", 0),
            "rejected": rejected,
            "timed_out": statuses.get("DEADLINE_EXCEEDED", 0),
            "dropped": statuses.get("DROPPED_MAX_IN_FLIGHT", 0),
            "transport_or_unknown_failed": sum(
                count for status, count in statuses.items()
                if status not in REJECTED_STATUSES | {"OK", "DEADLINE_EXCEEDED", "DROPPED_MAX_IN_FLIGHT"}
            ),
            "delayed_successful": sum(
                sample.status == "OK"
                and sample.latency_ms is not None
                and sample.latency_ms > delayed_threshold_ms
                for sample in values
            ),
            "status_counts": dict(sorted(statuses.items())),
        }

    regions = sorted({sample.region for sample in samples})
    return {
        "delayed_threshold_ms": delayed_threshold_ms,
        "total": summarize(samples),
        "by_region": {
            region: summarize([sample for sample in samples if sample.region == region])
            for region in regions
        },
    }


def _sample_region(path: Path) -> str:
    metadata_path = path.with_name("metadata.json")
    if metadata_path.exists():
        try:
            metadata = json.loads(metadata_path.read_text(encoding="utf-8"))
        except json.JSONDecodeError as error:
            raise ValueError(f"{metadata_path} is not valid JSON") from error
        region = metadata.get("region")
        if isinstance(region, str) and region:
            return region
        raise ValueError(f"{metadata_path} has no valid region")
    return path.parent.parent.name


def _json_response(payload: bytes, method: str) -> dict[str, Any]:
    try:
        response = json.loads(payload)
    except (UnicodeDecodeError, json.JSONDecodeError) as error:
        raise ValueError(f"{method} response is not valid JSON") from error
    if not isinstance(response, dict):
        raise ValueError(f"{method} response must be a JSON object")
    return response


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--target", required=True, help="Regional gateway host:port")
    parser.add_argument("--object-id", required=True, type=int)
    parser.add_argument("--placement-hint", default="eu")
    parser.add_argument("--samples", nargs="+", required=True, type=Path)
    parser.add_argument("--output", type=Path, help="Write the JSON report to this path")
    parser.add_argument("--batch-size", type=int, default=500)
    parser.add_argument("--timeout-seconds", type=float, default=120)
    parser.add_argument("--delayed-threshold-ms", type=float, default=250)
    args = parser.parse_args()
    if args.object_id < 0:
        parser.error("object-id must be non-negative")
    if args.batch_size <= 0 or args.timeout_seconds <= 0 or args.delayed_threshold_ms < 0:
        parser.error("batch-size and timeout must be positive; delayed threshold must be non-negative")

    try:
        import grpc
        import node_pb2
        import node_pb2_grpc

        samples = load_samples(args.samples, args.object_id)
        channel = grpc.insecure_channel(args.target)
        stub = node_pb2_grpc.NodeServiceStub(channel)

        def invoke(method: str, payload: bytes) -> bytes:
            response = stub.Invoke(
                node_pb2.InvokeRequest(
                    object_kind="benchmark",
                    object_id=args.object_id,
                    method=method,
                    payload=payload,
                    placement_hint_cluster_id=args.placement_hint,
                    request_id=secrets.token_bytes(16),
                ),
                timeout=args.timeout_seconds,
            )
            return response.payload

        try:
            report = verify_benchmark(
                invoke,
                samples,
                args.object_id,
                args.samples,
                args.batch_size,
                args.delayed_threshold_ms,
            )
        finally:
            channel.close()
    except (OSError, ValueError, grpc.RpcError) as error:
        print(f"benchmark audit failed: {error}", file=sys.stderr)
        return 2

    encoded = json.dumps(report, indent=2, sort_keys=True) + "\n"
    if args.output:
        args.output.parent.mkdir(parents=True, exist_ok=True)
        args.output.write_text(encoded, encoding="utf-8")
    print(encoded, end="")
    return 0 if report["passed"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
