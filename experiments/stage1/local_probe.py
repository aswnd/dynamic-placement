#!/usr/bin/env python3
from __future__ import annotations

import argparse
import csv
import json
import time
from pathlib import Path

import grpc
import node_pb2
import node_pb2_grpc
from benchmark import (
    configure_payload,
    validate_configuration_response,
    validate_read_response,
    validate_write_response,
    write_payload,
)

FIELDS = ["workload", "object_kind", "object_id", "method", "request_id", "operation_id",
          "scheduled_at_s", "started_at_s", "completed_at_s", "start_delay_ms", "latency_ms",
          "status", "response_bytes", "state_sequence", "state_digest", "operation_sequence",
          "previous_state_digest", "operation_state_digest"]


def main() -> int:
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--target", required=True)
    p.add_argument("--object-id", required=True, type=int)
    p.add_argument("--method", required=True, choices=("configure", "write", "read"))
    p.add_argument("--request-id", required=True, help="32 lowercase hexadecimal characters")
    p.add_argument("--operation-id", default="", help="required for writes")
    p.add_argument("--samples", required=True, type=Path)
    p.add_argument("--timeout", type=float, default=30)
    p.add_argument("--initial-state-bytes", type=int, default=16 * 1024 * 1024)
    p.add_argument("--mutation-bytes", type=int, default=4096)
    a = p.parse_args()
    try:
        request_id = bytes.fromhex(a.request_id)
        if len(request_id) != 16 or a.request_id != a.request_id.lower():
            raise ValueError
        operation_id = bytes.fromhex(a.operation_id) if a.operation_id else b""
        if a.method == "write" and len(operation_id) != 16:
            raise ValueError
    except ValueError:
        p.error("request-id, and operation-id for writes, must be 32 lowercase hexadecimal characters")
    payload = (configure_payload(a.initial_state_bytes) if a.method == "configure" else
               write_payload(operation_id, a.mutation_bytes) if a.method == "write" else b"")
    started = time.time()
    status, response, evidence = "UNKNOWN", b"", None
    channel = grpc.insecure_channel(a.target)
    try:
        response = node_pb2_grpc.NodeServiceStub(channel).Invoke(node_pb2.InvokeRequest(
            object_kind="benchmark", object_id=a.object_id, method=a.method, payload=payload,
            placement_hint_cluster_id="eu", request_id=request_id), timeout=a.timeout).payload
        evidence = (validate_configuration_response(response, a.initial_state_bytes)
                    if a.method == "configure" else validate_write_response(response, operation_id)
                    if a.method == "write" else validate_read_response(response))
        status = "OK"
    except grpc.RpcError as error:
        status = error.code().name
    except ValueError:
        status = "INVALID_RESPONSE"
    finally:
        channel.close()
    completed = time.time()
    a.samples.parent.mkdir(parents=True, exist_ok=True)
    new = not a.samples.exists()
    with a.samples.open("a", encoding="utf-8", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=FIELDS)
        if new:
            writer.writeheader()
        writer.writerow({"workload": "local-correctness", "object_kind": "benchmark",
                         "object_id": a.object_id, "method": a.method, "request_id": a.request_id,
                         "operation_id": a.operation_id, "scheduled_at_s": f"{started:.6f}",
                         "started_at_s": f"{started:.6f}", "completed_at_s": f"{completed:.6f}",
                         "start_delay_ms": "0.000", "latency_ms": f"{(completed-started)*1000:.3f}",
                         "status": status, "response_bytes": len(response),
                         "state_sequence": evidence.state_sequence if evidence else "",
                         "state_digest": evidence.state_digest if evidence else "",
                         "operation_sequence": evidence.operation_sequence if evidence and evidence.operation_sequence else "",
                         "previous_state_digest": evidence.previous_state_digest if evidence else "",
                         "operation_state_digest": evidence.operation_state_digest if evidence else ""})
    print(json.dumps({"status": status, "request_id": a.request_id,
                      "state_sequence": evidence.state_sequence if evidence else None}))
    return 0 if status == "OK" else 1


if __name__ == "__main__":
    raise SystemExit(main())
