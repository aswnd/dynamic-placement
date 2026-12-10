#!/usr/bin/env python3
import argparse
import csv
import json
import secrets
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

import grpc
import node_pb2
import node_pb2_grpc
from benchmark import validate_read_response, validate_write_response, write_payload


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--object-id", type=int, required=True)
    parser.add_argument("--directory", type=Path, required=True)
    args = parser.parse_args()
    channels = [grpc.insecure_channel(f"node-eu-{n}:9090") for n in (1, 2)]
    stubs = [node_pb2_grpc.NodeServiceStub(channel) for channel in channels]

    def invoke(method: str, node: int) -> dict:
        request_id = secrets.token_bytes(16)
        operation_id = secrets.token_bytes(16) if method == "write" else None
        payload = write_payload(operation_id, 4096) if operation_id else b""
        start = time.monotonic_ns()
        status, evidence = "UNKNOWN", None
        try:
            response = stubs[node].Invoke(node_pb2.InvokeRequest(
                object_kind="benchmark", object_id=args.object_id, method=method,
                payload=payload, request_id=request_id, placement_hint_cluster_id="eu",
            ), timeout=20).payload
            evidence = (validate_write_response(response, operation_id) if operation_id else
                        validate_read_response(response))
            status = "OK"
        except grpc.RpcError as error:
            status = error.code().name
        except ValueError:
            status = "INVALID_RESPONSE"
        end = time.monotonic_ns()
        return {"method": method, "target": f"node-eu-{node + 1}:9090", "request_id": request_id.hex(),
                "operation_id": operation_id.hex() if operation_id else "", "status": status,
                "start_ns": start, "end_ns": end,
                "state_sequence": evidence.state_sequence if evidence else None,
                "state_digest": evidence.state_digest if evidence else None,
                "operation_sequence": evidence.operation_sequence if evidence else None,
                "previous_digest": evidence.previous_state_digest if evidence else "",
                "operation_digest": evidence.operation_state_digest if evidence else ""}

    try:
        history = [invoke("read", 0)]
        for round_number in range(8):
            # A sequential barrier on either side of each overlapping burst.
            history.append(invoke("write", round_number % 2))
            history.append(invoke("read", (round_number + 1) % 2))
            with ThreadPoolExecutor(max_workers=8) as pool:
                futures = [pool.submit(invoke, "write" if i % 2 else "read", i % 2) for i in range(8)]
                history.extend(future.result() for future in futures)
            history.append(invoke("read", round_number % 2))
        history.append(invoke("read", 1))
    finally:
        for channel in channels:
            channel.close()
    (args.directory / "history.jsonl").write_text(
        "".join(json.dumps(row) + "\n" for row in history), encoding="utf-8")
    with (args.directory / "samples.csv").open("a", newline="", encoding="utf-8") as output:
        writer = csv.writer(output)
        for row in history:
            writer.writerow(["linearizability", "benchmark", args.object_id, row["method"], row["request_id"],
                             row["operation_id"], "", "", "", "", (row["end_ns"]-row["start_ns"])/1e6,
                             row["status"], "", row["state_sequence"] if row["state_sequence"] is not None else "",
                             row["state_digest"] or "", row["operation_sequence"] or "",
                             row["previous_digest"], row["operation_digest"]])
    print(f"Recorded {len(history)} operations ({sum(row['status'] == 'OK' for row in history)} OK)")


if __name__ == "__main__":
    main()
