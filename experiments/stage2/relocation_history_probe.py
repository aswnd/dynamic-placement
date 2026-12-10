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
    parser.add_argument("--source", default="node-eu-2")
    parser.add_argument("--target", default="node-us-1")
    parser.add_argument("--finished-marker", default="relocation-finished")
    parser.add_argument("--workload", default="relocation-history")
    parser.add_argument("--during-target-only", action="store_true")
    args = parser.parse_args()
    targets = (args.source, args.target)
    channels = [grpc.insecure_channel(target + ":9090") for target in targets]
    stubs = [node_pb2_grpc.NodeServiceStub(channel) for channel in channels]

    def invoke(method: str, target: int, phase: str) -> dict:
        request_id = secrets.token_bytes(16)
        operation_id = secrets.token_bytes(16) if method == "write" else None
        start = time.monotonic_ns()
        evidence = None
        status = "UNKNOWN"
        try:
            response = stubs[target].Invoke(node_pb2.InvokeRequest(
                object_kind="benchmark", object_id=args.object_id, method=method,
                payload=write_payload(operation_id, 4096) if operation_id else b"",
                request_id=request_id, placement_hint_cluster_id="eu",
            ), timeout=20).payload
            evidence = (validate_write_response(response, operation_id) if operation_id else
                        validate_read_response(response))
            status = "OK"
        except grpc.RpcError as error:
            status = error.code().name
        except ValueError:
            status = "INVALID_RESPONSE"
        end = time.monotonic_ns()
        return {"method": method, "phase": phase, "target": targets[target],
                "request_id": request_id.hex(), "operation_id": operation_id.hex() if operation_id else "",
                "start_ns": start, "end_ns": end, "status": status,
                "state_sequence": evidence.state_sequence if evidence else None,
                "state_digest": evidence.state_digest if evidence else None,
                "operation_sequence": evidence.operation_sequence if evidence else None,
                "previous_digest": evidence.previous_state_digest if evidence else "",
                "operation_digest": evidence.operation_state_digest if evidence else ""}

    history = []
    try:
        history.append(invoke("read", 0, "before"))
        for _ in range(2):
            history += [invoke("write", 0, "before"), invoke("read", 0, "before")]
        (args.directory / "client-ready").touch()
        deadline = time.monotonic() + 135
        with ThreadPoolExecutor(max_workers=4) as pool:
            while not (args.directory / args.finished_marker).exists() and time.monotonic() < deadline:
                futures = [pool.submit(invoke, "write" if n % 2 else "read",
                                       1 if args.during_target_only else n // 2, "during")
                           for n in range(4)]
                history.extend(future.result() for future in futures)
                time.sleep(0.15)
        for _ in range(2):
            history += [invoke("read", 1, "after"), invoke("write", 1, "after")]
        history.append(invoke("read", 1, "after"))
    finally:
        for channel in channels:
            channel.close()
        (args.directory / "history.jsonl").write_text(
            "".join(json.dumps(row) + "\n" for row in history), encoding="utf-8")
        with (args.directory / "samples.csv").open("a", newline="", encoding="utf-8") as output:
            writer = csv.writer(output)
            for row in history:
                writer.writerow([args.workload, "benchmark", args.object_id, row["method"],
                                 row["request_id"], row["operation_id"], "", "", "", "",
                                 (row["end_ns"] - row["start_ns"]) / 1e6, row["status"], "",
                                 row["state_sequence"] if row["state_sequence"] is not None else "",
                                 row["state_digest"] or "", row["operation_sequence"] or "",
                                 row["previous_digest"], row["operation_digest"]])
    print(f"Recorded {len(history)} requests; {sum(row['status'] == 'OK' for row in history)} successful")


if __name__ == "__main__":
    main()
