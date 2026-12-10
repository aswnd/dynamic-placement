#!/usr/bin/env python3
import argparse
import json
from pathlib import Path

from linearizability_check import check_history


def check_relocation(history: list[dict], logs: list[dict], audit: dict) -> tuple[list[str], list[str]]:
    violations: list[str] = []
    inconclusive: list[str] = []
    starts = {record.get("request_id"): record for record in logs
              if record.get("event") == "object_execution" and record.get("phase") == "start"}
    successful = [row for row in history if row["status"] == "OK"]
    rejected = [row for row in history if row["status"] != "OK"]
    if not audit.get("passed"):
        inconclusive.append("final audit did not pass")
    if audit.get("writes", {}).get("ambiguous_present_non_successful_count"):
        inconclusive.append("a non-OK write is present in the final state")
    if audit.get("writes", {}).get("absent_non_successful_count") != sum(
        row["method"] == "write" for row in rejected
    ):
        inconclusive.append("not every non-OK write is proven absent by the audit")
    for row in rejected:
        if row["status"] in {"INVALID_RESPONSE", "UNKNOWN", "DEADLINE_EXCEEDED"}:
            inconclusive.append(f"request {row['request_id']} has ambiguous outcome {row['status']}")
        if row["request_id"] in starts:
            inconclusive.append(f"non-OK request {row['request_id']} touched object state")
    for row in successful:
        execution = starts.get(row["request_id"])
        if execution is None:
            inconclusive.append(f"successful request {row['request_id']} lacks execution evidence")
        elif row["phase"] == "before" and execution.get("serving_cluster_id") != "eu":
            violations.append("pre-relocation request did not execute on EU")
        elif row["phase"] == "after" and execution.get("serving_cluster_id") != "us":
            violations.append("post-relocation request did not execute on US")
    for phase, owner in (("before", "eu"), ("after", "us")):
        for method in ("read", "write"):
            if not any(row["phase"] == phase and row["method"] == method and
                       starts.get(row["request_id"], {}).get("serving_cluster_id") == owner
                       for row in successful):
                inconclusive.append(f"no successful {method} served in {phase} phase on {owner}")
    for owner in ("eu", "us"):
        if not any(row["phase"] == "during" and row["status"] == "OK" and
                   starts.get(row["request_id"], {}).get("serving_cluster_id") == owner
                   for row in history):
            inconclusive.append(f"no successful call on {owner} during the handover window")
    if not any(record.get("event") == "relocation_stage" and record.get("stage") == "total" and
               record.get("phase") == "end" and record.get("outcome") == "ok" for record in logs):
        inconclusive.append("no completed relocation stage in node logs")
    if successful:
        # Rejected calls are omitted only after checking execution evidence and
        # final-state membership above. Never infer success from this subset alone.
        failed, missing = check_history(successful)
        violations.extend(failed)
        inconclusive.extend(missing)
    return violations, inconclusive


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("directory", type=Path)
    args = parser.parse_args()
    try:
        directory = args.directory
        history = [json.loads(line) for line in (directory / "history.jsonl").read_text().splitlines()]
        logs = []
        for line in (directory / "compose.jsonl").read_text().splitlines():
            try:
                logs.append(json.loads(line))
            except json.JSONDecodeError:
                continue
        audit = json.loads((directory / "audit.json").read_text())
        violations, inconclusive = check_relocation(history, logs, audit)
    except (OSError, ValueError, KeyError) as error:
        parser.error(str(error))
    for issue in violations:
        print("VIOLATION:", issue)
    for issue in inconclusive:
        print("INCONCLUSIVE:", issue)
    if violations:
        print(f"FAIL: {len(violations)} violation(s)")
        return 1
    if inconclusive:
        print(f"INCONCLUSIVE: {len(inconclusive)} issue(s)")
        return 2
    count = sum(row["status"] == "OK" for row in history)
    print(f"PASS: {len(history)} calls ({count} successful) admit a linearizable history across relocation")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
