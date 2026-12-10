#!/usr/bin/env python3
import argparse
import json
from pathlib import Path

from linearizability_check import check_history


def check_failover(history: list[dict], logs: list[dict], audit: dict, object_id: int) -> tuple[list[str], list[str]]:
    violations: list[str] = []
    inconclusive: list[str] = []
    starts = {r.get("request_id"): r for r in logs if r.get("event") == "object_execution"
              and r.get("phase") == "start" and r.get("object_id") == object_id}
    successful = [row for row in history if row["status"] == "OK"]
    rejected = [row for row in history if row["status"] != "OK"]
    if not audit.get("passed"):
        inconclusive.append("final audit did not pass")
    writes = audit.get("writes", {})
    if writes.get("ambiguous_present_non_successful_count"):
        inconclusive.append("a non-OK write is present in the final state")
    if writes.get("absent_non_successful_count") != sum(row["method"] == "write" for row in rejected):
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
        elif row["phase"] in {"before", "after"}:
            expected = "RT-EU-1" if row["phase"] == "before" else "RT-EU-2"
            if execution.get("serving_runtime_id") != expected:
                violations.append(f"{row['phase']} request {row['request_id']} served on wrong owner")
    for phase, owner in (("before", "RT-EU-1"), ("after", "RT-EU-2")):
        for method in ("read", "write"):
            if not any(row["phase"] == phase and row["method"] == method and
                       starts.get(row["request_id"], {}).get("serving_runtime_id") == owner
                       for row in successful):
                inconclusive.append(f"no successful {method} served in {phase} phase on {owner}")
    for owner in ("RT-EU-1", "RT-EU-2"):
        if not any(row["phase"] == "during" and
                   starts.get(row["request_id"], {}).get("serving_runtime_id") == owner
                   for row in successful):
            inconclusive.append(f"no successful call served on {owner} during failover window")
    recovery = [r for r in logs if r.get("object_id") == object_id]
    for event in ("failure_detected", "placement_reassigned"):
        if not any(r.get("event") == event and r.get("failed_runtime_id", r.get("source_runtime_id")) == "RT-EU-1"
                   and r.get("target_runtime_id", "RT-EU-2") == "RT-EU-2" for r in recovery):
            inconclusive.append(f"missing EU-1 to EU-2 {event} evidence")
    if not any(r.get("event") == "activation_ready" and r.get("startup_mode") == "recovery"
               and r.get("outcome") == "ok" and r.get("target_runtime_id") == "RT-EU-2" for r in recovery):
        inconclusive.append("missing successful EU-2 recovery activation")
    if successful:
        failed, missing = check_history(successful)
        violations.extend(failed)
        inconclusive.extend(missing)
    else:
        inconclusive.append("no successful calls")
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
        object_id = json.loads((directory / "manifest.json").read_text())["object_id"]
        violations, inconclusive = check_failover(history, logs, audit, object_id)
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
    print(f"PASS: {len(history)} calls ({sum(r['status'] == 'OK' for r in history)} successful) admit a linearizable history across failover")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
