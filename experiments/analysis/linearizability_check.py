#!/usr/bin/env python3
from __future__ import annotations

import argparse
import json
from pathlib import Path


def check_history(history: list[dict]) -> tuple[list[str], list[str]]:
    violations: list[str] = []
    inconclusive: list[str] = []
    if not history or history[0].get("method") != "read" or history[-1].get("method") != "read":
        return [], ["history must begin and end with a successful read"]
    states: dict[int, str] = {}
    writes: dict[int, dict] = {}
    ranked: list[tuple[dict, int]] = []
    seen: set[str] = set()
    for entry in history:
        identifier = entry.get("request_id")
        if not identifier or identifier in seen:
            inconclusive.append("missing or repeated request ID")
        seen.add(identifier)
        if entry.get("status") != "OK":
            inconclusive.append(f"request {identifier}: outcome is {entry.get('status')}")
            continue
        try:
            start, end = int(entry["start_ns"]), int(entry["end_ns"])
            sequence = int(entry["state_sequence"])
            digest = entry["state_digest"]
            if start >= end or sequence < 0 or len(digest) != 64:
                raise ValueError("invalid interval or state")
            bytes.fromhex(digest)
            method = entry["method"]
            if method not in ("read", "write"):
                raise ValueError("unknown method")
        except (KeyError, TypeError, ValueError) as error:
            inconclusive.append(f"request {identifier}: incomplete evidence ({error})")
            continue
        if sequence in states and states[sequence] != digest:
            violations.append(f"sequence {sequence} has divergent digests")
        states[sequence] = digest
        if method == "write":
            if sequence in writes:
                violations.append(f"two writes claim sequence {sequence}")
            writes[sequence] = entry
            if entry.get("operation_sequence") is None or not entry.get("operation_digest") or not entry.get("previous_digest"):
                inconclusive.append(f"write {identifier} has incomplete operation evidence")
            elif entry["operation_sequence"] != sequence or entry["operation_digest"] != digest:
                violations.append(f"write {identifier} has inconsistent operation evidence")
        ranked.append((entry, 2 * sequence + (method == "read")))

    if inconclusive:
        return violations, inconclusive
    baseline = history[0]["state_sequence"]
    terminal = history[-1]["state_sequence"]
    if terminal != baseline + len(writes) or set(writes) != set(range(baseline + 1, terminal + 1)):
        inconclusive.append("write history does not cover every sequence between baseline and final read")
    for entry, _ in ranked:
        if entry["method"] == "read" and not baseline <= entry["state_sequence"] <= terminal:
            violations.append(f"read {entry['request_id']} observed a state outside the closed history")
    for sequence, entry in writes.items():
        if entry.get("previous_digest") != states.get(sequence - 1):
            violations.append(f"write at sequence {sequence} does not extend its predecessor")
    # A write at n precedes every read of n; those reads precede the write at n+1.
    # Reads at the same head commute. Any real-time edge in the opposite direction
    # makes a total order respecting both observed states and call intervals impossible.
    for earlier, earlier_rank in ranked:
        for later, later_rank in ranked:
            if earlier["end_ns"] <= later["start_ns"] and earlier_rank > later_rank:
                violations.append(
                    f"request {later['request_id']} observed an older state than completed request {earlier['request_id']}"
                )
    return violations, inconclusive


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("history", type=Path)
    args = parser.parse_args()
    try:
        history = [json.loads(line) for line in args.history.read_text(encoding="utf-8").splitlines()]
        violations, inconclusive = check_history(history)
    except (OSError, ValueError) as error:
        parser.error(str(error))
    for issue in violations:
        print("VIOLATION:", issue)
    for issue in inconclusive:
        print("INCONCLUSIVE:", issue)
    if violations:
        print(f"FAIL: {len(violations)} violation(s) in {len(history)} operations")
        return 1
    if inconclusive:
        print(f"INCONCLUSIVE: {len(inconclusive)} issue(s) in {len(history)} operations")
        return 2
    print(f"PASS: {len(history)} operations admit a real-time-consistent read/write history")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
