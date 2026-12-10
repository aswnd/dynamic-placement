#!/usr/bin/env python3
from __future__ import annotations

import argparse
import csv
import statistics
import sys
from collections import defaultdict
from pathlib import Path
from typing import Any, Iterable

from helpers import json_records, nearest_rank


FIELDS = (
    "time",
    "operation_id",
    "recommendation_id",
    "mode",
    "object_kind",
    "object_id",
    "source_runtime_id",
    "source_cluster_id",
    "source_epoch",
    "requested_target_cluster_id",
    "target_runtime_id",
    "target_cluster_id",
    "target_epoch",
    "committed_target_runtime_id",
    "committed_target_cluster_id",
    "committed_target_epoch",
    "activated_epoch",
    "session_id",
    "stage",
    "outcome",
    "duration_ms",
    "error",
    "final_sequence",
    "garage_through",
    "applied_through",
    "checkpoint_epoch",
    "checkpoint_sequence",
    "shared_loader",
    "succeeded",
    "attempts",
    "frame_count",
    "first_sequence",
    "last_sequence",
    "encoded_bytes",
    "input_queue_depth",
    "output_queue_depth",
    "upload_queue_depth",
    "persisted_through",
    "admission_closed_at_start",
    "admission_closed_at_end",
)


def parse_records(paths: Iterable[Path]) -> list[dict[str, Any]]:
    records: list[dict[str, Any]] = []
    for record in json_records(paths):
        event = record.get("event")
        if record.get("schema_version") == 1 and record.get("phase") == "end" and event in {
            "relocation_stage",
            "activation_drain",
            "activation_upload",
            "precopy_target_stage",
        }:
            record["duration_ms"] = int(record["duration_ns"]) / 1_000_000
            if event == "activation_drain":
                record.setdefault("mode", "precopy")
                record["stage"] = f"drain.{record['stage']}"
            elif event == "activation_upload":
                record.setdefault("mode", "precopy")
                record["stage"] = f"upload.{record['stage']}"
            elif event == "precopy_target_stage":
                record.setdefault("mode", "precopy")
                record["stage"] = f"target.{record['stage']}"
            records.append(record)
    return records


def write_csv(records: list[dict[str, Any]], destination) -> None:
    writer = csv.DictWriter(destination, fieldnames=FIELDS, extrasaction="ignore")
    writer.writeheader()
    for record in records:
        writer.writerow({field: record.get(field, "") for field in FIELDS})


def summarize(records: list[dict[str, Any]]) -> list[dict[str, Any]]:
    groups: dict[tuple[str, str], list[dict[str, Any]]] = defaultdict(list)
    for record in records:
        groups[(str(record.get("mode", "")), str(record["stage"]))].append(record)

    summary: list[dict[str, Any]] = []
    for (mode, stage), values in sorted(groups.items()):
        durations = sorted(float(value["duration_ms"]) for value in values)
        summary.append(
            {
                "mode": mode,
                "stage": stage,
                "count": len(values),
                "errors": sum(value.get("outcome") != "ok" for value in values),
                "median_ms": statistics.median(durations),
                "p95_ms": nearest_rank(durations, 0.95),
                "max_ms": durations[-1],
            }
        )
    return summary


def print_summary(records: list[dict[str, Any]]) -> None:
    summary = summarize(records)
    if not summary:
        print("No completed relocation stages found.", file=sys.stderr)
        return
    writer = csv.DictWriter(
        sys.stdout,
        fieldnames=("mode", "stage", "count", "errors", "median_ms", "p95_ms", "max_ms"),
    )
    writer.writeheader()
    for row in summary:
        writer.writerow(row)


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("logs", nargs="+", type=Path, help="JSONL node log files")
    parser.add_argument("--csv", type=Path, help="write one row per completed stage")
    args = parser.parse_args()

    try:
        records = parse_records(args.logs)
    except (OSError, ValueError, KeyError, TypeError) as error:
        parser.error(str(error))
    if args.csv is not None:
        args.csv.parent.mkdir(parents=True, exist_ok=True)
        with args.csv.open("w", encoding="utf-8", newline="") as handle:
            write_csv(records, handle)
    print_summary(records)
    return 0 if records else 1


if __name__ == "__main__":
    raise SystemExit(main())
