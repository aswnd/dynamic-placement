#!/usr/bin/env python3
from __future__ import annotations

import argparse
import csv
import sys
from collections.abc import Iterable
from pathlib import Path
from typing import Any

from helpers import json_records

FIELDS = (
    "recommendation_id",
    "policy",
    "object_kind",
    "object_id",
    "object_epoch",
    "current_cluster_id",
    "candidate_cluster_id",
    "decision_time",
    "action_time",
    "action_decision",
    "action_reason",
    "operation_id",
    "status",
    "estimated_total_seconds",
    "observed_total_seconds",
    "total_error_seconds",
    "total_relative_error",
    "estimated_downtime_seconds",
    "observed_downtime_seconds",
    "downtime_error_seconds",
    "downtime_relative_error",
    "total_outcome",
    "downtime_outcome",
)


def _put_unique(
    values: dict[str, dict[str, Any]], key: str, record: dict[str, Any], kind: str
) -> None:
    if key in values:
        raise ValueError(f"duplicate {kind} for recommendation_id {key}")
    values[key] = record


def _seconds(stage: dict[str, Any] | None) -> float | str:
    if stage is None:
        return ""
    return int(stage["duration_ns"]) / 1_000_000_000


def _error(observed: float | str, estimated: float) -> float | str:
    return observed - estimated if isinstance(observed, float) else ""


def _relative(error: float | str, estimated: float) -> float | str:
    return error / estimated if isinstance(error, float) and estimated > 0 else ""


def compare_records(paths: Iterable[Path]) -> list[dict[str, Any]]:
    decisions: dict[str, dict[str, Any]] = {}
    actions: dict[str, dict[str, Any]] = {}
    stages: dict[str, dict[str, dict[str, Any]]] = {}

    for record in json_records(paths):
        if record.get("schema_version") != 1:
            continue
        event = record.get("event")
        recommendation_id = str(record.get("recommendation_id", ""))
        if event == "policy_decision" and record.get("decision") == "relocate":
            if not recommendation_id:
                raise ValueError("relocating policy_decision has no recommendation_id")
            _put_unique(
                decisions, recommendation_id, record, "relocating policy_decision"
            )
        elif event == "policy_action" and recommendation_id:
            _put_unique(actions, recommendation_id, record, "policy_action")
        elif (
            event == "relocation_stage"
            and record.get("phase") == "end"
            and record.get("stage") in {"total", "downtime"}
            and recommendation_id
        ):
            operation_id = str(record.get("operation_id", ""))
            if not operation_id:
                raise ValueError(
                    f"relocation stage for recommendation_id {recommendation_id} has no operation_id"
                )
            recommendation_stages = stages.setdefault(recommendation_id, {})
            existing_operation = next(
                (
                    str(value["operation_id"])
                    for value in recommendation_stages.values()
                ),
                operation_id,
            )
            if existing_operation != operation_id:
                raise ValueError(
                    f"multiple relocation operations for recommendation_id {recommendation_id}"
                )
            stage = str(record["stage"])
            if stage in recommendation_stages:
                raise ValueError(
                    f"duplicate {stage} stage for recommendation_id {recommendation_id}"
                )
            recommendation_stages[stage] = record

    comparisons: list[dict[str, Any]] = []
    for recommendation_id, decision in sorted(
        decisions.items(), key=lambda item: str(item[1].get("time", ""))
    ):
        action = actions.get(recommendation_id)
        observed = stages.get(recommendation_id, {})
        total = observed.get("total")
        downtime = observed.get("downtime")
        estimated_total = float(decision["estimated_relocation_total_seconds"])
        estimated_downtime = float(decision["estimated_relocation_downtime_seconds"])
        observed_total = _seconds(total)
        observed_downtime = _seconds(downtime)
        total_error = _error(observed_total, estimated_total)
        downtime_error = _error(observed_downtime, estimated_downtime)

        if action is None:
            status = "action_missing"
        elif action.get("decision") != "execute":
            status = "action_skipped"
        elif not observed:
            status = "relocation_missing"
        elif total is None or downtime is None:
            status = "relocation_incomplete"
        elif total.get("outcome") != "ok" or downtime.get("outcome") != "ok":
            status = "relocation_error"
        else:
            status = "complete"

        operation = total or downtime or {}
        comparisons.append(
            {
                "recommendation_id": recommendation_id,
                "policy": decision.get("policy", ""),
                "object_kind": decision.get("object_kind", ""),
                "object_id": decision.get("object_id", ""),
                "object_epoch": decision.get("object_epoch", ""),
                "current_cluster_id": decision.get("current_cluster_id", ""),
                "candidate_cluster_id": decision.get("candidate_cluster_id", ""),
                "decision_time": decision.get("time", ""),
                "action_time": action.get("time", "") if action else "",
                "action_decision": action.get("decision", "") if action else "",
                "action_reason": action.get("reason", "") if action else "",
                "operation_id": operation.get("operation_id", ""),
                "status": status,
                "estimated_total_seconds": estimated_total,
                "observed_total_seconds": observed_total,
                "total_error_seconds": total_error,
                "total_relative_error": _relative(total_error, estimated_total),
                "estimated_downtime_seconds": estimated_downtime,
                "observed_downtime_seconds": observed_downtime,
                "downtime_error_seconds": downtime_error,
                "downtime_relative_error": _relative(
                    downtime_error, estimated_downtime
                ),
                "total_outcome": total.get("outcome", "") if total else "",
                "downtime_outcome": downtime.get("outcome", "") if downtime else "",
            }
        )
    return comparisons


def write_csv(records: list[dict[str, Any]], destination) -> None:
    writer = csv.DictWriter(destination, fieldnames=FIELDS, extrasaction="ignore")
    writer.writeheader()
    writer.writerows(records)


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("logs", nargs="+", type=Path, help="JSONL node log files")
    parser.add_argument(
        "--csv",
        required=True,
        type=Path,
        help="write one row per relocation recommendation",
    )
    args = parser.parse_args()
    try:
        records = compare_records(args.logs)
    except (OSError, ValueError, KeyError, TypeError) as error:
        parser.error(str(error))
    args.csv.parent.mkdir(parents=True, exist_ok=True)
    with args.csv.open("w", encoding="utf-8", newline="") as handle:
        write_csv(records, handle)
    counts: dict[str, int] = {}
    for record in records:
        status = str(record["status"])
        counts[status] = counts.get(status, 0) + 1
    print(
        ", ".join(f"{status}={count}" for status, count in sorted(counts.items())),
        file=sys.stderr,
    )
    return 0 if records else 1


if __name__ == "__main__":
    raise SystemExit(main())
