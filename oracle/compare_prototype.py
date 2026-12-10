from __future__ import annotations

import argparse
import csv
import json
import math
from datetime import datetime
from pathlib import Path
from typing import Any

from oracle.model import (
    Move,
    Oracle,
    load_measurements,
    load_scenario,
    measured_steps,
)

ROOT = Path(__file__).resolve().parents[1]


def records(paths: list[Path]):
    for path in paths:
        with path.open(encoding="utf-8") as handle:
            for line in handle:
                start = line.find("{")
                if start < 0:
                    continue
                try:
                    yield json.loads(line[start:])
                except json.JSONDecodeError:
                    continue


def realized_moves(run_directory: Path, object_id: int, origin: datetime) -> list[Move]:
    starts: dict[str, dict[str, Any]] = {}
    completed: set[str] = set()
    for record in records(sorted((run_directory / "node-logs").glob("*.jsonl"))):
        if record.get("event") != "relocation_stage":
            continue
        if int(record.get("object_id", -1)) != object_id:
            continue
        operation_id = str(record.get("operation_id", ""))
        if record.get("stage") == "total" and record.get("phase") == "start":
            starts[operation_id] = record
        elif (
            record.get("stage") == "total"
            and record.get("phase") == "end"
            and record.get("outcome") == "ok"
        ):
            completed.add(operation_id)
    moves = []
    for operation_id in completed:
        record = starts[operation_id]
        offset = (datetime.fromisoformat(record["time"]) - origin).total_seconds()
        moves.append(
            Move(
                offset,
                str(record["source_cluster_id"]),
                str(record["requested_target_cluster_id"]),
            )
        )
    return sorted(moves, key=lambda move: move.time_seconds)


def request_latencies(run_directory: Path, workload_name: str) -> list[float]:
    values: list[float] = []
    for path in sorted((run_directory / "loadgen").glob("*/samples.csv")):
        with path.open(newline="", encoding="utf-8") as handle:
            values.extend(
                float(row["latency_ms"])
                for row in csv.DictReader(handle)
                if row.get("workload") == workload_name
                and row.get("status") == "OK"
                and row.get("latency_ms")
            )
    return sorted(values)


def percentile(values: list[float], probability: float) -> float:
    position = probability * (len(values) - 1)
    lower = math.floor(position)
    upper = math.ceil(position)
    if lower == upper:
        return values[lower]
    fraction = position - lower
    return values[lower] * (1 - fraction) + values[upper] * fraction


def compare_run(
    run_directory: Path,
    measurements_path: Path,
    oracle_resolution: float,
    timeout_seconds: float = 30.0,
) -> list[dict[str, Any]]:
    manifest = json.loads((run_directory / "manifest.json").read_text(encoding="utf-8"))
    if manifest.get("status") != "complete":
        raise ValueError(f"run is not complete: {run_directory}")
    scenario = load_scenario(run_directory / "scenario.yaml")
    measurements = load_measurements(measurements_path)
    origin = datetime.fromisoformat(manifest["start_at"])
    effective_ids = {int(value) for value in manifest["effective_object_ids"]}
    object_id_offset = int(manifest["object_id_offset"])
    rows: list[dict[str, Any]] = []
    for workload in scenario.workloads:
        effective_id = workload.target.object_id + object_id_offset
        if effective_id not in effective_ids:
            continue
        steps = measured_steps(run_directory, workload, scenario.duration, 10)
        oracle = Oracle(
            measurements,
            workload,
            steps,
            10,
            oracle_resolution,
            timeout_seconds,
        )
        all_moves = realized_moves(run_directory, effective_id, origin)
        initial_cluster = workload.target.placement_hint
        for move in (move for move in all_moves if move.time_seconds < 0):
            if move.source != initial_cluster:
                raise ValueError("pre-run relocations do not form a valid cluster path")
            initial_cluster = move.destination
        # Compare paths from the same placement at the start of the trace.
        optimum = oracle.solve(initial_cluster)
        moves = [move for move in all_moves if move.time_seconds >= 0]
        policy = oracle.evaluate_moves(moves, initial_cluster)
        latencies = request_latencies(run_directory, workload.name)
        rows.append(
            {
                "run_id": manifest["run_id"],
                "run": manifest["run"],
                "repetition": manifest.get("repetition", 1),
                "scenario": scenario.name,
                "workload": workload.name,
                "policy": manifest["placement_policy"],
                "policy_moves": policy.moves,
                "oracle_moves": optimum.moves,
                "policy_cost": policy.total_cost,
                "oracle_cost": optimum.total_cost,
                "additive_regret": policy.total_cost - optimum.total_cost,
                "cost_ratio": policy.total_cost / optimum.total_cost,
                "policy_access_cost": policy.access_cost,
                "oracle_access_cost": optimum.access_cost,
                "policy_movement_cost": policy.movement_cost,
                "oracle_movement_cost": optimum.movement_cost,
                "policy_move_times_seconds": ";".join(
                    f"{move.time_seconds:.3f}" for move in all_moves
                ),
                "oracle_move_times_seconds": ";".join(
                    f"{step.time_seconds:.3f}" for step in optimum.path if step.moved
                ),
                "requests": len(latencies),
                "latency_mean_ms": sum(latencies) / len(latencies),
                "latency_p50_ms": percentile(latencies, 0.50),
                "latency_p95_ms": percentile(latencies, 0.95),
                "latency_p99_ms": percentile(latencies, 0.99),
            }
        )
    return rows


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Compare realized Stage 3 policy paths with the fixed-timing oracle."
    )
    parser.add_argument("runs", nargs="+", type=Path)
    parser.add_argument(
        "--measurements",
        type=Path,
        default=ROOT / "oracle" / "measurements.yaml",
    )
    parser.add_argument("--oracle-resolution-seconds", type=float, default=0.02)
    parser.add_argument("--rpc-timeout-seconds", type=float, default=30.0)
    parser.add_argument("--output", required=True, type=Path)
    args = parser.parse_args()

    rows = [
        row
        for run_directory in args.runs
        for row in compare_run(
            run_directory,
            args.measurements,
            args.oracle_resolution_seconds,
            args.rpc_timeout_seconds,
        )
    ]
    args.output.parent.mkdir(parents=True, exist_ok=True)
    with args.output.open("w", newline="", encoding="utf-8") as handle:
        writer = csv.DictWriter(handle, fieldnames=rows[0])
        writer.writeheader()
        writer.writerows(rows)
    print(f"wrote {len(rows)} rows to {args.output}")


if __name__ == "__main__":
    main()
