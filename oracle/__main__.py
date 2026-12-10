from __future__ import annotations

import argparse
import csv
import json
from dataclasses import asdict
from pathlib import Path

from oracle.model import (
    Oracle,
    load_measurements,
    load_scenario,
    measured_steps,
    scenario_steps,
)

ROOT = Path(__file__).resolve().parents[1]


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Optimize a Stage 3 scenario's placement path offline."
    )
    parser.add_argument("scenario", type=Path, help="Stage 3 scenario YAML")
    parser.add_argument(
        "--measurements",
        type=Path,
        default=ROOT / "oracle" / "measurements.yaml",
        help="RTT matrix",
    )
    parser.add_argument("--step-seconds", type=float, default=10.0)
    parser.add_argument(
        "--oracle-resolution-seconds",
        type=float,
        default=0.02,
        help="candidate relocation-start spacing for the future-knowing oracle",
    )
    parser.add_argument("--rpc-timeout-seconds", type=float, default=30.0)
    parser.add_argument(
        "--run-directory",
        type=Path,
        help="use offered requests from a completed Stage 3 run instead of YAML rates",
    )
    parser.add_argument(
        "--workload", help="workload name; required only to disambiguate"
    )
    parser.add_argument("--output-directory", type=Path)
    return parser.parse_args()


def main() -> None:
    args = parse_args()
    scenario = load_scenario(args.scenario)
    workloads = [
        workload
        for workload in scenario.workloads
        if args.workload is None or workload.name == args.workload
    ]
    if len(workloads) != 1:
        names = ", ".join(workload.name for workload in scenario.workloads)
        raise SystemExit(
            f"select exactly one workload with --workload; available: {names}"
        )
    workload = workloads[0]
    if args.run_directory:
        steps = measured_steps(
            args.run_directory,
            workload,
            scenario.duration,
            args.step_seconds,
        )
    else:
        steps = scenario_steps(workload, scenario.duration, args.step_seconds)
    measurements = load_measurements(args.measurements)
    oracle = Oracle(
        measurements,
        workload,
        steps,
        args.step_seconds,
        args.oracle_resolution_seconds,
        args.rpc_timeout_seconds,
    )
    result = oracle.solve()
    print("access_cost_units,movement_cost_units,total_cost_units,moves")
    print(
        f"{result.access_cost:.3f},{result.movement_cost:.3f},"
        f"{result.total_cost:.3f},{result.moves}"
    )

    if args.output_directory:
        write_results(
            args.output_directory,
            scenario.name,
            workload.name,
            args,
            result,
        )


def write_results(
    directory: Path,
    scenario_name: str,
    workload_name: str,
    args: argparse.Namespace,
    result,
) -> None:
    directory.mkdir(parents=True, exist_ok=True)
    metadata = {
        "schema_version": 1,
        "scenario": scenario_name,
        "workload": workload_name,
        "scenario_file": str(args.scenario),
        "measurements_file": str(args.measurements),
        "run_directory": str(args.run_directory) if args.run_directory else None,
        "step_seconds": args.step_seconds,
        "oracle_resolution_seconds": args.oracle_resolution_seconds,
        "rpc_timeout_seconds": args.rpc_timeout_seconds,
        "objective": "cumulative_request_latency",
        "cost_unit": "request_seconds",
        "result": {
            "access_cost_units": result.access_cost,
            "movement_cost_units": result.movement_cost,
            "total_cost_units": result.total_cost,
            "moves": result.moves,
        },
    }
    (directory / "summary.json").write_text(
        json.dumps(metadata, indent=2) + "\n", encoding="utf-8"
    )
    with (directory / "paths.csv").open("w", newline="", encoding="utf-8") as handle:
        fieldnames = [
            "time_seconds",
            "cluster",
            "moved",
            "access_cost_units",
            "movement_cost_units",
            "preparation_seconds",
            "downtime_seconds",
        ]
        writer = csv.DictWriter(handle, fieldnames=fieldnames)
        writer.writeheader()
        for step in result.path:
            row = asdict(step)
            row["access_cost_units"] = row.pop("access_cost")
            row["movement_cost_units"] = row.pop("movement_cost")
            writer.writerow(row)


if __name__ == "__main__":
    main()
