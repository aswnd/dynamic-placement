import argparse
import json
from pathlib import Path

from oracle.model import (
    RELOCATION_DOWNTIME_SECONDS,
    RELOCATION_TOTAL_SECONDS,
    Oracle,
    load_measurements,
    load_scenario,
    scenario_steps,
)

ROOT = Path(__file__).resolve().parents[1]


def plan(
    scenario_path: Path,
    resolution: float,
    timeout_seconds: float = 30.0,
    preposition: bool = False,
) -> dict:
    scenario = load_scenario(scenario_path)
    measurements = load_measurements(ROOT / "oracle/measurements.yaml")
    paths = []
    for workload in scenario.workloads:
        optimizer = Oracle(
            measurements,
            workload,
            scenario_steps(workload, scenario.duration, 10),
            10,
            resolution,
            timeout_seconds,
        )
        initial = workload.target.placement_hint
        candidates = [initial] + [c for c in measurements.clusters if c != initial] if preposition else [initial]
        choices = [(c, optimizer.solve(initial_cluster=c)) for c in candidates]
        traffic_initial, result = min(choices, key=lambda choice: choice[1].total_cost)
        source = traffic_initial
        moves = []
        for step in result.path:
            if step.moved:
                moves.append(
                    {
                        "time_seconds": step.time_seconds,
                        "source": source,
                        "destination": step.cluster,
                    }
                )
                source = step.cluster
        paths.append(
            {
                "workload": workload.name,
                "object_kind": workload.target.kind,
                "object_id": workload.target.object_id,
                "initial_cluster": workload.target.placement_hint,
                "traffic_initial_cluster": traffic_initial,
                "setup_moves": ([{"source": initial, "destination": traffic_initial}]
                                if traffic_initial != initial else []),
                "modeled_cost_units": result.total_cost,
                "moves": moves,
            }
        )
    return {
        "schema_version": 3 if preposition else 2,
        "setup_policy": "relocate_after_configuration" if preposition else "none",
        "scenario": scenario.name,
        "duration_seconds": scenario.duration,
        "objective": "cumulative_request_latency",
        "cost_unit": "request_seconds",
        "rpc_timeout_seconds": timeout_seconds,
        "latency_cost": "L_ms/1000",
        "relocation_total_seconds": RELOCATION_TOTAL_SECONDS,
        "relocation_downtime_seconds": RELOCATION_DOWNTIME_SECONDS,
        "resolution_seconds": resolution,
        "paths": paths,
    }


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("scenario", type=Path)
    parser.add_argument("--output", required=True, type=Path)
    parser.add_argument("--resolution-seconds", type=float, default=0.02)
    parser.add_argument("--rpc-timeout-seconds", type=float, default=30.0)
    parser.add_argument("--preposition", action="store_true",
                        help="Allow a real relocation after configuration, completed before traffic")
    args = parser.parse_args()
    result = plan(
        args.scenario,
        args.resolution_seconds,
        args.rpc_timeout_seconds,
        args.preposition,
    )
    args.output.parent.mkdir(parents=True, exist_ok=True)
    args.output.write_text(json.dumps(result, indent=2) + "\n", encoding="utf-8")
    print(f"wrote {args.output}")


if __name__ == "__main__":
    main()
