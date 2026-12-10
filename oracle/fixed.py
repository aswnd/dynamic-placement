import argparse
import json
from pathlib import Path

import yaml

from oracle.model import Oracle, load_measurements, load_scenario

ROOT = Path(__file__).resolve().parents[1]


def fixed_plan(scenario_path: Path) -> tuple[dict, dict]:
    scenario = load_scenario(scenario_path)
    measurements = load_measurements(ROOT / "oracle/measurements.yaml")
    definition = yaml.safe_load(scenario_path.read_text(encoding="utf-8"))
    placements = []
    for workload, entry in zip(
        scenario.workloads, definition["workloads"], strict=True
    ):
        # The load generator uses these very arrivals; counting them avoids
        # approximating a linear rate curve with ten-second samples.
        arrivals = {
            origin: sum(1 for _ in schedule.arrivals(scenario.duration))
            for origin, schedule in workload.rates.items()
        }
        costs = {
            cluster: sum(
                count * Oracle.latency_cost(measurements.rtt_ms[origin][cluster])
                for origin, count in arrivals.items()
            )
            for cluster in measurements.clusters
        }
        # Retain the scenario's original placement on a tie.
        initial = workload.target.placement_hint
        cluster = min(
            costs, key=lambda candidate: (costs[candidate], candidate != initial)
        )
        entry["object"]["placement_hint"] = cluster
        placements.append(
            {
                "workload": workload.name,
                "object_kind": workload.target.kind,
                "object_id": workload.target.object_id,
                "initial_cluster": cluster,
                "modeled_cost_units": costs[cluster],
                "cluster_costs": costs,
                "moves": [],
            }
        )
    return definition, {
        "schema_version": 1,
        "scenario": scenario.name,
        "objective": "cumulative_request_latency",
        "cost_unit": "request_seconds",
        "placement": "best_fixed_cluster_per_object",
        "paths": placements,
    }


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("scenario", type=Path)
    parser.add_argument("--output-scenario", type=Path, required=True)
    parser.add_argument("--output-plan", type=Path, required=True)
    args = parser.parse_args()
    definition, plan = fixed_plan(args.scenario)
    for path in (args.output_scenario, args.output_plan):
        path.parent.mkdir(parents=True, exist_ok=True)
    args.output_scenario.write_text(yaml.safe_dump(definition, sort_keys=False))
    args.output_plan.write_text(json.dumps(plan, indent=2) + "\n")


if __name__ == "__main__":
    main()
