import csv
import json
import math
import statistics as stats
from datetime import datetime
from pathlib import Path

from experiments.analysis.evidence import policy_cohort
from experiments.analysis.stage3_repeated import write_csv
from oracle.model import Oracle, load_measurements, load_scenario, scenario_steps

ROOT = Path(__file__).resolve().parents[2]
OUT = ROOT / "results/stage3/placement"


def read(path):
    return json.loads(path.read_text())


def records(path):
    with path.open(newline="") as handle:
        return list(csv.DictReader(handle))


def replay(model, initial, windows, horizon):
    cost = 0.0
    cursor = 0.0
    current = initial
    for source, destination, fence, ready in windows:
        assert source == current and cursor <= fence < ready <= horizon
        cost += model.integrated_serving_cost(current, cursor, fence)
        cost += model.integrated_serving_cost(destination, fence, ready)
        cost += model.movement_cost(destination, fence, ready)
        current, cursor = destination, ready
    return cost + model.integrated_serving_cost(current, cursor, horizon)


def main():
    selected = policy_cohort()
    measurements = load_measurements(ROOT / "oracle/measurements.yaml")
    runs, moves = [], []
    for scenario in (7, 19):
        for seed in range(1, 6):
            m, _, path = selected[scenario, "oracle", seed]
            plan = read(path / "oracle-plan.json")
            trace = load_scenario(path / "source-scenario.yaml")
            assert len(trace.workloads) == len(plan["paths"]) == 1
            workload, planned = trace.workloads[0], plan["paths"][0]
            assert not planned["setup_moves"]
            model = Oracle(
                measurements,
                workload,
                scenario_steps(workload, trace.duration, 10),
                10,
                0.02,
                30,
            )
            origin = datetime.fromisoformat(m["start_at"])
            stages = records(path / "relocation-stages.csv")
            actual = sorted(
                (r for r in stages if r["stage"] == "downtime"), key=lambda r: r["time"]
            )
            assert (
                len(actual)
                == sum(r["stage"] == "total" for r in stages)
                == len(planned["moves"])
            )
            starts = {}
            for r in stages:
                if r["stage"] == "total":
                    end = (datetime.fromisoformat(r["time"]) - origin).total_seconds()
                    starts[r["operation_id"]] = end - float(r["duration_ms"]) / 1000
            windows, fixed_windows, predicted_windows = [], [], []
            for index, (p, r) in enumerate(zip(planned["moves"], actual), 1):
                assert r["outcome"] == "ok"
                source, destination = (
                    r["source_cluster_id"],
                    r["requested_target_cluster_id"],
                )
                assert (source, destination) == (p["source"], p["destination"])
                ready = (datetime.fromisoformat(r["time"]) - origin).total_seconds()
                fence = ready - float(r["duration_ms"]) / 1000
                start = starts[r["operation_id"]]
                total, down = (
                    plan["relocation_total_seconds"],
                    plan["relocation_downtime_seconds"],
                )
                predicted_fence, predicted_ready = (
                    p["time_seconds"] + total - down,
                    p["time_seconds"] + total,
                )
                predicted_windows.append(
                    (source, destination, predicted_fence, predicted_ready)
                )
                fixed_windows.append(
                    (source, destination, start + total - down, start + total)
                )
                windows.append((source, destination, fence, ready))
                moves.append(
                    {
                        "scenario": scenario,
                        "seed": seed,
                        "move": index,
                        "source": source,
                        "destination": destination,
                        "planned_start_s": p["time_seconds"],
                        "actual_start_s": start,
                        "planned_fence_s": predicted_fence,
                        "actual_fence_s": fence,
                        "planned_ready_s": predicted_ready,
                        "actual_ready_s": ready,
                        "actual_total_s": ready - start,
                        "actual_downtime_s": ready - fence,
                    }
                )
            predicted = planned["modeled_cost_units"]
            # Grid rounding affects the optimized path only at sub-millisecond cost scale.
            assert math.isclose(
                replay(
                    model,
                    planned["traffic_initial_cluster"],
                    predicted_windows,
                    trace.duration,
                ),
                predicted,
                abs_tol=0.01,
            )
            measured = read(path / "request-latency.json")
            offers = measured["offered_requests"]
            observed = measured["mean_latency_seconds_per_offered_request"] * offers
            fixed = replay(
                model, planned["traffic_initial_cluster"], fixed_windows, trace.duration
            )
            timed = replay(
                model, planned["traffic_initial_cluster"], windows, trace.duration
            )
            online = read(
                selected[scenario, "proactive-aware", seed][2] / "request-latency.json"
            )
            runs.append(
                {
                    "scenario": scenario,
                    "seed": seed,
                    "manifest": str(path / "manifest.json"),
                    "offers": offers,
                    "planned_moves": len(planned["moves"]),
                    "actual_moves": len(actual),
                    "proactive_moves": sum(
                        r["stage"] == "total"
                        for r in records(
                            selected[scenario, "proactive-aware", seed][2]
                            / "relocation-stages.csv"
                        )
                    ),
                    "predicted_request_s": predicted,
                    "actual_start_fixed_duration_request_s": fixed,
                    "actual_cutover_request_s": timed,
                    "observed_request_s": observed,
                    "residual_request_s": observed - timed,
                    "predicted_ms": 1000 * predicted / offers,
                    "actual_cutover_ms": 1000 * timed / offers,
                    "observed_ms": 1000 * observed / offers,
                    "proactive_observed_ms": 1000
                    * online["mean_latency_seconds_per_offered_request"],
                }
            )
    write_csv(OUT / "stage3-oracle-validation-runs.csv", runs)
    write_csv(OUT / "stage3-oracle-validation-moves.csv", moves)
    for scenario in (7, 19):
        print(
            scenario,
            {
                key: round(
                    stats.mean(r[key] for r in runs if r["scenario"] == scenario), 4
                )
                for key in runs[0]
                if key not in ("scenario", "seed", "manifest")
            },
        )
        for index in (1, 2):
            print(
                "move",
                index,
                {
                    key: [round(min(v), 3), round(stats.median(v), 3), round(max(v), 3)]
                    for key in (
                        "actual_start_s",
                        "actual_fence_s",
                        "actual_ready_s",
                        "actual_total_s",
                        "actual_downtime_s",
                    )
                    for v in [
                        [
                            r[key]
                            for r in moves
                            if r["scenario"] == scenario and r["move"] == index
                        ]
                    ]
                },
            )


if __name__ == "__main__":
    main()
