import argparse
import json
import math
import subprocess
import sys
from datetime import UTC, datetime
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "prototype/loadgen"))
sys.path.insert(0, str(ROOT / "prototype/forecast"))
from scenario import load_scenario_text
from service import ForecastProvider


def snapshots(scenario, workload):
    provider = ForecastProvider(scenario, datetime(2026, 1, 1, tzinfo=UTC))
    weights = {region: 0.0 for region in workload.rates}
    decay = math.exp(-math.log(2) / 30)
    points = []
    # Integrate the expected observed arrivals in one-second slices. Actual
    # observations are discrete and trace-dependent; this is their mean EWMA.
    for second in range(math.ceil(scenario.duration)):
        for region, schedule in workload.rates.items():
            weights[region] = weights[region] * decay + schedule.rate_at(
                second + 0.5
            ) * (1 - decay) * 30 / math.log(2)
        at = second + 1
        if at % 10 == 0 and at < scenario.duration:
            forecast = provider.forecast(
                workload.target.kind, workload.target.object_id, at, 120, 10
            )
            points.append({"at": at, "weights": weights.copy(), "forecast": forecast})
    return {
        "initial": workload.target.placement_hint,
        "clusters": sorted(workload.rates),
        "samples": points,
    }


def probe(paths):
    for path in paths:
        scenario = load_scenario_text(path.read_text(), source=path)
        for workload in scenario.workloads:
            data = snapshots(scenario, workload)
            process = subprocess.run(
                ["go", "run", "./cmd/policyprobe"],
                input=json.dumps(data),
                text=True,
                capture_output=True,
                cwd=ROOT / "prototype",
                check=True,
            )
            print(f"{path.name} / {workload.name} (initial {data['initial']})")
            for result in json.loads(process.stdout):
                moves = (
                    ", ".join(
                        f"{move['from']}→{move['to']} at {move['starts_at']:.1f}s"
                        for move in result["moves"]
                    )
                    or "stay"
                )
                print(f"  {result['variant']}: {moves}")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("scenarios", type=Path, nargs="+")
    probe(parser.parse_args().scenarios)
