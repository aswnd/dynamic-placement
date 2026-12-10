#!/usr/bin/env python3
"""Forecast specifications shared with the final repeated campaign."""
from dataclasses import dataclass
from pathlib import Path
import sys

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT))


@dataclass(frozen=True)
class Spec:
    run: str
    scenario_number: int
    scenario: str
    error_code: str
    amplitude_noise: float
    phase_noise: float
    forecast_seed: int
    variant: str


def specs() -> dict[str, Spec]:
    # Keep imports lazy: the campaign also imports Containernet helpers.
    from experiments.policy_revision.campaign import NOISE_SCENARIOS, SCENARIOS, runs_for

    return {
        run["name"]: Spec(
            run["name"], scenario, SCENARIOS[scenario - 1],
            run["name"].rsplit("-", 1)[1],
            run["amplitude_noise"], run["phase_noise"], seed, run["variant"],
        )
        for scenario in sorted(NOISE_SCENARIOS)
        for seed in range(1, 6)
        for run in runs_for(scenario, seed)
        if run["name"].startswith("P4-")
    }


def entry(run_name: str) -> int:
    from experiments.stage4.run_all import main

    if run_name not in specs():
        raise ValueError(f"Unknown final-study forecast run: {run_name}")
    return main(["--only", run_name, *sys.argv[1:]])
