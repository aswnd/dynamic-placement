#!/usr/bin/env python3
"""Entry point for the final 400-execution forecast study."""
from pathlib import Path
import sys

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT))


def schedule() -> list[str]:
    from experiments.policy_revision.campaign import NOISE_SCENARIOS, runs_for

    return [
        run["name"]
        for scenario in sorted(NOISE_SCENARIOS)
        for seed in range(1, 6)
        for run in runs_for(scenario, seed)
        if run["name"].startswith("P4-")
    ]


def main(argv: list[str] | None = None) -> int:
    from experiments.policy_revision.run_forecast_repeated import main as forecast_main

    return forecast_main(argv)


if __name__ == "__main__":
    raise SystemExit(main())
