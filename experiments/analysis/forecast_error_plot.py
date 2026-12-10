from __future__ import annotations

import argparse
import statistics
import sys
from datetime import datetime, timezone
from pathlib import Path

import matplotlib.pyplot as plt

WORKSPACE_ROOT = Path(__file__).resolve().parents[2]
PROTOTYPE_ROOT = WORKSPACE_ROOT / "prototype"
sys.path.insert(0, str(PROTOTYPE_ROOT / "forecast"))
sys.path.insert(0, str(PROTOTYPE_ROOT / "loadgen"))

from scenario import load_scenario_text
from service import ForecastError, ForecastProvider


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Plot ground truth and sampled random-walk forecasts."
    )
    parser.add_argument(
        "--scenario",
        type=Path,
        default=WORKSPACE_ROOT / "experiments/scenarios/04-gradual-region-shift.yaml",
    )
    parser.add_argument("--object-kind", default="benchmark")
    parser.add_argument("--object-id", type=int, default=4)
    parser.add_argument("--elapsed", type=float, default=120)
    parser.add_argument("--horizon", type=float, default=120)
    parser.add_argument("--step", type=float, default=10)
    parser.add_argument("--amplitude-noise", type=float, default=0.4)
    parser.add_argument("--phase-noise", type=float, default=0.4)
    parser.add_argument("--paths", type=int, default=5)
    parser.add_argument("--envelope-samples", type=int, default=1000)
    parser.add_argument(
        "--polynomial",
        action="store_true",
        help="use an illustrative fifth-degree ground truth instead of a scenario",
    )
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    if args.paths <= 0 or args.envelope_samples < args.paths:
        parser.error("envelope-samples must be at least paths, and paths must be positive")
    return args


def sampled_forecast(args: argparse.Namespace, scenario, seed: int) -> dict:
    provider = ForecastProvider(
        scenario,
        datetime(2026, 1, 1, tzinfo=timezone.utc),
        ForecastError(args.amplitude_noise, args.phase_noise, seed),
    )
    return provider.forecast(
        args.object_kind,
        args.object_id,
        args.elapsed,
        args.horizon,
        args.step,
    )


def polynomial_rate(offset: float, extent: float) -> float:
    x = min(1.0, max(0.0, offset / extent))
    z = 2 * x - 1
    return 35 + 20 * (16 * z**5 - 20 * z**3 + 5 * z)


def sampled_polynomial(args: argparse.Namespace, seed: int, offsets: list[float]) -> dict:
    error = ForecastError(args.amplitude_noise, args.phase_noise, seed)
    phase_offsets = error.phase_walk("polynomial:phase", len(offsets), args.step)
    amplitude_errors = error.amplitude_walk("polynomial:amplitude", len(offsets))
    extent = offsets[-1]
    return {
        "samples": [
            {
                "offset_seconds": offset,
                "rates": {
                    "polynomial": error.distort(
                        polynomial_rate(offset + phase_offsets[index], extent),
                        amplitude_errors[index],
                    )
                },
            }
            for index, offset in enumerate(offsets)
        ]
    }


def main() -> None:
    args = parse_args()
    if args.polynomial:
        offsets = []
        offset = 0.0
        while offset < args.horizon:
            offsets.append(offset)
            offset += args.step
        if len(offsets) < 2:
            raise ValueError("polynomial plot needs at least two forecast samples")
        forecasts = [
            sampled_polynomial(args, seed, offsets)
            for seed in range(1, args.envelope_samples + 1)
        ]
        regions = ["polynomial"]
        truth_at = {
            "polynomial": lambda value: polynomial_rate(value, offsets[-1])
        }
        title = "Fifth-degree ground truth"
    else:
        scenario = load_scenario_text(
            args.scenario.read_text(encoding="utf-8"),
            source=args.scenario,
        )
        workload = next(
            workload
            for workload in scenario.workloads
            if workload.target.kind == args.object_kind
            and workload.target.object_id == args.object_id
        )
        regions = [
            region
            for region, schedule in workload.rates.items()
            if any(point.rps > 0 for point in schedule.points)
        ]
        forecasts = [
            sampled_forecast(args, scenario, seed)
            for seed in range(1, args.envelope_samples + 1)
        ]
        offsets = [sample["offset_seconds"] for sample in forecasts[0]["samples"]]
        truth_at = {
            region: lambda value, schedule=schedule: schedule.rate_at(args.elapsed + value)
            for region, schedule in workload.rates.items()
        }
        title = scenario.name.replace("-", " ").capitalize()

    truth_offsets = list(range(int(offsets[-1]) + 1))

    figure, axes = plt.subplots(
        len(regions),
        1,
        figsize=(7.2, 3.5 if len(regions) == 1 else 2.7 * len(regions)),
        sharex=True,
        squeeze=False,
    )
    for axis, region in zip(axes[:, 0], regions):
        truth = [truth_at[region](offset) for offset in truth_offsets]
        trajectories = [
            [sample["rates"][region] for sample in forecast["samples"]]
            for forecast in forecasts
        ]
        means = [
            statistics.fmean(trajectory[index] for trajectory in trajectories)
            for index in range(len(offsets))
        ]
        standard_deviations = [
            statistics.pstdev(trajectory[index] for trajectory in trajectories)
            for index in range(len(offsets))
        ]
        lower = [
            max(0, mean - 2 * deviation)
            for mean, deviation in zip(means, standard_deviations)
        ]
        upper = [
            mean + 2 * deviation
            for mean, deviation in zip(means, standard_deviations)
        ]

        axis.fill_between(
            offsets,
            lower,
            upper,
            color="#5b8fd1",
            alpha=0.2,
            label=r"empirical mean $\pm 2\sigma$ envelope",
        )
        for index, trajectory in enumerate(trajectories[: args.paths]):
            axis.plot(
                offsets,
                trajectory,
                color=plt.get_cmap("tab10")(index),
                alpha=0.7,
                linewidth=1.1,
                marker="o",
                markersize=2.5,
                label=f"{args.paths} sampled forecasts" if index == 0 else None,
            )
        axis.plot(
            truth_offsets,
            truth,
            color="#202020",
            linewidth=2.0,
            label="ground truth",
        )
        region_prefix = "" if region == "polynomial" else f"{region.upper()} "
        axis.set_ylabel(f"{region_prefix}request rate [s$^{{-1}}$]")
        axis.grid(alpha=0.25)

    axes[-1, 0].set_xlabel("forecast lead [s]")
    figure.suptitle(
        rf"{title}: random-walk forecasts ($q_a={args.amplitude_noise:g}$, $b={args.phase_noise:g}$)",
        y=0.995,
    )
    handles, labels = axes[0, 0].get_legend_handles_labels()
    figure.legend(
        handles,
        labels,
        loc="upper center",
        bbox_to_anchor=(0.5, 0.955),
        frameon=False,
        ncols=3,
    )
    figure.tight_layout(rect=(0, 0, 1, 0.89))
    args.output.parent.mkdir(parents=True, exist_ok=True)
    figure.savefig(args.output, dpi=200, bbox_inches="tight")
    plt.close(figure)


if __name__ == "__main__":
    main()
