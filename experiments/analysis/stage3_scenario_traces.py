from pathlib import Path

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt
import numpy as np

from prototype.loadgen.scenario import load_scenario_text

ROOT = Path(__file__).resolve().parents[2]
OUTPUT = ROOT / "latex/figures/stage3/scenario-traces.pdf"
COLORS = {"eu": "#2764ad", "us": "#c74b37", "ap": "#308458"}
TITLES = {
    1: "Steady local",
    2: "Steady remote",
    3: "Abrupt shift",
    4: "Gradual shift",
    5: "Three-cluster journey",
    6: "Oscillating demand",
    7: "Remote flash crowd",
    8: "Write-heavy shift",
    9: "Independent objects",
    11: "Low-rate remote shift",
    12: "Short remote burst",
    13: "Low-rate AP shift",
    14: "Repeated short bursts",
    15: "Lull before remote peak",
    16: "Peak before remote trough",
    17: "Gradual AP–EU–US journey",
    18: "Near-balanced demand",
    19: "Longer remote burst",
}


def main() -> None:
    figure, axes = plt.subplots(6, 3, figsize=(7.2, 9.5), layout="constrained")
    for axis, (number, title) in zip(axes.flat, TITLES.items(), strict=True):
        source = next((ROOT / "experiments/scenarios").glob(f"{number:02d}-*.yaml"))
        scenario = load_scenario_text(source.read_text(), source=source)
        # A one-second grid resolves the shortest burst and linear ramps. Add
        # the left limit at step boundaries so changes are drawn vertically.
        times = set(np.arange(0, scenario.duration + 1, 1.0))
        for workload in scenario.workloads:
            for schedule in workload.rates.values():
                if schedule.interpolation == "step":
                    times.update(
                        point.at - 1e-5
                        for point in schedule.points
                        if 0 < point.at <= scenario.duration
                    )
        seconds = sorted(times)
        for region, color in COLORS.items():
            rates = [
                sum(
                    workload.rates[region].rate_at(second)
                    for workload in scenario.workloads
                    if region in workload.rates
                )
                for second in seconds
            ]
            axis.plot(
                np.asarray(seconds) / 60,
                rates,
                color=color,
                linewidth=1.25,
                label=region.upper(),
            )
        axis.set_title(f"{number:02d}  {title}", fontsize=8, pad=3)
        axis.set_xlim(0, scenario.duration / 60)
        axis.set_ylim(bottom=0)
        axis.grid(alpha=0.18)
        axis.tick_params(labelsize=7, length=2)
    figure.supxlabel("Elapsed time (min)", fontsize=9)
    figure.supylabel("Offered requests/s", fontsize=9)
    handles, labels = axes[0, 0].get_legend_handles_labels()
    figure.legend(handles, labels, loc="outside upper center", ncol=3, frameon=False, fontsize=9)
    OUTPUT.parent.mkdir(parents=True, exist_ok=True)
    figure.savefig(OUTPUT)
    plt.close(figure)


if __name__ == "__main__":
    main()
