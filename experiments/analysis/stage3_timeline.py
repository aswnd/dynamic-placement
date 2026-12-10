import csv
from collections import defaultdict
from datetime import datetime, timedelta
from pathlib import Path

from experiments.analysis.helpers import read_json

COLORS = {"eu": "#2764ad", "us": "#c74b37", "ap": "#308458"}
LABELS = {
    "static": "Static",
    "fixed-oracle": "Best-fixed",
    "reactive-free": "Reactive free",
    "reactive-aware": "Reactive aware",
    "proactive-free": "Proactive free",
    "proactive-aware": "Proactive aware",
    "oracle": "Offline planner",
}


def intervals(run: Path) -> dict[tuple[str, int], list[tuple[float, float, str, str]]]:
    manifest = read_json(run / "manifest.json")
    origin = datetime.fromisoformat(manifest["start_at"])
    offset = int(manifest["object_id_offset"])
    result = defaultdict(list)
    operations = {}
    with (run / "relocation-stages.csv").open(newline="", encoding="utf-8") as handle:
        for row in csv.DictReader(handle):
            if row["stage"] != "total":
                continue
            assert row["outcome"] == "ok", (run, row)
            end = datetime.fromisoformat(row["time"])
            start = end - timedelta(milliseconds=float(row["duration_ms"]))
            key = (row["object_kind"], int(row["object_id"]) - offset)
            interval = (
                (start - origin).total_seconds(),
                (end - origin).total_seconds(),
                row["source_cluster_id"],
                row["requested_target_cluster_id"],
            )
            assert row["operation_id"] not in operations
            operations[row["operation_id"]] = (key, interval)
            result[key].append(interval)
    # Online action records distinguish a completed move from skipped
    # recommendations. The oracle is driven externally, so its plan supplies
    # the expected moves instead of an action recommendation.
    variant = manifest["variant"]
    if variant in ("static", "fixed-oracle"):
        assert not operations
    elif variant == "oracle":
        plan = read_json(run / "oracle-plan.json")
        expected = sorted(
            (
                path["object_kind"],
                path["object_id"],
                move["source"],
                move["destination"],
            )
            for path in plan["paths"]
            for move in path.get("setup_moves", []) + path["moves"]
        )
        actual = sorted(
            (key[0], key[1], move[2], move[3]) for key, move in operations.values()
        )
        assert actual == expected, run
    else:
        with (run / "policy-relocations.csv").open(
            newline="", encoding="utf-8"
        ) as handle:
            actions = [
                row for row in csv.DictReader(handle) if row["status"] == "complete"
            ]
        assert {row["operation_id"] for row in actions} == set(operations), run
        for row in actions:
            key, move = operations[row["operation_id"]]
            assert key == (row["object_kind"], int(row["object_id"]) - offset)
            assert move[2:] == (row["current_cluster_id"], row["candidate_cluster_id"])
    return {key: sorted(moves) for key, moves in result.items()}


def demand(axis, workload, duration: float) -> None:
    for region, schedule in workload.rates.items():
        # Scenario interpolation, not oracle's ten-second sampling or observed
        # throughput. At a step boundary, the new value applies immediately.
        times = [
            0,
            *(point.at for point in schedule.points if 0 < point.at < duration),
            duration,
        ]
        minutes = [time / 60 for time in times]
        rates = [schedule.rate_at(time) for time in times]
        if schedule.interpolation == "linear":
            axis.plot(
                minutes,
                rates,
                label=region.upper(),
                color=COLORS[region],
                linewidth=1.9,
            )
        else:
            axis.step(
                minutes,
                rates,
                where="post",
                label=region.upper(),
                color=COLORS[region],
                linewidth=1.9,
            )
    axis.set_ylabel("Offered requests/s", fontsize=12)
    axis.set_ylim(bottom=0)
    axis.tick_params(labelsize=10)
    axis.grid(axis="both", alpha=0.18)
    axis.legend(loc="upper right", ncol=3, fontsize=10, frameon=False)
