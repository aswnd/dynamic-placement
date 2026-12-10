from __future__ import annotations

import csv
import json
import math
from pathlib import Path
from statistics import mean

ROOT = Path(__file__).resolve().parents[2]
POLICIES = ("static", "reactive-aware", "proactive-aware")
SEGMENTS = (
    "ingress_duration_ms", "routing_duration_ms", "activation_enqueue_wait_ms",
    "activation_output_queue_wait_ms", "execution_persistence_duration_ms",
    "return_duration_ms", "unattributed_duration_ms",
)


def records(path: Path) -> list[dict[str, str]]:
    with path.open(newline="") as handle:
        return list(csv.DictReader(handle))


def analyze(path: Path, manifest: dict) -> dict:
    object_id = str(manifest["object_id_offset"] + 9)
    samples = [
        row
        for file in sorted(path.glob("results/independent-objects/*/*/samples.csv"))
        for row in records(file)
        if row["object_id"] == object_id
    ]
    by_id = {row["request_id"]: row for row in samples}
    assert len(samples) == len(by_id) == 21600, path
    assert all(row["status"] == "OK" for row in samples), path
    breakdown = [
        row for row in records(path / "latency-breakdown.csv")
        if row["object_id"] == object_id
    ]
    joined_ids = {row["request_id"] for row in breakdown}
    assert len(breakdown) == len(joined_ids) == 21599, path
    assert joined_ids <= by_id.keys(), path
    missing = by_id.keys() - joined_ids
    assert len(missing) == 1, path
    assert float(by_id[next(iter(missing))]["scheduled_at_s"]) == 720, path
    for row in breakdown:
        latency = float(by_id[row["request_id"]]["latency_ms"])
        assert math.isclose(
            sum(float(row[key]) for key in SEGMENTS), latency, abs_tol=1e-6
        ), (path, row["request_id"])
    moves = [
        row for row in records(path / "policy-relocations.csv")
        if row["status"] == "complete"
    ]
    assert all(row["object_id"] != object_id for row in moves), path
    assert len(moves) == (0 if manifest["variant"] == "static" else 2), path
    return {
        "policy": manifest["variant"], "seed": manifest["repetition"],
        "offers": len(samples), "joined_requests": len(breakdown),
        "client_mean_ms": mean(float(row["latency_ms"]) for row in samples),
        "joined_client_mean_ms": mean(
            float(by_id[row["request_id"]]["latency_ms"]) for row in breakdown
        ),
        **{key: mean(float(row[key]) for row in breakdown) for key in SEGMENTS},
        "observation": path.observation["id"],
    }


def main() -> None:
    from experiments.analysis.evidence import policy_cohort
    cohort = {(p, seed): (path, manifest)
              for (scenario, p, seed), (manifest, _, path) in policy_cohort().items()
              if scenario == 9 and p in POLICIES}
    assert set(cohort) == {(policy, seed) for policy in POLICIES for seed in range(1, 6)}
    expected = {
        (row["policy"], int(row["seed"])): float(row["mean_ms"])
        for row in records(ROOT / "results/stage3/placement/stage3-repeated-objects.csv")
        if row["scenario"] == "9" and row["object"] == "9"
    }
    output = []
    for policy in POLICIES:
        for seed in range(1, 6):
            row = analyze(*cohort[policy, seed])
            assert math.isclose(row["client_mean_ms"], expected[policy, seed], abs_tol=1e-9)
            output.append(row)
    destination = ROOT / "results/stage3/placement/stage3-stationary-diagnostics.csv"
    with destination.open("w", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=list(output[0]))
        writer.writeheader()
        writer.writerows(output)
    for policy in POLICIES:
        group = [row for row in output if row["policy"] == policy]
        print(policy, json.dumps({
            key: mean(row[key] for row in group)
            for key in ("client_mean_ms", "execution_persistence_duration_ms", "return_duration_ms")
        }))


if __name__ == "__main__":
    main()
