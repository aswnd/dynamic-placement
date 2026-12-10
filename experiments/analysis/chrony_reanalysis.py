"""Reanalyse retained Chrony snapshots without replacing campaign evidence.

Run: .venv/bin/python experiments/analysis/chrony_reanalysis.py
The output is a sensitivity analysis conditional on the saved pre-run snapshots,
not a continuous clock-error measurement or a correction to observed timestamps.
"""
from __future__ import annotations

import argparse
import bisect
import copy
import csv
import json
import math
import tempfile
from collections import Counter, defaultdict
from dataclasses import asdict
from datetime import timedelta
from itertools import pairwise
from pathlib import Path
from statistics import mean
from unittest.mock import patch

try:
    from . import clock_bounds, invariant_check, performance
    from .evidence import ROOT, catalog, evidence
    from .helpers import timestamp
except ImportError:
    import clock_bounds
    import invariant_check
    import performance
    from evidence import ROOT, catalog, evidence
    from helpers import timestamp


def tracking_bound(tracking):
    """Use the shared acquisition formula with the sensitivity report schema."""
    result = clock_bounds.tracking_bound(tracking)
    result["corrected_bound_ms"] = result.pop("error_bound_ms")
    return result


def gap_interval(completions, commit, first_target, uncertainty_s):
    """Envelope for the existing 'last completion <= commit' selection rule.

    All completions share one client clock. Vary only the placement of commit
    on that clock; its uncertainty is the sum of endpoint clock bounds.
    """
    completions = sorted(completions)

    def last_before(cutoff):
        index = bisect.bisect_right(completions, cutoff) - 1
        return completions[index] if index >= 0 else None

    earliest = last_before(commit - uncertainty_s)
    latest = last_before(commit + uncertainty_s)
    nominal = last_before(commit)
    return {
        "nominal_ms": (first_target - nominal) * 1000 if nominal is not None else None,
        "minimum_ms": (first_target - latest) * 1000 if latest is not None else None,
        "maximum_ms": (first_target - earliest) * 1000 if earliest is not None else None,
        "last_completion_selection_changes": earliest != latest,
        "boundary_uncertainty_ms": uncertainty_s * 1000,
    }


def differences(old, new, prefix=""):
    if isinstance(old, dict) and isinstance(new, dict):
        return [d for k in sorted(old.keys() | new.keys())
                for d in differences(old.get(k), new.get(k), f"{prefix}/{k}")]
    if isinstance(old, list) and isinstance(new, list) and len(old) == len(new):
        return [d for i, (a, b) in enumerate(zip(old, new))
                for d in differences(a, b, f"{prefix}/{i}")]
    return [] if old == new else [{"field": prefix, "saved": old, "recomputed": new}]


def ownership_boundaries(executions, bound_ms):
    groups = defaultdict(list)
    for execution in executions:
        groups[execution.object_key, execution.owner].append(execution)
    objects = defaultdict(list)
    for (obj, owner), values in groups.items():
        objects[obj].append((min(e.started for e in values), max(e.ended for e in values), owner))
    result = []
    for obj, spans in sorted(objects.items()):
        spans.sort()
        for previous, current in pairwise(spans):
            gap_ms = (current[0] - previous[1]).total_seconds() * 1000
            result.append({
                "object": list(obj), "previous_owner": list(previous[2]),
                "next_owner": list(current[2]), "observed_gap_ms": gap_ms,
                "conservative_lower_gap_ms": gap_ms - 2 * bound_ms,
                "ordering_resolved_at_snapshot_bound": gap_ms > 2 * bound_ms,
            })
    return result


def rerun_invariant(logs, samples, bound_ms):
    boundaries = []
    original = invariant_check._check_execution_ownership

    def inspect(executions, skew, violations):
        boundaries.extend(ownership_boundaries(executions, bound_ms))
        original(executions, skew, violations)

    with patch.object(invariant_check, "_check_execution_ownership", inspect):
        report = invariant_check.check_invariant(logs, samples, bound_ms)
    return {**asdict(report), "owner_boundaries": boundaries}


def stage1_performance(run, samples, logs, bound_ms):
    summaries = []
    if (run / "performance.json").is_file():
        summaries.append(("performance.json", json.loads((run / "performance.json").read_text())))
    if (run / "capacity.json").is_file():
        capacity = json.loads((run / "capacity.json").read_text())
        summaries.extend((f"capacity.json/plateaus/{i}/performance", p["performance"])
                         for i, p in enumerate(capacity["plateaus"]))
    result = []
    for name, old in summaries:
        window = old["analysis_window"]
        new = performance.summarize(samples, logs, window["start_s"], window["end_s"],
                                    bound_ms, require_breakdown=True)
        expected = copy.deepcopy(old)
        expected["latency_breakdown"]["clock_error_bound_ms"] = bound_ms
        result.append({"artifact": name, "differences_except_bound": differences(expected, new),
                       "corrected_summary": new})
    return result


def same_csv_requests(saved, regenerated):
    """Compare by request ID because regional file iteration order may differ."""
    with saved.open() as handle:
        reader = csv.DictReader(handle)
        fields = reader.fieldnames
        rows = {}
        for row in reader:
            request_id = row["request_id"]
            if request_id in rows:
                raise ValueError(f"Duplicate saved request ID: {request_id}")
            rows[request_id] = tuple(row[f] for f in fields)
    with regenerated.open() as handle:
        reader = csv.DictReader(handle)
        if reader.fieldnames != fields:
            return False
        for row in reader:
            if rows.pop(row["request_id"], None) != tuple(row[f] for f in fields):
                return False
    return not rows


def stage1_breakdown(run, samples, logs, bound_ms):
    """Recompute every retained breakdown row; quantify unresolved wall segments."""
    if not (run / "latency-breakdown.csv").is_file():
        return None
    end = 600
    if (run / "capacity.json").is_file():
        capacity = json.loads((run / "capacity.json").read_text())
        end = max(p["performance"]["analysis_window"]["end_s"] for p in capacity["plateaus"])
    segments = defaultdict(Counter)
    original = performance._wall_duration_ms

    def inspect(start, stop, clock_error_ms, label):
        segment = label.rsplit(" ", 2)[-2]
        value = (stop - start) * 1000
        segments[segment]["samples"] += 1
        segments[segment]["negative_clamped"] += value < 0
        segments[segment]["not_resolved_above_zero"] += value <= 2 * bound_ms
        return original(start, stop, clock_error_ms, label)

    with tempfile.TemporaryDirectory(prefix="chrony-reanalysis-") as directory:
        output = Path(directory) / "latency-breakdown.csv"
        with patch.object(performance, "_wall_duration_ms", inspect):
            performance.write_latency_breakdown(output, samples, logs, 0, end, bound_ms,
                                                require_breakdown=True)
        same = output.read_bytes() == (run / "latency-breakdown.csv").read_bytes()
        same_values = same or same_csv_requests(run / "latency-breakdown.csv", output)
    return {"byte_identical": same, "identical_request_values": same_values,
            "wall_segments_at_conservative_pair_bound": dict(segments)}


def stage2_timing(run, samples, bound_ms):
    if not (run / "measurements.json").is_file():
        return None
    old = json.loads((run / "measurements.json").read_text())
    result = {"configured": old["configured"], "mechanism_outcome": old["mechanism_outcome"]}
    if old.get("command_start_to_ready_ms") is not None:
        value = old["command_start_to_ready_ms"]
        result["command_start_to_ready_ms"] = {
            "observed": value, "minimum": value - 2 * bound_ms, "maximum": value + 2 * bound_ms}
    if old.get("commit_at") and old.get("first_target_success_at"):
        traffic = [p for p in samples if str(p.role).startswith("loadgen-traffic/")]
        if len(traffic) != 1:
            raise ValueError(f"Expected one traffic client: {run}")
        origin = timestamp(json.loads(traffic[0].with_name("metadata.json").read_text())["actual_start_utc"])
        with traffic[0].open() as handle:
            completions = [(origin + timedelta(seconds=float(r["completed_at_s"]))).timestamp()
                           for r in csv.DictReader(handle) if r["status"] == "OK" and r["completed_at_s"]]
        result["completion_gap"] = gap_interval(
            completions, timestamp(old["commit_at"]).timestamp(),
            timestamp(old["first_target_success_at"]).timestamp(), 2 * bound_ms / 1000)
        result["completion_gap"]["saved_ms"] = old["application_interruption_ms"]
        result["completion_gap"]["reproduces_saved_within_1us"] = math.isclose(
            result["completion_gap"]["nominal_ms"], old["application_interruption_ms"], abs_tol=0.001)
    if old.get("commit_at") and old.get("activation_ready_at"):
        value = (timestamp(old["activation_ready_at"]) - timestamp(old["commit_at"])).total_seconds() * 1000
        result["commit_to_ready_ms"] = {
            "observed": value, "minimum": value - 2 * bound_ms, "maximum": value + 2 * bound_ms}
    return result


def paired_gaps(observations):
    pairs = defaultdict(dict)
    for observation in observations:
        timing = observation.get("stage2_timing")
        if not timing or not observation["experiment"][3:].isdigit():
            continue
        number = int(observation["experiment"][3:])
        if not 1 <= number <= 22:
            continue
        pair = number if number <= 11 else number - 11
        pairs[pair, observation["repetition"]][timing["configured"]["mechanism"]] = timing["completion_gap"]
    result = []
    for (pair, seed), values in sorted(pairs.items()):
        drain, precopy = values["release-then-assign"], values["precopy"]
        resolved = drain["minimum_ms"] is not None and precopy["maximum_ms"] is not None
        result.append({
            "pair": pair, "repetition": seed,
            "observed_drain_minus_precopy_ms": drain["nominal_ms"] - precopy["nominal_ms"],
            "minimum_drain_minus_precopy_ms": drain["minimum_ms"] - precopy["maximum_ms"] if resolved else None,
            "precopy_shorter_for_entire_envelope": resolved and drain["minimum_ms"] > precopy["maximum_ms"],
        })
    return result


def state_size_phases(observations):
    """Rebuild the 30-run phase analysis and attach both conservative and
    actual source/target endpoint bounds. Other hosts need not inflate a
    specifically identified source--target interval.
    """
    try:
        from . import stage2_state_breakdown
    except ImportError:
        import stage2_state_breakdown
    system = {"eu": "system-fsn", "us": "system-ash", "ap": "system-sin"}
    result = []
    for observation in observations:
        if observation["experiment"] not in stage2_state_breakdown.EXPERIMENTS:
            continue
        run = evidence(observation)
        row = stage2_state_breakdown.extract(observation)
        with (run / "relocation-stages.csv").open() as handle:
            total, = [r for r in csv.DictReader(handle) if r["stage"] == "total"
                      and r["operation_id"] == row["operation_id"]]
        hosts = observation["hosts"]
        endpoint_bound = sum(hosts[system[total[k]]]["corrected_bound_ms"]
                             for k in ("source_cluster_id", "target_cluster_id"))
        row["recorded_clock_pair_bound_ms"] = 2 * observation["recorded_bound_ms"]
        row["clock_pair_bound_ms"] = observation["conservative_pair_bound_ms"]
        row["source_target_clock_pair_bound_ms"] = endpoint_bound
        for field in ("commit_ready_s", "commit_to_startup_s", "start_ready_s"):
            row[field + "_conservative_lower"] = row[field] - row["clock_pair_bound_ms"] / 1000
            row[field + "_conservative_upper"] = row[field] + row["clock_pair_bound_ms"] / 1000
            row[field + "_endpoint_lower"] = row[field] - endpoint_bound / 1000
            row[field + "_endpoint_upper"] = row[field] + endpoint_bound / 1000
        result.append(row)
    return result


def reference_ingress(observations):
    """Recheck the published drain diagnostic in its nominal request windows."""
    ingress = defaultdict(list)
    bounds = defaultdict(list)
    for observation in observations:
        if observation["experiment"] != "S2-02":
            continue
        run = evidence(observation)
        samples = performance.read_samples((run / "loadgen-traffic").rglob("samples.csv"))
        window = json.loads((run / "request-windows.json").read_text())["during"]["analysis_window"]
        selected = [s for s in samples if window["start_s"] <= s["scheduled_at_s"] < window["end_s"]]
        timings = performance._request_timings(
            (run / "node-logs").glob("*.jsonl"), selected, observation["corrected_bound_ms"])
        for timing in timings.values():
            if timing["complete"]:
                method = timing["method"]
                ingress[method].append(timing["ingress_duration_ms"])
                bounds[method].append(observation["conservative_pair_bound_ms"])
    summary = {method: {
        "matched": len(values), "mean_ms": mean(values), "maximum_ms": max(values),
        "over_100ms": sum(v > 100 for v in values),
    } for method, values in ingress.items()}
    saved = json.loads((ROOT / "results/consistency-evidence.json").read_text())["drain_during_ingress"]
    return {
        "nominal_windows_unchanged": True, "summary": summary,
        "differences_from_saved": differences(saved, summary),
        "mean_conservative_uncertainty_ms": {m: mean(v) for m, v in bounds.items()},
        "definitely_over_100ms_at_snapshot_bounds": {
            m: sum(v - b > 100 for v, b in zip(values, bounds[m])) for m, values in ingress.items()},
    }


def write_results(result, output):
    (output / "analysis.json").write_text(json.dumps(result, indent=2, allow_nan=False) + "\n")
    fields = ("experiment", "collection", "observation", "status", "recorded_bound_ms",
              "corrected_bound_ms", "conservative_pair_bound_ms")
    with (output / "bounds.csv").open("w", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=fields, extrasaction="ignore")
        writer.writeheader()
        writer.writerows(result["observations"])
    phases = result["state_size_phases"]
    with (output / "stage2-state-breakdown.csv").open("w", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=list(phases[0]))
        writer.writeheader()
        writer.writerows(phases)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=Path, default=ROOT / "results/chrony-reanalysis")
    args = parser.parse_args()
    args.output.mkdir(parents=True, exist_ok=True)
    observations = []
    for entry in catalog():
        run = evidence(entry)
        manifest = run.observation["manifest"]
        if not manifest.get("clock_measurements"):
            continue
        hosts = {name: {"recorded_bound_ms": snapshot["error_bound_ms"],
                        **tracking_bound(snapshot["tracking"])}
                 for name, snapshot in manifest["clock_measurements"].items()}
        bound = max(h["corrected_bound_ms"] for h in hosts.values())
        observation = {
            **entry, "repetition": manifest.get("repetition"),
            "recorded_bound_ms": manifest["clock_error_bound_ms"],
            "corrected_bound_ms": bound, "conservative_pair_bound_ms": 2 * bound, "hosts": hosts,
        }
        logs = list((run / "node-logs").glob("*.jsonl"))
        samples = [p for p in run.rglob("samples.csv")
                   if str(p.role).startswith(("loadgen/", "loadgen-setup/", "loadgen-traffic/"))]
        if (run / "invariant.txt").is_file():
            if not logs or not samples:
                raise ValueError(f"Missing raw invariant evidence: {run}")
            observation["saved_invariant"] = (run / "invariant.txt").read_text().strip()
            observation["invariant"] = rerun_invariant(logs, samples, bound)
        else:
            observation["invariant_not_rerun"] = "No retained invariant report; boundary/incomplete run."
        if entry["experiment"].startswith("S1-"):
            observation["performance"] = stage1_performance(run, samples, logs, bound)
            observation["breakdown"] = stage1_breakdown(run, samples, logs, bound)
        else:
            observation["stage2_timing"] = stage2_timing(run, samples, bound)
        observations.append(observation)
        print(f'{entry["experiment"]}/{entry["observation"]}: {bound:.6f} ms', flush=True)
    invariants = [o["invariant"] for o in observations if "invariant" in o]
    breakdowns = [o["breakdown"] for o in observations if o.get("breakdown")]
    summaries = [p for o in observations for p in o.get("performance", [])]
    pairs = paired_gaps(observations)
    bounds = [o["corrected_bound_ms"] for o in observations]
    result = {
        "formula": "1000 * (abs(System time) + Root dispersion + Root delay / 2)",
        "reference": "https://chrony-project.org/doc/4.7/chronyc.html",
        "interpretation": [
            "Conditional sensitivity analysis using saved pre-run Chrony snapshots; no continuous run-wide bound is established.",
            "2 * maximum host bound conservatively bounds a two-clock difference; it is not measured skew or a confidence interval.",
            "No timestamp offsets are subtracted: a bound does not determine the true clock error.",
            "Passing tolerance-based invariant checks cannot exclude overlaps or ordering ambiguities within that tolerance.",
            "Client-local latencies and process-local duration_ns are not shifted by absolute clock offsets.",
            "Completion-gap envelopes vary the cross-host cutover classification, assuming the snapshot bounds apply at cutover and stable client clock.",
        ],
        "summary": {
            "observations": len(observations),
            "corrected_worst_host_bound_range_ms": [min(bounds), max(bounds)],
            "invariants_rerun": len(invariants),
            "invariants_passed": sum(not i["violations"] and not i["inconclusive"] for i in invariants),
            "invariants_not_rerun": len(observations) - len(invariants),
            "performance_summaries_rerun": len(summaries),
            "performance_summaries_unchanged_except_bound": sum(not s["differences_except_bound"] for s in summaries),
            "breakdowns_rerun": len(breakdowns),
            "breakdowns_byte_identical": sum(b["byte_identical"] for b in breakdowns),
            "breakdowns_identical_request_values": sum(b["identical_request_values"] for b in breakdowns),
            "owner_boundaries": sum(len(i["owner_boundaries"]) for i in invariants),
            "owner_boundaries_unresolved_at_bound": sum(not b["ordering_resolved_at_snapshot_bound"]
                                                       for i in invariants for b in i["owner_boundaries"]),
            "stage2_paired_comparisons": len(pairs),
            "precopy_shorter_throughout_gap_envelope": sum(p["precopy_shorter_for_entire_envelope"] for p in pairs),
        },
        "stage2_paired_gap_sensitivity": pairs,
        "state_size_phases": state_size_phases(observations),
        "reference_ingress": reference_ingress(observations),
        "observations": observations,
    }
    write_results(result, args.output)
    print(json.dumps(result["summary"], indent=2))


if __name__ == "__main__":
    main()
