"""Artifact validation and analysis used by the final Containernet campaigns."""
from __future__ import annotations

import csv
import json
import subprocess
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "experiments/analysis"))

from helpers import json_records, write_json
from performance import combine_intervals, summarize, summarize_resources, write_latency_breakdown
from policy_relocations import compare_records
from policy_relocations import write_csv as write_policy_csv
from relocation_logs import parse_records
from relocation_logs import write_csv as write_relocation_csv
from prototype.loadgen.scenario import load_scenario_text as parse_load_scenario

REGIONS = ("eu", "us", "ap")


class Inconclusive(RuntimeError):
    pass


class CorrectnessFailure(RuntimeError):
    pass


def validate_generator_artifacts(
    samples: list[Path], scenario_text: str, statuses: dict[str, int]
) -> None:
    scenario = parse_load_scenario(scenario_text)
    expected = {
        region: sum(
            sum(1 for _ in workload.rates[region].arrivals(scenario.duration))
            for workload in scenario.workloads
            if region in workload.rates
        )
        for region in REGIONS
    }
    for region, sample in zip(REGIONS, samples, strict=True):
        process_status = statuses[f"loadgen-{region}"]
        for required in (sample, sample.with_name("intervals.csv"), sample.with_name("metadata.json")):
            if not required.is_file():
                raise Inconclusive(
                    f"load-generator artifact is missing after process status "
                    f"{process_status}: {required}"
                )
        with sample.open(encoding="utf-8", newline="") as handle:
            rows = list(csv.DictReader(handle))
        if len(rows) != expected[region]:
            raise Inconclusive(
                f"{region} generator recorded {len(rows)} of {expected[region]} offered "
                f"requests (process status {process_status})"
            )
        if any(row.get("status") == "DROPPED_MAX_IN_FLIGHT" for row in rows):
            raise Inconclusive(f"generator drops observed in {sample.parent.name}")
        if any(row.get("status") == "CLIENT_VALIDATION_ERROR" for row in rows):
            raise CorrectnessFailure(
                f"benchmark response validation failed in {sample.parent.name}"
            )


def analyze(
    directory: Path, samples: list[Path], logs: list[Path],
    duration: float, clock_error_ms: float, start_at: str,
) -> None:
    combine_intervals(
        [path.with_name("intervals.csv") for path in samples],
        directory / "timeseries.csv",
    )
    write_json(
        directory / "performance.json",
        summarize(samples, logs, 0, duration, clock_error_ms, require_breakdown=True),
    )
    write_latency_breakdown(
        directory / "latency-breakdown.csv", samples, logs, 0, duration,
        clock_error_ms, require_breakdown=True,
    )
    write_json(
        directory / "resources.json",
        summarize_resources(
            sorted(directory.glob("resources/*/container-rates.csv")),
            start_at, 0, duration,
        ),
    )
    policy_records = [
        record for record in json_records(logs)
        if record.get("event")
        in {"policy_decision", "policy_action", "policy_observations_dropped"}
    ]
    with (directory / "policy-records.jsonl").open("w", encoding="utf-8") as handle:
        for record in policy_records:
            handle.write(json.dumps(record, sort_keys=True) + "\n")
    with (directory / "policy-relocations.csv").open("w", encoding="utf-8", newline="") as handle:
        write_policy_csv(compare_records(logs), handle)
    with (directory / "relocation-stages.csv").open("w", encoding="utf-8", newline="") as handle:
        write_relocation_csv(parse_records(logs), handle)
    if any(record.get("event") == "policy_observations_dropped" for record in policy_records):
        raise Inconclusive("the placement policy dropped observations")
    invariant = subprocess.run(
        [
            sys.executable, str(ROOT / "experiments/analysis/invariant_check.py"),
            *map(str, logs), "--samples", *map(str, samples),
            "--clock-skew-ms", str(clock_error_ms),
        ],
        text=True, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, check=False,
    )
    (directory / "invariant.txt").write_text(invariant.stdout, encoding="utf-8")
    if invariant.returncode == 1:
        raise CorrectnessFailure("single-active invariant failed")
    if invariant.returncode:
        raise Inconclusive("invariant evidence was incomplete")
