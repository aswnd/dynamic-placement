from __future__ import annotations

import json
import math
import sys
from collections import defaultdict
from datetime import datetime
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
sys.path[:0] = [
    str(ROOT),
    str(ROOT / "prototype/forecast"),
    str(ROOT / "prototype/loadgen"),
]
from scenario import load_scenario_text
from service import ForecastError, ForecastProvider


def forecast_errors(directory: Path, manifest: dict) -> list[dict]:
    scenario = load_scenario_text(
        (directory / "scenario.yaml").read_text(), source=directory / "scenario.yaml"
    )
    config = manifest["forecast"]
    error = ForecastError(
        config["amplitude_noise"], config["phase_noise"], config["error_seed"]
    )
    offset = manifest["object_id_offset"]
    provider = ForecastProvider(
        scenario, datetime.fromisoformat(manifest["start_at"]), error
    )
    issues = set()
    accum = defaultdict(lambda: [0, 0.0, 0.0, 0.0])
    for line in (directory / "policy-records.jsonl").read_text().splitlines():
        record = json.loads(line)
        if (
            record.get("event") != "policy_decision"
            or record.get("forecast_issue_index") is None
        ):
            continue
        index = record["forecast_issue_index"]
        object_id = record["object_id"]
        if (object_id, index) in issues:
            continue
        issues.add((object_id, index))
        step = record["forecast_step_seconds"]
        elapsed = index * step
        original_id = object_id - offset
        forecast = provider.forecast(
            record["object_kind"],
            original_id,
            elapsed,
            record["forecast_horizon_seconds"],
            step,
        )
        if forecast["issue_index"] != index:
            raise ValueError(f"forecast issue mismatch for {directory}: {index}")
        workload = next(
            w
            for w in scenario.workloads
            if w.target.object_id == original_id
            and w.target.kind == record["object_kind"]
        )
        issue_key = f"{scenario.name}:{record['object_kind']}:{original_id}:{index}"
        phases = error.phase_walk(f"{issue_key}:phase", len(forecast["samples"]), step)
        for lead, sample in enumerate(forecast["samples"]):
            when = elapsed + sample["offset_seconds"]
            for region, rate in sample["rates"].items():
                truth = (
                    workload.rates[region].rate_at(when)
                    if 0 <= when < scenario.duration
                    else 0.0
                )
                bucket = accum[lead]
                bucket[0] += 1
                bucket[1] += abs(rate - truth)
                bucket[2] += (rate - truth) ** 2
                bucket[3] += abs(phases[lead])
    if not issues:
        raise ValueError(f"no forecast decisions in {directory}")
    return [
        {
            "lead_s": lead * step,
            "forecast_samples": n,
            "rate_mae_rps": absolute / n,
            "rate_rmse_rps": math.sqrt(squared / n),
            "phase_offset_mae_s": phase / n,
        }
        for lead, (n, absolute, squared, phase) in sorted(accum.items())
    ]
