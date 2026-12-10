import json
from datetime import UTC, datetime
from pathlib import Path

import pytest

from experiments.stage4.analyze_containernet import forecast_errors
from prototype.forecast.service import ForecastError, ForecastProvider
from prototype.loadgen.scenario import load_scenario_text


def test_forecast_reconstruction_uses_original_object_id_for_noise_key(tmp_path: Path):
    scenario_text = (
        Path(__file__).resolve().parents[1] / "scenarios/03-abrupt-region-shift.yaml"
    ).read_text()
    (tmp_path / "scenario.yaml").write_text(scenario_text)
    original_id, offset, issue = 3, 10_000, 18
    (tmp_path / "policy-records.jsonl").write_text(
        json.dumps(
            {
                "event": "policy_decision",
                "object_kind": "benchmark",
                "object_id": original_id + offset,
                "forecast_issue_index": issue,
                "forecast_step_seconds": 10,
                "forecast_horizon_seconds": 120,
            }
        )
        + "\n"
    )
    start = datetime(2026, 1, 1, tzinfo=UTC)
    error = ForecastError(0.8, 0, 2)
    scenario = load_scenario_text(scenario_text)
    sample = ForecastProvider(scenario, start, error).forecast(
        "benchmark", original_id, issue * 10, 120, 10
    )["samples"][11]
    when = issue * 10 + 110
    workload = scenario.workloads[0]
    expected_mae = sum(
        abs(rate - workload.rates[region].rate_at(when))
        for region, rate in sample["rates"].items()
    ) / len(sample["rates"])
    observed = forecast_errors(
        tmp_path,
        {
            "forecast": {"amplitude_noise": 0.8, "phase_noise": 0, "error_seed": 2},
            "object_id_offset": offset,
            "start_at": "2026-01-01T00:00:00Z",
        },
    )
    assert observed[11]["lead_s"] == 110
    assert observed[11]["rate_mae_rps"] == pytest.approx(expected_mae)
    assert observed[11]["rate_mae_rps"] > 0
    assert observed[11]["phase_offset_mae_s"] == 0
