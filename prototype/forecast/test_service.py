import base64
from datetime import datetime, timezone
from pathlib import Path

import pytest

from service import ForecastError, ForecastProvider, parse_start_at
from scenario import load_scenario_base64

SCENARIOS = Path(__file__).resolve().parents[2] / "experiments" / "scenarios"


def load_test_scenario(name: str):
    encoded = base64.b64encode((SCENARIOS / name).read_bytes()).decode()
    return load_scenario_base64(encoded)


def test_forecast_samples_step_and_linear_scenarios():
    scenario = load_test_scenario("04-gradual-region-shift.yaml")
    provider = ForecastProvider(scenario, datetime(2026, 1, 1, tzinfo=timezone.utc))

    result = provider.forecast("benchmark", 4, 120, 30, 10)

    assert [sample["offset_seconds"] for sample in result["samples"]] == [0, 10, 20]
    assert result["samples"][0]["rates"] == {"eu": 60, "us": 0, "ap": 0}
    assert result["samples"][2]["rates"]["eu"] == 56
    assert result["samples"][2]["rates"]["us"] == 4


def test_forecast_returns_zero_after_scenario_end():
    scenario = load_test_scenario("03-abrupt-region-shift.yaml")
    provider = ForecastProvider(scenario, datetime(2026, 1, 1, tzinfo=timezone.utc))

    result = provider.forecast("benchmark", 3, scenario.duration, 10, 10)

    assert result["samples"] == [
        {"offset_seconds": 0.0, "rates": {"eu": 0.0, "us": 0.0, "ap": 0.0}}
    ]


def test_forecast_error_is_reproducible_and_preserves_nowcast():
    scenario = load_test_scenario("04-gradual-region-shift.yaml")
    error = ForecastError(amplitude_noise=0.2, phase_noise=0.4, seed=7)
    provider = ForecastProvider(scenario, datetime(2026, 1, 1, tzinfo=timezone.utc), error)

    first = provider.forecast("benchmark", 4, 120, 40, 10)
    second = provider.forecast("benchmark", 4, 120, 40, 10)
    perfect = ForecastProvider(scenario, provider.start_at).forecast("benchmark", 4, 120, 40, 10)

    assert first == second
    assert first["samples"][0] == perfect["samples"][0]
    assert first["error"] == {
        "model": "amplitude+phase-random-walk",
        "amplitude_noise": 0.2,
        "phase_noise": 0.4,
        "seed": 7,
    }
    assert all(rate >= 0 for sample in first["samples"] for rate in sample["rates"].values())


def test_forecast_noise_uses_original_object_id_across_fresh_offsets():
    path = SCENARIOS / "04-gradual-region-shift.yaml"
    encoded = base64.b64encode(path.read_bytes()).decode()
    start = datetime(2026, 1, 1, tzinfo=timezone.utc)
    error = ForecastError(amplitude_noise=0.4, phase_noise=0.4, seed=3)
    reference = ForecastProvider(load_scenario_base64(encoded), start, error)
    expected = reference.forecast("benchmark", 4, 240, 120, 10)

    for offset in (1000, 5000):
        provider = ForecastProvider(
            load_scenario_base64(encoded, offset), start, error, offset
        )
        assert provider.forecast("benchmark", 4 + offset, 240, 120, 10) == expected
        with pytest.raises(KeyError):
            provider.forecast("benchmark", 4, 240, 120, 10)


def test_forecast_uses_an_explicit_nearest_issue_index():
    scenario = load_test_scenario("04-gradual-region-shift.yaml")
    provider = ForecastProvider(scenario, datetime(2026, 1, 1, tzinfo=timezone.utc))

    before_half_step = provider.forecast("benchmark", 4, 24.999, 30, 10)
    at_half_step = provider.forecast("benchmark", 4, 25, 30, 10)

    assert before_half_step["issue_index"] == 2
    assert at_half_step["issue_index"] == 3


def test_amplitude_random_walk_has_requested_final_standard_deviation():
    error = ForecastError(amplitude_noise=0.4, seed=11)
    key = "scenario:counter:4:eu:12"

    values = error.amplitude_walk(key, 5)
    step_scale = 0.4 / 2

    assert values[0] == 0
    assert values[1] == pytest.approx(step_scale * error._standard_normal(f"{key}:1"))
    assert values[2] - values[1] == pytest.approx(
        step_scale * error._standard_normal(f"{key}:2")
    )
    assert error.distort(60, -0.25) == 45
    assert error.distort(60, -2) == 0


def test_phase_random_walk_is_shared_and_keeps_scenario_time_in_order():
    error = ForecastError(phase_noise=0.8, seed=3)
    key = "scenario:counter:4:12:phase"

    offsets = error.phase_walk(key, 5, 10)
    scenario_times = [lead * 10 + offset for lead, offset in enumerate(offsets)]

    assert offsets[0] == 0
    assert offsets[1] == pytest.approx(8 * error._symmetric_uniform(f"{key}:1"))
    assert offsets[2] - offsets[1] == pytest.approx(
        8 * error._symmetric_uniform(f"{key}:2")
    )
    assert all(later > earlier for earlier, later in zip(scenario_times, scenario_times[1:]))


def test_phase_walk_samples_all_regions_at_the_same_shifted_time():
    scenario = load_test_scenario("04-gradual-region-shift.yaml")
    error = ForecastError(phase_noise=0.8, seed=3)
    provider = ForecastProvider(scenario, datetime(2026, 1, 1, tzinfo=timezone.utc), error)

    result = provider.forecast("benchmark", 4, 120, 40, 10)

    for sample in result["samples"]:
        assert sample["rates"]["eu"] + sample["rates"]["us"] == pytest.approx(60)


@pytest.mark.parametrize(
    ("field", "value"),
    [
        ("amplitude_noise", -0.1),
        ("amplitude_noise", float("nan")),
        ("phase_noise", -0.1),
        ("phase_noise", 1),
        ("phase_noise", float("nan")),
    ],
)
def test_forecast_error_rejects_invalid_parameters(field, value):
    with pytest.raises(ValueError):
        ForecastError(**{field: value})


def test_parse_start_at_requires_timezone():
    try:
        parse_start_at("2026-01-01T12:00:00")
    except ValueError as error:
        assert "timezone" in str(error)
    else:
        raise AssertionError("timezone-free start was accepted")


def test_parse_start_at_requires_an_explicit_value():
    with pytest.raises(ValueError, match="required"):
        parse_start_at("")
