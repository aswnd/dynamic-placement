import itertools

from experiments.analysis import forecast_repeated
from experiments.stage4 import hetzner_forecast, run_all


def test_schedule_matches_the_analyzed_400_run_matrix():
    specs = hetzner_forecast.specs()
    schedule = run_all.schedule()
    assert len(schedule) == len(set(schedule)) == 400
    assert set(schedule) == set(specs)
    actual = {
        (s.scenario_number, s.variant, (s.amplitude_noise, s.phase_noise), s.forecast_seed)
        for s in specs.values()
    }
    expected = set(itertools.product(
        forecast_repeated.SCENARIOS, forecast_repeated.POLICIES,
        forecast_repeated.ERRORS, forecast_repeated.SEEDS,
    ))
    assert actual == expected


def test_entry_point_forwards_to_reference_paired_campaign(monkeypatch):
    from experiments.policy_revision import run_forecast_repeated

    calls = []
    monkeypatch.setattr(run_forecast_repeated, "main", lambda args: calls.append(args) or 0)
    assert run_all.main(["--inventory", "vms.yaml"]) == 0
    assert calls == [["--inventory", "vms.yaml"]]
