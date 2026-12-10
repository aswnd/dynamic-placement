import pytest

from experiments.analysis.stage3_outcomes import samples, summary
from experiments.analysis.evidence import RESULTS, policy_cohort, forecast_cohort
from experiments.analysis.forecast_repeated import summarize
from experiments.analysis.stage3_repeated import interval
from experiments.analysis.helpers import read_json


def test_summary_uses_offers_and_penalizes_failures():
    rows = [
        ("eu", 9, 0, "OK", 100.0),
        ("us", 9, 1, "OK", 1200.0),
        ("us", 9, 2, "DEADLINE_EXCEEDED", 30000.0),
    ]
    result = summary(rows)
    assert (
        result["offers"],
        result["failures"],
        result["over_250"],
        result["over_1s"],
        result["excess_ms"],
    ) == (3, 1, 2, 2, 30700.0)
    assert result["mean_ms"] == 10433.333
    assert result["p95_ms"] == 1200.0


def test_raw_samples_agree_with_selected_run_summary():
    if not (RESULTS/"stage3/placement/data").exists():
        pytest.skip("local Stage 3 runs unavailable")
    selected = policy_cohort()
    for scenario, policy in ((12, "reactive-free"), (9, "proactive-aware")):
        path = selected[scenario, policy, 1][2]
        measured = summary(list(samples(path)))
        published = read_json(path / "request-latency.json")
        assert measured["offers"] == published["offered_requests"]
        assert measured["over_250"] == published["above_250ms"]
        assert measured["over_1s"] == published["above_1s"]
        assert measured["mean_ms"] == pytest.approx(
            1000 * published["mean_latency_seconds_per_offered_request"], abs=0.001
        )


def test_forecast_comparison_preserves_five_seed_pairing():
    if not (RESULTS/'stage3/forecast/data').exists():
        pytest.skip('raw forecast evidence unavailable')
    references=policy_cohort()
    noisy=forecast_cohort(references)
    _,differences=summarize(noisy,references)
    metric='mean_latency_ms_per_offered_request'
    row=next(r for r in differences if r['scenario']==4 and r['policy']=='proactive-free'
             and r['amplitude_noise']==.4 and r['phase_noise']==0
             and r['reference']=='reactive-free' and r['metric']==metric)
    expected=interval([noisy[4,'proactive-free',.4,0.,seed][1][metric]
                       -references[4,'reactive-free',seed][1][metric] for seed in range(1,6)])
    for field,value in expected.items():
        assert row[field]==pytest.approx(value)
