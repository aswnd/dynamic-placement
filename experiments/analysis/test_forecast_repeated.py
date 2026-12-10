import pytest

from experiments.analysis import forecast_repeated as analysis


def test_missing_runs_are_not_promoted(tmp_path):
    with pytest.raises(ValueError, match='400 missing'):
        analysis.validate([tmp_path], {})


def test_paired_intervals_keep_seed_correspondence(monkeypatch):
    monkeypatch.setattr(analysis, 'SCENARIOS', (3,))
    monkeypatch.setattr(analysis, 'POLICIES', ('proactive-aware',))
    monkeypatch.setattr(analysis, 'ERRORS', ((.2, 0.),))
    selected, references = {}, {}
    for r in analysis.SEEDS:
        selected[3, 'proactive-aware', .2, 0., r] = ({}, {'latency': 100*r+2}, None)
        for p in ('proactive-aware', 'static', 'reactive-free', 'reactive-aware'):
            references[3, p, r] = ({}, {'latency': 100*r}, None)
    summaries, differences = analysis.summarize(selected, references)
    assert len(summaries) == 1 and len(differences) == 4
    for row in differences:
        assert row['mean'] == row['ci95_low'] == row['ci95_high'] == 2
