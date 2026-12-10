import math
import pytest
from experiments.analysis import stage3_repeated as analysis


def test_interval_uses_independent_runs():
    result = analysis.interval([1, 2, 3, 4, 5])
    assert result['mean'] == 3
    assert result['sd'] == pytest.approx(math.sqrt(2.5))
    assert result['ci95_low'] == pytest.approx(1.0367568385)
    assert result['ci95_high'] == pytest.approx(4.9632431615)
    assert analysis.interval([2]*5)['ci95_low'] == 2
    with pytest.raises(ValueError):
        analysis.interval([1]*4)


def test_differences_preserve_pairing(monkeypatch):
    monkeypatch.setattr(analysis, 'SCENARIOS', (1,))
    monkeypatch.setattr(analysis, 'POLICIES', ('first','second'))
    selected = {}
    for seed in analysis.SEEDS:
        selected[1,'first',seed] = ({}, {'latency': 10*seed+2}, None)
        selected[1,'second',seed] = ({}, {'latency': 10*seed}, None)
    _, differences = analysis.summarize(selected)
    assert len(differences) == 1
    assert differences[0]['mean'] == 2
    assert differences[0]['ci95_low'] == differences[0]['ci95_high'] == 2


def test_missing_runs_cannot_be_promoted(tmp_path):
    with pytest.raises(ValueError, match='630 missing'):
        analysis.cohort([tmp_path])


def test_cohort_rejects_changed_scenarios_and_unpaired_seeds(monkeypatch, tmp_path):
    import json
    monkeypatch.setattr(analysis, 'SCENARIOS', (1,))
    monkeypatch.setattr(analysis, 'POLICIES', ('static', 'proactive-aware'))
    paths = []
    for policy in analysis.POLICIES:
        for seed in analysis.SEEDS:
            directory = tmp_path/'vm-01'/f'{policy}-{seed}'
            directory.mkdir(parents=True)
            manifest = dict(status='complete', scenario=1, variant=policy, repetition=seed,
                            trace_seed=f'seed-{seed}', vm='vm-01')
            (directory/'manifest.json').write_text(json.dumps(manifest))
            (directory/'audit.json').write_text('{"passed":true}')
            (directory/'invariant.txt').write_text('PASS: single active')
            (directory/'source-scenario.yaml').write_bytes(b'scenario')
            (directory/'request-latency.json').write_text(json.dumps(dict(
                offered_requests=100, mean_latency_seconds_per_offered_request=0.01,
                above_250ms=0, above_1s=0)))
            paths.append(directory/'manifest.json')
    assert len(analysis.cohort([tmp_path])) == 10
    original = paths[-1].read_text()
    scenario = paths[-1].parent / 'source-scenario.yaml'
    scenario.write_bytes(b'changed workload')
    with pytest.raises(ValueError, match='scenario changes'):
        analysis.cohort([tmp_path])
    scenario.write_bytes(b'scenario')
    changed = json.loads(original)
    changed['trace_seed'] = 'different seed'
    paths[-1].write_text(json.dumps(changed))
    with pytest.raises(ValueError, match='unpaired seed/VM'):
        analysis.cohort([tmp_path])
