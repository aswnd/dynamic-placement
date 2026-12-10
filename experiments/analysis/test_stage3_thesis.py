import csv
import json

import pytest

from experiments.analysis.stage3_thesis import samples, quantile


def test_samples_align_scheduled_time_and_penalize_fast_failures(tmp_path):
    folder = tmp_path / 'results' / 'scenario' / 'us' / 'run'
    folder.mkdir(parents=True)
    (folder / 'metadata.json').write_text(json.dumps({'actual_start_utc': '2026-10-24T00:00:02+00:00'}))
    with (folder / 'samples.csv').open('w', newline='') as f:
        w = csv.DictWriter(f, ['object_id', 'scheduled_at_s', 'status', 'latency_ms'])
        w.writeheader()
        w.writerows([
            dict(object_id=103, scheduled_at_s=5, status='OK', latency_ms=4),
            dict(object_id=103, scheduled_at_s=6, status='UNAVAILABLE', latency_ms=1),
            dict(object_id=103, scheduled_at_s=7, status='DROPPED', latency_ms=''),
        ])
    rows = list(samples(tmp_path, {'start_at': '2026-10-24T00:00:00+00:00', 'object_id_offset': 100}))
    assert rows == [('us', 3, 7., 'OK', 4.), ('us', 3, 8., 'UNAVAILABLE', 30000.), ('us', 3, 9., 'DROPPED', 30000.)]


def test_run_quantile_is_not_interpolated():
    assert quantile([1, 2, 3, 100], .95) == 100


def test_generated_cohort_conserves_offers_and_moves():
    from experiments.analysis.stage3_thesis import OUT
    evidence = OUT / 'stage3-repeated-evidence.json'
    if not evidence.exists():
        pytest.skip('local generated evidence is unavailable')
    report = json.loads(evidence.read_text())
    rows = list(csv.DictReader((OUT / 'stage3-repeated-runs.csv').open()))
    assert len(rows) == 630
    assert sum(int(r['offers']) for r in rows) == sum(report['status_counts'].values())
    assert len({(r['scenario'], r['policy'], r['seed']) for r in rows}) == 630
    for policy, metrics in report['policies'].items():
        selected = [r for r in rows if r['policy'] == policy]
        assert len(selected) == 90
        for field in ('offers', 'failed', 'moves', 'above_1s'):
            assert sum(int(r[field]) for r in selected) == metrics[field]
