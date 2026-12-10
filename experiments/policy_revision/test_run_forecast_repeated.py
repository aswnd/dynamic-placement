import json
from collections import Counter
from pathlib import Path

import pytest
import yaml

from experiments.policy_revision import run_forecast_repeated as campaign


def test_all_400_settings_match_perfect_reference_vm_and_seed():
    references = campaign.references()
    machines = sorted({m['vm'] for m, _, _ in references.values()})
    groups = campaign.assignments(machines)
    runs = [r for group in groups.values() for r in group]
    assert len(runs) == len({r['name'] for r in runs}) == 400
    assert Counter(r['repetition'] for r in runs) == {i: 80 for i in range(1, 6)}
    for host, group in groups.items():
        for run in group:
            m = references[run['scenario'], run['variant'], run['repetition']][0]
            assert m['vm'] == host
            assert m['trace_seed'] == f"policy-repeated-s{run['scenario']:02d}-r{run['repetition']:02d}"
        for first, second in zip(group[::2], group[1::2]):
            assert first['variant'] != second['variant']
            assert (first['scenario'], first['repetition'], first['amplitude_noise'], first['phase_noise']) == (
                second['scenario'], second['repetition'], second['amplitude_noise'], second['phase_noise'])


def test_noise_and_error_seeds_reach_remote_plan(monkeypatch, tmp_path):
    references = campaign.references()
    machines = sorted({m['vm'] for m, _, _ in references.values()})
    host, runs = next(iter(campaign.assignments(machines).items()))
    transfers = []
    monkeypatch.setattr(campaign, 'remote', lambda *args, data=None: transfers.append(data))
    (tmp_path / 'source.tar.gz').write_bytes(campaign.archive())
    job = campaign.prepare_vm(host, 0, runs, tmp_path, None, 1000000)
    for run, entry in zip(runs, job['entries']):
        assert entry['amplitude_noise'] == run['amplitude_noise']
        assert entry['phase_noise'] == run['phase_noise']
        assert entry['error_seed'] == run['repetition']
        assert entry['placement_policy'] == 'proactive'
        manifest = json.loads((job['directory'] / entry['run_id'] / 'manifest.json').read_text())
        reference = manifest['perfect_reference_observation']
        collection = json.loads((Path(reference['collection']) / 'collection.json').read_text())
        assert reference['observation'] in {o['id'] for o in collection['observations']}
    assert json.loads(transfers[-1])['runs'] == job['entries']


def test_source_uses_current_checkout(monkeypatch):
    monkeypatch.setattr(campaign.revision, 'archive', lambda: b'current checkout')
    assert campaign.archive() == b'current checkout'


def test_dry_plan_propagates_reference_locations(monkeypatch, tmp_path):
    machines = sorted({m['vm'] for m, _, _ in campaign.references().values()})
    inventory = tmp_path / 'vms.yaml'
    inventory.write_text(yaml.safe_dump({'vms': machines}))
    monkeypatch.setattr(campaign, 'RESULTS', tmp_path / 'results')
    monkeypatch.setattr(campaign, 'remote', lambda *a, **k: pytest.fail('dry plan contacted a VM'))
    assert campaign.main(['--inventory', str(inventory), '--batch-id', 'test',
                          '--reference-collection', str(campaign.REFERENCE)]) == 0
    batch = tmp_path / 'results/test'
    for script in [*batch.glob('scripts/*.sh'), *batch.glob('shards/*.sh')]:
        assert '--reference-collection' in script.read_text()
    assert len(list(batch.glob('scripts/*.sh'))) == 400
    assert campaign.revision.archive_contents((batch / 'source.tar.gz').read_bytes()) == campaign.revision.archive_contents(campaign.archive())
