import io
import tarfile

import pytest
import yaml

from experiments.policy_revision import run_oracle_setup as campaign


def test_only_ninety_oracles_keep_reference_vm_pairing(monkeypatch):
    hosts = [f'192.0.2.{i}' for i in range(1, 11)]
    refs = {(s, 'oracle', r): ({'vm': hosts[(s + r) % 10]}, {}, None)
            for s, r in campaign.runner.blocks()}
    monkeypatch.setattr(campaign, 'references', lambda: refs)
    groups = campaign.assignments(hosts)
    runs = [run for group in groups.values() for run in group]
    assert len(runs) == len({run['name'] for run in runs}) == 90
    for host, group in groups.items():
        for run in group:
            assert run['variant'] == 'oracle'
            assert host == refs[run['scenario'], 'oracle', run['repetition']][0]['vm']


def test_source_uses_current_checkout(monkeypatch):
    monkeypatch.setattr(campaign.runner.revision, 'archive', lambda: b'current checkout')
    assert campaign.archive() == b'current checkout'


def test_runtime_verification_rejects_unrelated_changes():
    def bundle(files):
        out = io.BytesIO()
        with tarfile.open(fileobj=out, mode='w:gz') as archive:
            for name, value in files.items():
                member = tarfile.TarInfo(name)
                member.size = len(value)
                archive.addfile(member, io.BytesIO(value))
        return out.getvalue()
    old = bundle({'prototype/node.go': b'original', 'deploy/containernet/oracle_run.py': b'old'})
    permitted = bundle({'prototype/node.go': b'original', 'deploy/containernet/oracle_run.py': b'new'})
    changed = bundle({'prototype/node.go': b'changed', 'deploy/containernet/oracle_run.py': b'new'})
    campaign.verify_runtime(permitted, original=old)
    with pytest.raises(ValueError, match='only oracle executor'):
        campaign.verify_runtime(changed, original=old)
    with pytest.raises(ValueError, match='only oracle executor'):
        campaign.verify_runtime(old, original=old)
    campaign.verify_runtime(old, original=old, allow_identical=True)


def test_oracle_dry_plan_uses_current_sources_without_remote_calls(monkeypatch, tmp_path):
    machines = sorted({m['vm'] for m, _, _ in campaign.references().values()})
    inventory = tmp_path / 'vms.yaml'
    inventory.write_text(yaml.safe_dump({'vms': machines}))
    monkeypatch.setattr(campaign, 'RESULTS', tmp_path / 'results')
    monkeypatch.setattr(campaign.runner, 'remote', lambda *a, **k: pytest.fail('dry plan contacted a VM'))
    original_archive_function = campaign.runner.archive
    assert campaign.main(['--inventory', str(inventory), '--batch-id', 'test',
                          '--reference-collection', str(campaign.REFERENCE)]) == 0
    assert campaign.runner.archive is original_archive_function
    batch = tmp_path / 'results/test'
    assert len(list(batch.glob('scripts/*.sh'))) == 90
    assert campaign.runner.revision.archive_contents((batch / 'source.tar.gz').read_bytes()) == campaign.runner.revision.archive_contents(campaign.archive())
    for script in [*batch.glob('scripts/*.sh'), *batch.glob('shards/*.sh')]:
        assert '--reference-collection' in script.read_text()
