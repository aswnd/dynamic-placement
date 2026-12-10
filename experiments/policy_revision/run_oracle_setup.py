#!/usr/bin/env python3
from functools import lru_cache
import argparse
import io
import json
from pathlib import Path
import sys
import tarfile

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT))

from experiments.analysis.evidence import policy_cohort
from experiments.analysis.source_archives import observation_reference
from experiments.policy_revision import run_repeated as runner
from oracle.plan import plan

REFERENCE = ROOT / 'results/stage3/placement'
RESULTS = ROOT / 'results/containernet/oracle-setup'


@lru_cache(maxsize=1)
def references():
    return policy_cohort(REFERENCE)


def members(payload):
    with tarfile.open(fileobj=io.BytesIO(payload), mode='r:gz') as archive:
        return {m.name: archive.extractfile(m).read() for m in archive.getmembers() if m.isfile()}


def verify_runtime(payload, original, allow_identical=False):
    old, new = members(original), members(payload)
    changed = {name for name in old.keys() | new.keys() if old.get(name) != new.get(name)}
    if changed != {'deploy/containernet/oracle_run.py'} and not (allow_identical and not changed):
        raise ValueError(f'only oracle executor may differ from reference runtime: {sorted(changed)}')


def archive():
    return runner.revision.archive()


def assignments(machines, selected=None):
    groups = {host: [] for host in machines}
    for scenario, repetition in runner.blocks():
        reference, _, _ = references()[scenario, 'oracle', repetition]
        host = reference['vm']
        if host not in groups:
            raise ValueError('reference VM missing from inventory: ' + host)
        runs = [run for run in runner.revision.runs_for(scenario, repetition)
                if run['name'].startswith('P3-') and run['variant'] == 'oracle']
        groups[host].extend(run for run in runs if selected is None or run['name'] == selected)
    return groups


@lru_cache(maxsize=18)
def dynamic_plan(scenario_path, resolution):
    return plan(scenario_path, resolution, preposition=True)


prepare_original = runner.prepare_vm


def prepare_vm(host, index, runs, batch, known_hosts, offset_base):
    job = prepare_original(host, index, runs, batch, known_hosts, offset_base)
    for entry in job['entries']:
        path = job['directory'] / entry['run_id'] / 'manifest.json'
        record = json.loads(path.read_text())
        reference, _, directory = references()[record['scenario'], 'oracle', record['repetition']]
        if record['vm'] != reference['vm'] or record['trace_seed'] != reference['trace_seed']:
            raise ValueError('replacement lost reference VM/seed pairing')
        for name in ('source-scenario.yaml', 'scenario.yaml'):
            if (path.parent / name).read_bytes() != (directory / name).read_bytes():
                raise ValueError('replacement scenario differs from reference')
        record.update(reference_observation=observation_reference(directory),
                      setup_policy='relocate_after_configuration')
        path.write_text(json.dumps(record, indent=2) + '\n')
    return job


def main(argv=None):
    global REFERENCE
    args = list(sys.argv[1:] if argv is None else argv)
    parser = argparse.ArgumentParser(add_help=False)
    parser.add_argument('--reference-collection', type=Path, default=REFERENCE)
    parser.add_argument('--only')
    options, remaining = parser.parse_known_args(args)
    REFERENCE = options.reference_collection.expanduser().resolve()
    references.cache_clear()
    if options.only:
        if not options.only.endswith('-oracle'):
            parser.error('this campaign runs only the dynamic oracle')
        remaining += ['--only', options.only]
    overrides = dict(
        __file__=__file__, RESULTS=RESULTS, assignments=assignments,
        prepare_vm=prepare_vm, dynamic_plan=dynamic_plan,
        archive=archive,
        EXTRA_ARGUMENTS=('--reference-collection', str(REFERENCE)),
        PLAN_METADATA=dict(reference_collection=str(REFERENCE)),
        ENFORCE_REFERENCE_HOST=True,
    )
    previous = {name: getattr(runner, name) for name in overrides}
    try:
        for name, value in overrides.items():
            setattr(runner, name, value)
        return runner.main(remaining)
    finally:
        for name, value in previous.items():
            setattr(runner, name, value)


if __name__ == '__main__':
    raise SystemExit(main())
