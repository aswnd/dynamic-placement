import argparse
from datetime import datetime
import json
from pathlib import Path

from experiments.analysis import stage3_repeated as base
from experiments.analysis.evidence import policy_cohort
from experiments.analysis.source_archives import observation_reference


def replacement_cohort(reference_batches, replacement_batches, reference_collection=None):
    selected = base.cohort(reference_batches) if reference_batches else policy_cohort(reference_collection)
    expected = {(s, 'oracle', r) for s in base.SCENARIOS for r in base.SEEDS}
    replaced = set()
    for batch in replacement_batches:
        for path in sorted(batch.glob('vm-*/*/manifest.json')):
            m = base.read(path)
            if m.get('status') != 'complete':
                continue
            key = m['scenario'], m['variant'], m['repetition']
            if key not in expected or key in replaced:
                raise ValueError(f'unexpected or duplicate replacement: {key}')
            old, _, old_dir = selected[key]
            directory = path.parent
            if reference_batches:
                if Path(m['replaces_manifest']).resolve() != (old_dir / 'manifest.json').resolve():
                    raise ValueError('replacement points to another reference')
            elif m.get('reference_observation') != observation_reference(old_dir):
                raise ValueError('replacement points to another reference observation')
            for field in ('vm', 'trace_seed'):
                if m[field] != old[field]:
                    raise ValueError('unpaired replacement: ' + field)
            if m.get('setup_policy') != 'relocate_after_configuration':
                raise ValueError('replacement must enable setup relocation')
            for name in ('source-scenario.yaml', 'scenario.yaml'):
                if (directory / name).read_bytes() != (old_dir / name).read_bytes():
                    raise ValueError('replacement scenario differs from reference')
            if not base.read(directory / 'audit.json')['passed'] or not (directory / 'invariant.txt').read_text().startswith('PASS:'):
                raise ValueError('replacement failed correctness checks')
            evaluation = base.read(directory / 'runs' / m['run_id'] / 'oracle-evaluation.json')
            plan = base.read(directory / 'oracle-plan.json')
            if evaluation['plan'] != plan or plan['schema_version'] != 3:
                raise ValueError('measured oracle plan mismatch')
            planned = sum(len(p['moves']) + len(p['setup_moves']) for p in plan['paths'])
            actual = evaluation['relocations']
            if len(actual) != planned or any(move['returncode'] for move in actual):
                raise ValueError('oracle moves incomplete or failed')
            start = datetime.fromisoformat(m['start_at'])
            if any(datetime.fromisoformat(move['completed_at']) >= start for move in actual if move.get('phase') == 'setup'):
                raise ValueError('setup move crossed traffic boundary')
            measurement = base.read(directory / 'request-latency.json')
            offers = measurement['offered_requests']
            if offers <= 0:
                raise ValueError('replacement has no offers')
            metrics = {
                'mean_latency_ms_per_offered_request': 1000 * measurement['mean_latency_seconds_per_offered_request'],
                'fraction_above_250ms': measurement['above_250ms'] / offers,
                'fraction_above_1s': measurement['above_1s'] / offers,
            }
            selected[key] = m, metrics, directory
            replaced.add(key)
    if replaced != expected:
        raise ValueError(f'need exactly 90 replacements; found {len(replaced)}')
    return selected


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('batches', type=Path, nargs='+')
    references = parser.add_mutually_exclusive_group()
    references.add_argument('--reference-batches', type=Path, nargs='+')
    references.add_argument('--reference-collection', type=Path)
    parser.add_argument('--output', type=Path, required=True)
    args = parser.parse_args()
    selected = replacement_cohort(args.reference_batches, args.batches, args.reference_collection)
    summaries, differences = base.summarize(selected)
    args.output.mkdir(parents=True, exist_ok=False)
    base.write_csv(args.output / 'policy-confidence-intervals.csv', summaries)
    base.write_csv(args.output / 'paired-differences.csv', differences)
    (args.output / 'cohort.json').write_text(json.dumps({
        'executions': 630, 'oracle_replacements': 90,
        'setup_policy': 'relocate_after_configuration',
        'manifests': [str(d / 'manifest.json') for _, _, d in selected.values()],
    }, indent=2) + '\n')
    print(f'Validated 90 replacements and 540 retained policy runs: {args.output}')


if __name__ == '__main__':
    main()
