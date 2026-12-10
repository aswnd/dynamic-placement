from __future__ import annotations
import argparse
import json
from collections import Counter

from experiments.analysis.evidence import RESULTS, ROOT, catalog, collection, policy_cohort, forecast_cohort


def validate(requests=False):
    rows = catalog()
    keys = [(r['collection'], r['observation']) for r in rows]
    if len(set(keys)) != len(keys):
        raise ValueError('Duplicate catalog observation')
    indexed = set()
    physical_files = set()
    count = 0
    for path in sorted(RESULTS.rglob('collection.json')):
        directory = path.parent
        payload = collection(directory)
        for observation in payload['observations']:
            indexed.add((str(directory.relative_to(ROOT)), observation['id']))
            for role, entry in observation['files'].items():
                target = directory / entry['file']
                if not target.resolve().is_relative_to(directory.resolve()):
                    raise ValueError(f'Artifact escapes collection: {target}')
                if target.is_symlink() or not target.is_file() or target.stat().st_size != entry['bytes']:
                    raise ValueError(f'Missing or changed artifact: {target}')
                physical_files.add(target)
                count += 1
        print(f'Validated {directory.relative_to(RESULTS)}: {len(payload["observations"])} observations', flush=True)
    if indexed != set(keys):
        raise ValueError('Catalog differs from collection indexes')
    actual = {p for p in RESULTS.rglob('*') if p.is_file() and 'data' in p.relative_to(RESULTS).parts}
    if actual != physical_files:
        raise ValueError(f'Unindexed or missing data: {actual ^ physical_files}')
    if any(p.is_symlink() for p in RESULTS.rglob('*')):
        raise ValueError('Results contain symlinks')
    if any(p.is_dir() and p.name.startswith('run-') for p in RESULTS.rglob('*')):
        raise ValueError('Results contain per-run directories')
    if any(r['kind'].startswith('historical') or r['experiment'] in ('S1-16','S1-17','S1-18','S2-23') for r in rows):
        raise ValueError('Superseded evidence in catalog')
    policies = policy_cohort()
    forecasts = forecast_cohort(policies)
    with (RESULTS/'network/wan/samples.csv').open(newline='') as handle:
        import csv
        for row in csv.DictReader(handle):
            if not (ROOT/row['raw_file']).is_file():
                raise ValueError(f'Missing bandwidth evidence: {row["raw_file"]}')
    if requests:
        from experiments.analysis.forecast_thesis import verify_measurements
        for index, (_, _, directory) in enumerate([*policies.values(), *forecasts.values()], 1):
            verify_measurements(directory)
            if index % 100 == 0:
                print(f'Recomputed raw request metrics: {index}/1030', flush=True)
    print(f'Validated {len(rows)} observations, {count} artifact references, {len(physical_files)} files; '
          f'{len(policies)} policy and {len(forecasts)} forecast observations.')
    print(dict(Counter(r['kind'] for r in rows)))


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--requests', action='store_true', help='Recompute all policy/forecast request means and threshold counts')
    args = parser.parse_args()
    validate(args.requests)
