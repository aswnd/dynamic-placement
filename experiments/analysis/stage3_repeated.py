from __future__ import annotations

import argparse
import csv
import itertools
import json
import math
import statistics
from pathlib import Path

POLICIES = ('static', 'fixed-oracle', 'reactive-free', 'reactive-aware',
            'proactive-free', 'proactive-aware', 'oracle')
SCENARIOS = tuple(n for n in range(1, 20) if n != 10)
SEEDS = (1, 2, 3, 4, 5)
# Two-sided Student t critical value, 95% confidence, 5 - 1 degrees of freedom.
T_95_DF4 = 2.7764451051977987


def interval(values):
    if len(values) != 5 or not all(math.isfinite(v) for v in values):
        raise ValueError('each interval requires five finite run-level values')
    mean = statistics.mean(values)
    sd = statistics.stdev(values)
    margin = T_95_DF4 * sd / math.sqrt(5)
    return dict(n=5, mean=mean, sd=sd, ci95_low=mean-margin, ci95_high=mean+margin)


def read(path):
    return json.loads(path.read_text())


def cohort(batches):
    selected = {}
    for batch in batches:
        for path in sorted(batch.glob('vm-*/*/manifest.json')):
            manifest = read(path)
            if manifest.get('status') != 'complete':
                continue
            key = (manifest['scenario'], manifest['variant'], manifest['repetition'])
            if key in selected:
                raise ValueError(f'duplicate completed configuration: {key}')
            directory = path.parent
            if not read(directory/'audit.json').get('passed'):
                raise ValueError(f'audit failed: {directory}')
            if not (directory/'invariant.txt').read_text().startswith('PASS:'):
                raise ValueError(f'invariant failed: {directory}')
            measurement = read(directory/'request-latency.json')
            offers = measurement['offered_requests']
            if offers <= 0:
                raise ValueError(f'no offered requests: {directory}')
            selected[key] = (manifest, {
                'mean_latency_ms_per_offered_request': 1000 * measurement['mean_latency_seconds_per_offered_request'],
                'fraction_above_250ms': measurement['above_250ms'] / offers,
                'fraction_above_1s': measurement['above_1s'] / offers,
            }, directory)
    expected = set(itertools.product(SCENARIOS, POLICIES, SEEDS))
    if set(selected) != expected:
        raise ValueError(f'incomplete cohort: {len(expected-set(selected))} missing, {len(set(selected)-expected)} unexpected')
    for scenario in SCENARIOS:
        scenarios = {(selected[scenario,p,r][2] / 'source-scenario.yaml').read_bytes() for p in POLICIES for r in SEEDS}
        if len(scenarios) != 1:
            raise ValueError(f'scenario changes across repetitions: {scenario}')
        trace_seeds = []
        for repetition in SEEDS:
            manifests = [selected[scenario,p,repetition][0] for p in POLICIES]
            seeds = {m['trace_seed'] for m in manifests}
            if len(seeds) != 1 or len({m['vm'] for m in manifests}) != 1:
                raise ValueError(f'unpaired seed/VM block: {scenario}, {repetition}')
            trace_seeds.extend(seeds)
        if len(set(trace_seeds)) != 5:
            raise ValueError(f'repeated trace seed: {scenario}')
    return selected


def summarize(selected):
    summaries, differences = [], []
    for scenario in SCENARIOS:
        metrics = selected[scenario, POLICIES[0], 1][1].keys()
        for metric in metrics:
            for policy in POLICIES:
                values = [selected[scenario,policy,r][1][metric] for r in SEEDS]
                summaries.append(dict(scenario=scenario, policy=policy, metric=metric, **interval(values)))
            for first, second in itertools.combinations(POLICIES, 2):
                values = [selected[scenario,first,r][1][metric] - selected[scenario,second,r][1][metric] for r in SEEDS]
                differences.append(dict(scenario=scenario, first=first, second=second,
                                        metric=metric, **interval(values)))
    return summaries, differences


def write_csv(path, rows):
    with path.open('w', newline='') as handle:
        writer = csv.DictWriter(handle, fieldnames=list(rows[0]), lineterminator='\n')
        writer.writeheader()
        writer.writerows(rows)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('batches', type=Path, nargs='+')
    parser.add_argument('--output', type=Path, required=True)
    args = parser.parse_args()
    selected = cohort(args.batches)
    summaries, differences = summarize(selected)
    args.output.mkdir(parents=True, exist_ok=False)
    write_csv(args.output/'policy-confidence-intervals.csv', summaries)
    write_csv(args.output/'paired-differences.csv', differences)
    (args.output/'cohort.json').write_text(json.dumps({
        'executions': len(selected), 'confidence_level': 0.95,
        'method': 'Student t interval across five independent seed-level observations; df=4',
        'pairing': 'within scenario and seed; differences are first minus second',
        'multiplicity': 'pointwise intervals, not adjusted for multiple comparisons',
        'failure_cost_seconds': 30,
        'manifests': [str(d/'manifest.json') for _, _, d in selected.values()],
    }, indent=2)+'\n')
    print(f'Validated {len(selected)} new executions; reports: {args.output}')


if __name__ == '__main__':
    main()
