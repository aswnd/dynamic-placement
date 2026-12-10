from pathlib import Path
import argparse
import itertools
import json

from experiments.analysis.stage3_repeated import cohort, interval, write_csv
from experiments.analysis.evidence import policy_cohort

SCENARIOS = (3, 4, 12, 15, 17)
POLICIES = ('proactive-free', 'proactive-aware')
ERRORS = ((.2, 0.), (.4, 0.), (.8, 0.), (0., .2), (0., .4), (0., .8), (.2, .2), (.4, .4))
SEEDS = (1, 2, 3, 4, 5)


def validate(batches, references):
    selected = {}
    for batch in batches:
        for path in sorted(batch.glob('vm-*/*/manifest.json')):
            m = json.loads(path.read_text())
            if m.get('status') != 'complete':
                continue
            key = (m['scenario'], m['variant'], m['amplitude_noise'], m['phase_noise'], m['repetition'])
            if key in selected:
                raise ValueError(f'duplicate completed configuration: {key}')
            baseline, _, reference_path = references[m['scenario'], m['variant'], m['repetition']]
            for field in ('trace_seed', 'vm'):
                if m[field] != baseline[field]:
                    raise ValueError(f'unpaired {field}: {path}')
            d = path.parent
            if (d / 'source-scenario.yaml').read_bytes() != (reference_path / 'source-scenario.yaml').read_bytes():
                raise ValueError(f'unpaired scenario: {path}')
            if not json.loads((d / 'audit.json').read_text()).get('passed') or not (d / 'invariant.txt').read_text().startswith('PASS:'):
                raise ValueError(f'audit/invariant failure: {path}')
            measurement = json.loads((d / 'request-latency.json').read_text())
            offers = measurement['offered_requests']
            if offers <= 0:
                raise ValueError(f'no offered requests: {path}')
            selected[key] = (m, {
                'mean_latency_ms_per_offered_request': measurement['mean_latency_seconds_per_offered_request'] * 1000,
                'fraction_above_250ms': measurement['above_250ms'] / offers,
                'fraction_above_1s': measurement['above_1s'] / offers,
            }, d)
    expected = {(s, p, a, b, r) for s, p, (a, b), r in itertools.product(SCENARIOS, POLICIES, ERRORS, SEEDS)}
    if set(selected) != expected:
        raise ValueError(f'incomplete forecast cohort: {len(expected-set(selected))} missing, {len(set(selected)-expected)} unexpected')
    return selected


def summarize(selected, references):
    summaries, differences = [], []
    for scenario, policy, (amplitude, phase) in itertools.product(SCENARIOS, POLICIES, ERRORS):
        for metric in selected[scenario, policy, amplitude, phase, 1][1]:
            values = [selected[scenario, policy, amplitude, phase, r][1][metric] for r in SEEDS]
            fields = dict(scenario=scenario, policy=policy, amplitude_noise=amplitude, phase_noise=phase, metric=metric)
            summaries.append(dict(**fields, **interval(values)))
            for reference in (policy, 'static', 'reactive-free', 'reactive-aware'):
                paired = [value - references[scenario, reference, r][1][metric] for r, value in zip(SEEDS, values)]
                differences.append(dict(**fields, reference=reference, **interval(paired)))
    return summaries, differences


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('batches', type=Path, nargs='+')
    references = parser.add_mutually_exclusive_group()
    references.add_argument('--policy-batches', type=Path, nargs='+')
    references.add_argument('--reference-collection', type=Path)
    parser.add_argument('--output', type=Path, required=True)
    args = parser.parse_args()
    references = cohort(args.policy_batches) if args.policy_batches else policy_cohort(args.reference_collection)
    selected = validate(args.batches, references)
    summaries, differences = summarize(selected, references)
    args.output.mkdir(parents=True, exist_ok=False)
    write_csv(args.output / 'forecast-confidence-intervals.csv', summaries)
    write_csv(args.output / 'paired-differences.csv', differences)
    (args.output / 'cohort.json').write_text(json.dumps(dict(
        executions=len(selected), reference_executions=len(references),
        method='Pointwise 95% Student t intervals across five seed-level values, df=4; no multiplicity adjustment',
        pairing='Noisy minus reference, matched scenario, request seed and VM; forecast-error seed equals repetition',
        failure_cost_seconds=30,
        manifests=[str(d / 'manifest.json') for _, _, d in selected.values()],
        reference_manifests=[str(d / 'manifest.json') for _, _, d in references.values()],
    ), indent=2) + '\n')
    print(f'Validated {len(selected)} noisy executions; reports: {args.output}')


if __name__ == '__main__':
    main()
