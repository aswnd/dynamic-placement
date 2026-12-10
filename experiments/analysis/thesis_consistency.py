import csv
import json
import statistics
from collections import Counter
from datetime import datetime
from pathlib import Path

from performance import read_samples, _request_timings
from evidence import catalog as result_catalog, evidence
from clock_bounds import manifest_bound_ms

ROOT = Path(__file__).resolve().parents[2]


def read(path):
    return json.loads(path.read_text())


def records(path):
    with path.open(newline='') as source:
        return list(csv.DictReader(source))


def stamp(value):
    return datetime.fromisoformat(value.replace('Z', '+00:00')).timestamp()


def stage1_counts(catalog):
    historical_recovery = {'S1-16', 'S1-17', 'S1-18'}
    baseline = [r for r in catalog if r['experiment'].startswith('S1-')
                and r['experiment'][3:].isdigit() and int(r['experiment'][3:]) <= 31
                and r['experiment'] not in historical_recovery and r['kind'] == 'complete']
    audits = [p for r in baseline for p in evidence(r).rglob('audit.json')]
    invariants = [p for r in baseline for p in evidence(r).rglob('invariant.txt')]
    assert all(read(p)['passed'] for p in audits)
    assert all(p.read_text().startswith('PASS:') for p in invariants)
    recovery = read(ROOT / 'results/stage1/recovery-pause/analysis/summary.json')
    trials = recovery['trials']
    assert len(trials) == 9
    assert all(not t['invariant_audit']['violations'] and not t['invariant_audit']['inconclusive'] for t in trials)
    counts = Counter(r['experiment'] for r in baseline)
    counts.update('S1-R' + str(t['pause_seconds']) for t in trials)
    return {'runs': len(baseline) + len(trials), 'audit_reports': len(audits),
            'invariant_reports': len(invariants) + len(trials),
            'runs_by_experiment': dict(counts),
            'recovery_scope': 'Nine 1 MiB Containernet pause-sweep trials; execution/state-evidence invariant checks, no separate final hash-chain audits',
            'recovery_summary': 'results/stage1/recovery-pause/analysis/summary.json',
            'historical_recovery_excluded': sorted(historical_recovery)}


def main():
    catalog = result_catalog()
    report = {}
    report['stage1'] = stage1_counts(catalog)
    moves = []
    for r in catalog:
        if r['experiment'].startswith('S2-') and r['experiment'][3:].isdigit() and 12 <= int(r['experiment'][3:]) <= 22:
            stages = {s['stage']: float(s['duration_ms']) / 1000
                      for s in records(evidence(r) / 'relocation-stages.csv') if s['outcome'] == 'ok'}
            moves.append({'run_id': read(evidence(r) / 'manifest.json')['run_id'], 'path': str(evidence(r)),
                          'total_s': stages['total'], 'downtime_s': stages['downtime']})
    excluded = 'stage2-rerun-20260923T205029Z-S2-21-r02'
    frozen = [m for m in moves if m['run_id'] != excluded]
    means = lambda group: {k: statistics.mean(m[k] for m in group) for k in ('total_s', 'downtime_s')}
    assert len(moves) == 55 and len(frozen) == 54
    assert abs(means(frozen)['total_s'] - 7.206946191648148) < 1e-12
    assert abs(means(frozen)['downtime_s'] - 2.912493664388889) < 1e-12
    report['calibration'] = {'frozen_54': means(frozen), 'complete_55': means(moves),
                             'omitted_from_frozen_calibration': excluded, 'runs': moves}
    policy_runs = [evidence(r) for r in catalog
                   if r['experiment'] == 'placement' and r['kind'] == 'complete']
    assert len(policy_runs) == 630
    online = [r for run in policy_runs for file in [run / 'policy-relocations.csv']
              for r in records(file) if r['recommendation_id'] and r['status'] == 'complete']
    assert len(online) == 575
    report['online_move_means_s'] = {
        name: statistics.mean(float(r[column]) for r in online)
        for name, column in [('total', 'observed_total_seconds'), ('downtime', 'observed_downtime_seconds')]
    }
    report['s2_25_batches'] = dict(Counter(read(evidence(r) / 'manifest.json')['run_id'].split('-S2-25-')[0]
                                          for r in catalog if r['experiment'] == 'S2-25'))
    tails = []
    all_breakdowns = []
    for run in sorted(p for p in policy_runs if read(p / 'manifest.json')['variant'] == 'static'):
        samples = [r for f in (run / 'results').glob('*/*/*/samples.csv') for r in records(f)]
        slow = {r['request_id']: r for r in samples if r['status'] == 'OK' and float(r['latency_ms']) > 1000}
        matched = [r for r in records(run / 'latency-breakdown.csv') if r['request_id'] in slow]
        assert len(matched) == len(slow) == read(run / 'request-latency.json')['above_1s']
        all_breakdowns.extend(matched)
        tails.append({'scenario': read(run / 'manifest.json')['scenario'], 'above_1s': len(slow),
                      'with_cache_miss': sum(int(r['placement_cache_misses']) > 0 for r in matched),
                      'scheduled_s': [float(r['scheduled_at_s']) for r in slow.values()]})
    report['static_tail'] = {'by_scenario': tails, 'above_1s': len(all_breakdowns),
                            'with_cache_miss': sum(int(r['placement_cache_misses']) > 0 for r in all_breakdowns),
                            'mean_segments_ms': {k: statistics.mean(float(r[k]) for r in all_breakdowns)
                                                for k in ('ingress_duration_ms', 'routing_duration_ms',
                                                          'placement_lookup_duration_ms', 'execution_persistence_duration_ms')}}
    report['policy_tails'] = {policy: {
        'offers': sum(read(p / 'request-latency.json')['offered_requests'] for p in policy_runs if read(p / 'manifest.json')['variant'] == policy),
        'above_1s': sum(read(p / 'request-latency.json')['above_1s'] for p in policy_runs if read(p / 'manifest.json')['variant'] == policy),
    } for policy in ('static', 'proactive-aware')}
    report['reference_timing'] = []
    ingress = {'read': [], 'write': []}
    for r in catalog:
        if r['experiment'] not in ('S2-02', 'S2-13'):
            continue
        run = evidence(r)
        m = read(run / 'measurements.json')
        clock_bound = manifest_bound_ms(read(run / 'manifest.json'))
        stage = next(s for s in records(run / 'relocation-stages.csv') if s['stage'] == 'downtime')
        end = stamp(stage['time'])
        duration = float(stage['duration_ms']) / 1000
        report['reference_timing'].append({
            'path': str(evidence(r)), 'node_downtime_s': duration,
            'client_interruption_s': m['application_interruption_ms'] / 1000,
            'last_response_after_downtime_start_s': stamp(m['last_success_before_cutover_at']) - (end - duration),
            'first_target_response_after_downtime_end_s': stamp(m['first_target_success_at']) - end,
            'per_host_clock_bound_ms': clock_bound,
        })
        if r['experiment'] == 'S2-02':
            samples = read_samples((run / 'loadgen-traffic').rglob('samples.csv'))
            # The command-start boundary is also saved in the before/during window.
            window = read(run / 'request-windows.json')['during']
            start = window['analysis_window']['start_s']
            stop = window['analysis_window']['end_s']
            selected = [s for s in samples if start <= float(s['scheduled_at_s']) < stop]
            timings = _request_timings((run / 'node-logs').glob('*.jsonl'), selected,
                                       clock_bound)
            for t in timings.values():
                if t['complete']:
                    ingress[t['method']].append(t['ingress_duration_ms'])
    report['drain_during_ingress'] = {method: {'matched': len(values), 'mean_ms': statistics.mean(values),
                                             'maximum_ms': max(values), 'over_100ms': sum(v > 100 for v in values)}
                                         for method, values in ingress.items()}
    target = ROOT / 'results/consistency-evidence.json'
    target.write_text(json.dumps(report, indent=2) + '\n')
    print(f'Wrote {target}')
    print(json.dumps({k: v for k, v in report.items() if k in ('stage1', 'policy_tails', 'drain_during_ingress')}, indent=2))
    print('Static tail means:', report['static_tail']['mean_segments_ms'])
    print('Static tail cache misses:', report['static_tail']['with_cache_miss'])


if __name__ == '__main__':
    main()
