#!/usr/bin/env python3
from __future__ import annotations

import argparse
from collections import Counter
import csv
from dataclasses import asdict
from datetime import datetime
import hashlib
import json
from pathlib import Path
import random
import statistics
import struct

from helpers import json_records, linear_percentile
from evidence import observations
from invariant_check import check_invariant
from performance import summarize_client
from relocation_logs import parse_records, write_csv

ROOT = Path(__file__).resolve().parents[2]
DEFAULT = ROOT / 'results/stage2/eager-handover'
EAGER = 'release-then-assign-eager'


def stamp(value):
    return datetime.fromisoformat(value.replace('Z', '+00:00')).timestamp()


def one(values):
    values = list(values)
    if len(values) != 1:
        raise ValueError(f'Expected one record, got {len(values)}')
    return values[0]


def client_endpoints(rows, origin, commit, target_ids):
    successful = [(origin + float(r['completed_at_s']), r['request_id'])
                  for r in rows if r['status'] == 'OK']
    last = max(t for t, _ in successful if t <= commit)
    first = min(t for t, request in successful if request in target_ids)
    if first <= last:
        raise ValueError('Invalid client-observed completion gap endpoints')
    return last, first


def extract(directory, entry, output, source=None):
    run = source if source is not None else directory / entry['run_id']
    relocation = json.loads((run / 'relocation.json').read_text())
    if relocation['returncode'] or not relocation.get('ten_seconds_target_success'):
        raise ValueError('Relocation/service-window failure: ' + str(run))
    sample = one(run.glob('results/eager_reference/us/*/samples.csv'))
    metadata = json.loads(sample.with_name('metadata.json').read_text())
    origin = stamp(metadata['actual_start_utc'])
    rows = list(csv.DictReader(sample.open()))
    logs = sorted(run.glob('node-*/service.log'))
    if len(logs) != 3:
        raise ValueError('Missing regional node logs')
    records = list(json_records(logs))
    stages = [r for r in records if r.get('event') == 'relocation_stage' and r.get('phase') == 'end']
    total = one(r for r in stages if r['stage'] == 'total')
    if total['mode'] != entry['mode'] or total['outcome'] != 'ok':
        raise ValueError('Mechanism/outcome mismatch')
    obj = total['object_id']
    stages = [r for r in stages if r['operation_id'] == total['operation_id']]
    if any(r['outcome'] != 'ok' for r in stages):
        raise ValueError('Failed relocation stage')
    def stage(name):
        return one(r for r in stages if r['stage'] == name)
    def duration(name):
        return stage(name)['duration_ns'] / 1e9
    if entry['mode'] == EAGER:
        notification = stage('prepare_target')
        if notification.get('local_fallback'):
            raise ValueError('Eager target notification used local fallback')
    ready = one(r for r in records if r.get('event') == 'activation_ready'
                and r.get('runtime_id') == 'RT-ASH-1' and r.get('object_id') == obj
                and r.get('outcome') == 'ok')
    commit = stamp(stage('commit')['time'])
    target_ids = {r['request_id'] for r in records if r.get('event') == 'object_execution'
                  and r.get('phase') == 'end' and r.get('outcome') == 'ok'
                  and r.get('serving_runtime_id') == 'RT-ASH-1' and r.get('object_id') == obj}
    last, first = client_endpoints(rows, origin, commit, target_ids)
    invariant = asdict(check_invariant(logs, sorted(run.glob('results/*/*/*/samples.csv')), 0))
    with (output / (entry['run_id'] + '-stages.csv')).open('w') as f:
        write_csv(parse_records(logs), f)
    schedule = sorted(rows, key=lambda r: float(r['scheduled_at_s']))
    # Reconstruct the frozen load generator's seeded method and request-ID trace.
    seed_material = f'eager_reference:us:{entry["seed"]}'.encode()
    randomizer = random.Random(int.from_bytes(hashlib.sha256(seed_material).digest()[:8], 'big'))
    for ordinal, row in enumerate(schedule):
        method = 'read' if randomizer.random() < .8 else 'write'
        request_id = hashlib.sha256(seed_material + b':relocation-object:us:request' + struct.pack('>Q',ordinal)).digest()[:16].hex()
        if row['method'] != method or row['request_id'] != request_id:
            raise ValueError('Observed trace does not match the planned seed')
    expected = [round(i * .02, 6) for i in range(1, len(schedule)+1)]
    if [float(r['scheduled_at_s']) for r in schedule] != expected:
        raise ValueError('Missing/duplicate scheduled requests')
    setup = one(run.glob('results/*/eu/setup/samples.csv'))
    setup_rows = list(csv.DictReader(setup.open()))
    if len(setup_rows) != 1 or setup_rows[0]['status'] != 'OK':
        raise ValueError('Invalid setup write')
    windows = {
        'pre_command': summarize_client([sample], 0, 10),
        'command_to_first_target': summarize_client([sample],stamp(relocation['started_at'])-origin,first-origin),
        'ten_seconds_after_first_target': summarize_client([sample],first-origin,first-origin+10),
    }
    (output / (entry['run_id'] + '-windows.json')).write_text(json.dumps(windows,indent=2)+'\n')
    writes_pre = sum(r['method']=='write' and r['status']=='OK' and float(r['scheduled_at_s']) < 10 for r in rows)
    ready_time = stamp(ready['time'])
    if entry['mode']=='precopy':
        baseline = one(r for r in records if r.get('event')=='precopy_target_stage'
                       and r.get('stage')=='download_garage_baseline' and r.get('phase')=='end')
    else:
        baseline = one(r for r in records if r.get('event')=='recovery_garage'
                       and r.get('stage')=='download_completed_source' and r.get('phase')=='end'
                       and r.get('recovery_id')==ready['recovery_id'])
    if baseline['outcome'] != 'ok':
        raise ValueError('Baseline download failed')
    result = dict(run_id=entry['run_id'],vm=entry.get('vm', directory.name),mode=entry['mode'],seed=entry['seed'],
        object_id=obj,operation_id=total['operation_id'],
        client_interruption_s=first-last,node_downtime_s=duration('downtime'),
        command_s=stamp(relocation['completed_at'])-stamp(relocation['started_at']),
        command_to_ready_s=ready_time-stamp(relocation['started_at']),
        commit_to_ready_s=ready_time-commit,target_startup_s=ready['duration_ns']/1e9,
        commit_to_startup_s=ready_time-commit-ready['duration_ns']/1e9,
        final_upload_s=duration('drain_upload'),baseline_download_s=baseline['duration_ns']/1e9,
        catchup_s=duration('precopy_catchup') if entry['mode']=='precopy' else None,
        source_preparation_s=(stamp(stage('mark_draining')['time'])-duration('mark_draining'))-
                             (stamp(total['time'])-duration('total')),
        last_success_before_commit_at=last,first_target_success_at=first,commit_at=commit,
        offered=len(rows),successful=sum(r['status']=='OK' for r in rows),
        statuses=dict(Counter(r['status'] for r in rows)),
        successful_writes=sum(r['status']=='OK' and r['method']=='write' for r in rows),
        scheduled_duration_s=float(schedule[-1]['scheduled_at_s']),
        pre_command_write_rps=writes_pre/10,pre_command_mutation_kib_s=writes_pre*4/10,
        invariant=invariant,scenario=metadata['scenario_definition'],
        trace=[(r['scheduled_at_s'],r['method'],r['object_id']) for r in schedule])
    return result


def paired_summary(pairs):
    differences=[p['saved_s'] for p in pairs]
    reductions=[p['reduction_pct'] for p in pairs]
    rng=random.Random(20261025)
    boot=[statistics.median(rng.choices(differences,k=len(differences))) for _ in range(20000)]
    return dict(pairs=len(pairs),precopy_shorter=sum(x>0 for x in differences),
        median_paired_saved_s=statistics.median(differences),
        median_paired_reduction_pct=statistics.median(reductions),
        paired_saved_range_s=[min(differences),max(differences)],
        bootstrap_median_saved_95pct_s=[linear_percentile(boot,.025),linear_percentile(boot,.975)],
        bootstrap=dict(unit='VM/trace pair',resamples=20000,seed=20261025,method='percentile'))


def write_thesis_tables(report):
    target=ROOT/'latex'
    metrics=[(r'\shortstack[l]{Client-observed\\completion gap}','client_interruption_s'),
             ('Node downtime','node_downtime_s'),(r'\shortstack[l]{Relocation invocation\\duration}','command_s'),
             (r'\shortstack[l]{Invocation-to-\\readiness time}','command_to_ready_s'),('Commit--ready','commit_to_ready_s'),
             ('Commit--startup','commit_to_startup_s'),('Target startup','target_startup_s'),
             ('Source preparation','source_preparation_s'),('Final upload','final_upload_s'),
             ('Baseline download','baseline_download_s'),('Pre-copy catch-up','catchup_s')]
    lines=[r'% Generated by experiments/analysis/eager_reference.py --thesis-output.',
        r'\begin{table}[htbp]',r'  \centering\small',
        r'  \caption{Reference-workload timing in ten Containernet run pairs using the same settings (s):',
        r'    median [minimum, maximum]. Baseline download occurs after commit for',
        r'    eager recovery and before cutover for pre-copy. Nested stages must not',
        r'    be added to their enclosing intervals.}',
        r'  \label{tab:s2-eager-notification}',r'  \begin{tabular}{@{}lrr@{}}',r'    \toprule',
        r'    Measure & Eager drain-then-reassign & Pre-copy\\',r'    \midrule']
    for label,key in metrics:
        cells=[]
        for mode in (EAGER,'precopy'):
            v=report['by_mechanism'][mode].get(key)
            cells.append(f'{v["median"]:.3f} [{v["min"]:.3f}, {v["max"]:.3f}]' if v else '--')
        lines.append('    '+label+' & '+' & '.join(cells)+r'\\')
    lines += [r'    \bottomrule',r'  \end{tabular}',r'\end{table}', '',
        r'\begin{table}[htbp]',r'  \centering\small',
        r'  \caption{Client-observed completion gap in all ten Containernet run pairs using the same settings.',
        r'    Savings and percentage reductions are computed within each pair.}',
        r'  \label{tab:s2-eager-pairs}',r'  \begin{tabular}{@{}rlrrrr@{}}',r'    \toprule',
        r'    Pair & First mechanism & Eager (s) & Pre-copy (s) & Saving (s) & Reduction (\%)\\',r'    \midrule']
    for i,p in enumerate(report['pairs'],1):
        first='Eager' if p['first_mode']==EAGER else 'Pre-copy'
        lines.append(f'    {i} & {first} & {p["eager_s"]:.3f} & {p["precopy_s"]:.3f} & {p["saved_s"]:.3f} & {p["reduction_pct"]:.1f}'+r'\\')
    lines += [r'    \bottomrule',r'  \end{tabular}',r'\end{table}']
    (target/'tables').mkdir(parents=True,exist_ok=True)
    (target/'tables/stage2-eager-tables.tex').write_text('\n'.join(lines)+'\n')


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--batch',type=Path,default=DEFAULT)
    parser.add_argument('--thesis-output',action='store_true',help='Update thesis eager tables')
    args=parser.parse_args()
    batch=args.batch.resolve()
    output=batch
    checks=output/'checks';checks.mkdir(exist_ok=True)
    runs=[];pairs=[]
    grouped_pairs = {}
    for path in observations(batch):
        entry = {**path.observation['manifest'], 'run_id': path.observation['id']}
        result = extract(batch, entry, checks, source=path)
        result['order'] = entry['order']
        grouped_pairs.setdefault(entry['pair'], []).append(result)
    if len(grouped_pairs) != 10:
        raise ValueError('Expected ten matched pairs')
    for number, pair in sorted(grouped_pairs.items()):
        pair.sort(key=lambda r: r['order'])
        e=one(r for r in pair if r['mode']==EAGER);p=one(r for r in pair if r['mode']=='precopy')
        count=min(len(e['trace']),len(p['trace']))
        if e['trace'][:count]!=p['trace'][:count] or e['scenario']!=p['scenario'] or e['seed']!=p['seed']:
            raise ValueError('Paired workload mismatch')
        pairs.append(dict(pair_id=f'pair-{number:02d}',first_mode=pair[0]['mode'],seed=e['seed'],
            matched_prefix_requests=count,eager_s=e['client_interruption_s'],precopy_s=p['client_interruption_s'],
            saved_s=e['client_interruption_s']-p['client_interruption_s'],
            reduction_pct=100*(1-p['client_interruption_s']/e['client_interruption_s'])))
        for r in pair:
            del r['trace']
        runs.extend(pair)
    metrics=['client_interruption_s','node_downtime_s','command_s','command_to_ready_s',
             'commit_to_ready_s','target_startup_s','commit_to_startup_s','source_preparation_s',
             'final_upload_s','baseline_download_s','catchup_s','pre_command_write_rps','pre_command_mutation_kib_s']
    grouped={}
    for mode in (EAGER,'precopy'):
        selected=[r for r in runs if r['mode']==mode]
        grouped[mode]={m:dict(median=statistics.median(v),min=min(v),max=max(v))
            for m in metrics if (v:=[r[m] for r in selected if r[m] is not None])}
        grouped[mode]['offered']=sum(r['offered'] for r in selected)
        grouped[mode]['successful']=sum(r['successful'] for r in selected)
    summary=paired_summary(pairs)
    summary['reduction_of_medians_pct']=100*(1-grouped['precopy']['client_interruption_s']['median']/grouped[EAGER]['client_interruption_s']['median'])
    summary['invariant_violations']=sum(len(r['invariant']['violations']) for r in runs)
    summary['invariant_inconclusive']=sum(len(r['invariant']['inconclusive']) for r in runs)
    summary['executions_checked']=sum(r['invariant']['executions'] for r in runs)
    summary['successful_response_evidence']=sum(r['invariant']['evidence_records'] for r in runs)
    report=dict(summary=summary,by_mechanism=grouped,pairs=pairs,runs=runs,
        limitations=['Containernet results are separate from the original Hetzner 61% comparison.',
          'No matched ordinary lazy baseline in this campaign: do not subtract effects across environments.',
          'Invariants cover logged execution and response evidence; no final persisted-state audit performed.',
          'Ten VM/trace pairs; bootstrap interval is descriptive and does not cover systematic/environment uncertainty.'])
    (output/'analysis.json').write_text(json.dumps(report,indent=2)+'\n')
    with (output/'pairs.csv').open('w') as f:
        w=csv.DictWriter(f,fieldnames=list(pairs[0]));w.writeheader();w.writerows(pairs)
    with (output/'runs.csv').open('w') as f:
        fields=['run_id','vm','mode',*metrics,'offered','successful','successful_writes']
        w=csv.DictWriter(f,fieldnames=fields,extrasaction='ignore');w.writeheader();w.writerows(runs)
    if args.thesis_output:
        if summary['invariant_violations'] or summary['invariant_inconclusive']:
            raise ValueError('Refusing to publish invalid/inconclusive evidence')
        write_thesis_tables(report)
    print(json.dumps(dict(summary=summary,by_mechanism=grouped,pairs=pairs),indent=2))
    if summary['invariant_violations'] or summary['invariant_inconclusive']:
        raise SystemExit(1)


if __name__=='__main__':
    main()
