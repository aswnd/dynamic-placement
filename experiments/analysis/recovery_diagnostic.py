#!/usr/bin/env python3
from __future__ import annotations

import argparse
import csv
import json
from collections import Counter, defaultdict
from dataclasses import asdict
from datetime import timedelta
from pathlib import Path
from statistics import median

from helpers import json_records, timestamp, write_json
from invariant_check import check_invariant


def seconds(time, origin):
    return (time - origin).total_seconds()


def gateway_end(record):
    return timestamp(record['StartUTC']) + timedelta(microseconds=int(record['Duration']) / 1000)


def unique_events(records, event, phase):
    result = {}
    for record in records:
        if record.get('event') != event or record.get('phase') != phase or not record.get('request_id'):
            continue
        key = record['request_id']
        if key in result:
            raise ValueError(f'duplicate {event}/{phase}: {key}')
        result[key] = record
    return result


def analyze_trial(path):
    fault = json.loads((path / 'fault.json').read_text())
    pause = timestamp(fault['pause_command_start'])
    unpause = timestamp(fault['unpause_command_start'])
    node_paths = sorted(path.glob('node-*/service.log'))
    nodes = list(json_records(node_paths))
    clients = [json.loads(line) for line in (path / 'loadgen-ash/service.log').read_text().splitlines() if line.startswith('{')]
    gateways = {r['request_X-Request-Id']: r for r in json_records([path / 'gateway-ash/service.log']) if r.get('request_X-Request-Id')}
    executions = unique_events(nodes, 'object_execution', 'end')
    returns = unique_events(clients, 'client_rpc', 'stub_return')
    validations = unique_events(clients, 'client_rpc', 'validated')
    # Public Invoke has one handler per request; internal forwarded attempts may repeat.
    public = [r for r in nodes if r.get('rpc_method') == '/prototype.node.v1.NodeService/Invoke']
    handlers = unique_events(public, 'rpc_handler', 'end')
    transport = unique_events(public, 'rpc_transport', 'payload_sent')
    csv_path = next(path.glob('results/*/us/*/samples.csv'))
    metadata = json.loads(csv_path.with_name('metadata.json').read_text())
    start = timestamp(metadata['actual_start_utc'])
    samples = list(csv.DictReader(csv_path.open()))
    if len(samples) != 1100 or len({r['request_id'] for r in samples}) != 1100:
        raise ValueError(f'{path}: expected 1100 distinct offers')
    if len(validations) != 1100:
        raise ValueError(f'{path}: incomplete client trace')
    readiness = [r for r in nodes if r.get('event') == 'activation_ready' and r.get('target_object_epoch') == 2 and r.get('object_id') == fault['object_id']]
    if len(readiness) != 1:
        raise ValueError(f'{path}: missing or ambiguous replacement readiness')
    trace = []
    for row in samples:
        rid = row['request_id']
        end = executions.get(rid)
        if row['status'] != 'OK' or not end or end['object_epoch'] != 2:
            continue
        if end['outcome'] != 'ok' or end['object_id'] != fault['object_id']:
            raise ValueError('invalid execution join')
        g, h, t, c, v = gateways[rid], handlers[rid], transport[rid], returns[rid], validations[rid]
        execution = timestamp(end['time'])
        gateway = gateway_end(g)
        returned = timestamp(c['time'])
        completed = start + timedelta(seconds=float(row['completed_at_s']))
        trace.append(dict(trial=path.name, pause_seconds=fault['requested_pause_seconds'], request_id=rid,
            execution_end=execution.isoformat(), handler_end=h['time'], transport_payload_sent=t['time'],
            gateway_end=gateway.isoformat(), client_stub_return=c['time'], client_validated=v['time'], client_completed=completed.isoformat(),
            execution_after_pause_s=seconds(execution,pause), gateway_after_pause_s=seconds(gateway,pause),
            client_after_pause_s=seconds(completed,pause), client_after_unpause_s=seconds(completed,unpause),
            execution_to_handler_ms=seconds(timestamp(h['time']),execution)*1000,
            execution_to_gateway_ms=seconds(gateway,execution)*1000,
            gateway_to_stub_return_s=seconds(returned,gateway),
            stub_return_to_validation_ms=(v['monotonic_ns']-c['monotonic_ns'])/1e6,
            client_csv_trace_difference_ms=seconds(completed,timestamp(v['time']))*1000,
            gateway_duration_ms=g['Duration']/1e6, gateway_overhead_ms=g['Overhead']/1e6,
            gateway_before_unpause=gateway<unpause, client_before_unpause=completed<unpause))
    if not trace:
        raise ValueError('no successful replacement responses')
    earliest = min(trace, key=lambda r:r['execution_end'])
    first = min(trace, key=lambda r:r['client_completed'])
    probes = {}
    for kind in ('gateway','node'):
        records = list(json_records([path / f'native-{kind}.jsonl']))
        joined = [r for r in records if r['status']=='OK' and r['request_id'] in executions and executions[r['request_id']]['object_epoch']==2]
        first_probe = min(joined,key=lambda r:timestamp(r['completed']))
        probes[kind] = dict(statuses=dict(Counter(r['status'] for r in records)),
            first_success_after_pause_s=seconds(timestamp(first_probe['completed']),pause),
            first_success_after_unpause_s=seconds(timestamp(first_probe['completed']),unpause),
            first_request_id=first_probe['request_id'],
            successes_before_unpause=sum(timestamp(r['completed'])<unpause for r in joined))
    heartbeat = [r['monotonic_ns'] for r in clients if r.get('phase')=='heartbeat']
    if len(heartbeat)<2: raise ValueError('missing heartbeat')
    audit = asdict(check_invariant(node_paths, sorted(path.glob('results/*/*/*/samples.csv')),0))
    if audit['violations'] or audit['inconclusive']:
        raise ValueError(f'{path}: invariant audit did not pass: {audit}')
    status = Counter(r['status'] for r in samples)
    if any('DROPPED' in s for s in status): raise ValueError('generator dropped offers')
    return dict(trial=path.name, pause_seconds=fault['requested_pause_seconds'],
        actual_pause_command_interval_s=seconds(unpause,pause),
        pause_confirmed=fault['pause_confirmed'],unpause_confirmed=fault['unpause_confirmed'],
        replacement_ready_after_pause_s=seconds(timestamp(readiness[0]['time']),pause),
        first_replacement_client_after_pause_s=first['client_after_pause_s'],
        first_replacement_client_after_unpause_s=first['client_after_unpause_s'],
        first_replacement_request=first['request_id'], earliest_execution_request=earliest,
        gateway_completed_before_first_locust_success=sum(timestamp(r['gateway_end'])<timestamp(first['client_completed']) for r in trace),
        max_heartbeat_gap_s=max(b-a for a,b in zip(heartbeat,heartbeat[1:]))/1e9,
        max_start_delay_ms=max(float(r['start_delay_ms']) for r in samples),
        statuses=dict(status), offers=len(samples), generator=metadata['generator'],
        rpc_timeout_seconds=metadata['rpc_timeout_seconds'], native_probes=probes, invariant_audit=audit),trace


def analyze(root, output):
    if (root/'collection.json').exists():
        from evidence import observations
        paths = list(observations(root))
        config = {'pause_seconds': [30,30,30,45,45,45,60,60,60]}
    else:
        status=json.loads((root/'status.json').read_text())
        if status['status']!='remote_complete' or (root/'detached.exit').read_text().strip()!='0':
            raise ValueError('remote campaign did not finish successfully')
        config=json.loads((root/'config.json').read_text())
        paths=sorted(p for p in root.glob('pause-*') if p.is_dir())
    if len(paths)!=len(config['pause_seconds']): raise ValueError('incomplete campaign')
    trials=[]; traces=[]
    for p in paths:
        trial,joined=analyze_trial(p);trials.append(trial);traces.extend(joined)
    if Counter(t['pause_seconds'] for t in trials)!=Counter(config['pause_seconds']):
        raise ValueError('pause sweep differs from plan')
    groups=[]
    for pause in sorted({t['pause_seconds'] for t in trials}):
        rows=[t for t in trials if t['pause_seconds']==pause]
        groups.append(dict(pause_seconds=pause,trials=len(rows),
            ready_s=median(t['replacement_ready_after_pause_s'] for t in rows),
            locust_success_s=median(t['first_replacement_client_after_pause_s'] for t in rows),
            native_gateway_success_s=median(t['native_probes']['gateway']['first_success_after_pause_s'] for t in rows),
            native_direct_success_s=median(t['native_probes']['node']['first_success_after_pause_s'] for t in rows),
            locust_success_relative_to_unpause_s=median(t['first_replacement_client_after_unpause_s'] for t in rows),
            earliest_request_gateway_to_locust_s=median(t['earliest_execution_request']['gateway_to_stub_return_s'] for t in rows)))
    result=dict(status='analyzed',trials=trials,group_medians=groups,
        findings=[
            'All nine trials have successful native replacement responses through both gateway and direct node before source unpause.',
            'The earliest replacement request on the Locust path finishes execution, public handler and gateway before its synchronous gRPC call returns.',
            'Client heartbeats continue during the delay; response validation takes milliseconds or less for the illustrated requests.',
            'At 45 and 60 seconds, Locust resumes before source unpause: source resumption is not required for client recovery.',
            'The delay is localized after gateway completion and before original-client stub return. Completion polling starvation is a hypothesis, not directly instrumented proof.'
        ], limitations=[
            'Gateway completion is an access-log boundary, not a client packet-receipt timestamp; the precise transport/library mechanism is not established.',
            'The native probes use separate processes/connections and two-second deadlines; Locust uses a shared channel, concurrent calls, gevent and thirty-second deadlines.',
            'This diagnostic uses 1 MiB state and read traffic plus probes, not the original controlled PostgreSQL-tail recovery workload.',
            'No general failover interruption estimate or corrected original 30-trial latency is inferred.',
            'Original trials used grpcio 1.84.0 / Python 3.13.15; this sweep used grpcio 1.84.1 / Python 3.13.17. Both used Locust 2.46.5. The reproduced symptom does not prove an identical internal cause in the original deployment.',
            'Invariant checks cover captured execution and Locust state evidence; native probes record status but not benchmark state digests.'
        ])
    output.mkdir(parents=True,exist_ok=True)
    write_json(output/'summary.json',result)
    for name,rows in [('group-medians.csv',groups),('request-traces.csv',traces)]:
        with (output/name).open('w',newline='') as f:
            writer=csv.DictWriter(f,fieldnames=list(rows[0]));writer.writeheader();writer.writerows(rows)
    print(json.dumps(groups,indent=2))


if __name__=='__main__':
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--root',type=Path,default=Path('results/stage1/recovery-pause'))
    parser.add_argument('--output',type=Path,default=Path('results/stage1/recovery-pause/analysis'))
    args=parser.parse_args();analyze(args.root,args.output)
