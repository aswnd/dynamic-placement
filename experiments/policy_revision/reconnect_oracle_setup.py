#!/usr/bin/env python3
import argparse
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
import fcntl
import json
import os
from pathlib import Path
import shlex
import subprocess
import sys

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT))
from deploy.containernet.install import ssh_command
from experiments.policy_revision.reconnect_forecast import existing_queue_command
from experiments.policy_revision.campaign import execute_vm


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('batch', type=Path)
    parser.add_argument('--known-hosts-file', type=Path)
    args = parser.parse_args()
    batch = args.batch.resolve()
    lock = (batch / 'reconnect.lock').open('w')
    try:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except BlockingIOError:
        parser.error('Another oracle collector is already running.')
    transport = batch / 'reconnect-transport'
    transport.mkdir(exist_ok=True)
    shim = transport / 'ssh'
    shim.write_text('#!/bin/sh\nexec ' + shlex.join([
        sys.executable, str(ROOT / 'experiments/policy_revision/ssh_detached.py')]) + ' "$@"\n')
    shim.chmod(0o755)
    os.environ['PATH'] = str(transport) + os.pathsep + os.environ['PATH']
    shards = sorted(batch.parent.glob(batch.name + '-shard-*'))
    jobs = []
    for shard in shards:
        for job_path in sorted(shard.glob('vm-*/remote-job.json')):
            job = json.loads(job_path.read_text())
            directory = Path(job['directory'])
            records = {p.parent.name: json.loads(p.read_text()) for p in directory.glob('*/manifest.json')}
            if any(r['status'] == 'failed' for r in records.values()):
                parser.error(f'Failed execution requires investigation: {directory}')
            if all(r['status'] == 'complete' for r in records.values()):
                continue
            result = subprocess.run(ssh_command(job['host'], args.known_hosts_file,
                existing_queue_command(job['topology'])), capture_output=True, text=True, check=True)
            entries = json.loads(result.stdout)['runs']
            if entries != job['entries'] or set(records) != {e['run_id'] for e in entries}:
                parser.error(f'Remote/local plan mismatch: {directory}')
            pending = [e for e in entries if records[e['run_id']]['status'] != 'complete']
            stamp = datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%S%fZ')
            for entry in pending:
                for name in ('node-logs', 'resources'):
                    target = directory / entry['run_id'] / name
                    if target.exists():
                        target.rename(target.with_name(f'{name}-before-reconnect-{stamp}'))
            jobs.append({**job, 'directory': directory, 'entries': pending})
    print(f'Collecting {len(jobs)} existing oracle queues; no runs are restarted.', flush=True)
    with ThreadPoolExecutor(max_workers=max(1, len(jobs))) as pool:
        outcomes = list(pool.map(lambda job: execute_vm(job, args.known_hosts_file), jobs))
    (batch / 'reconnect-results.json').write_text(json.dumps(outcomes, indent=2) + '\n')
    if any(o['emulator_returncode'] or any(r['status'] != 'complete' for r in o['executions']) for o in outcomes):
        return 1
    if not (batch / 'analysis').exists():
        plan = json.loads((batch / 'plan.json').read_text())
        reference = plan.get('reference_collection', str(ROOT / 'results/stage3/placement'))
        return subprocess.run([sys.executable, '-m', 'experiments.analysis.oracle_setup',
            *map(str, shards), '--reference-collection', reference,
            '--output', str(batch / 'analysis')], cwd=ROOT).returncode
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
