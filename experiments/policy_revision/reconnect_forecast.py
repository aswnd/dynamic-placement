from __future__ import annotations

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
from deploy.containernet.install import SOURCE, ssh_command
from experiments.policy_revision.campaign import execute_vm


def existing_queue_command(topology):
    # Refuse to reach execute_vm unless the original remote launch is recorded.
    directory = shlex.quote(topology)
    return (f'test -d {directory}/detached.lock && '
            f'test -f {directory}/detached.pid && '
            f'(test -f {directory}/detached.exit || kill -0 "$(cat {directory}/detached.pid)") && '
            f'cat {directory}/plan.json')


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('batch', type=Path)
    parser.add_argument('--known-hosts-file', type=Path)
    args = parser.parse_args()
    batch = args.batch.resolve()
    for status_file in batch.glob('shard-*-status.json'):
        state = json.loads(status_file.read_text())
        if state.get('status') == 'running' and state.get('pid'):
            process = subprocess.run(['ps', '-p', str(state['pid']), '-o', 'command='], capture_output=True, text=True)
            if 'run_forecast_repeated.py' in process.stdout:
                parser.error('The original local collector is still running; reconnect only after it has stopped.')
    lock = (batch / 'reconnect.lock').open('w')
    try:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except BlockingIOError:
        parser.error('Another reconnect collector is already running.')
    transport = batch / 'reconnect-transport'
    transport.mkdir(exist_ok=True)
    shim = transport / 'ssh'
    shim.write_text('#!/bin/sh\nexec ' + shlex.join([
        sys.executable, str(ROOT / 'experiments/policy_revision/ssh_detached.py')]) + ' "$@"\n')
    shim.chmod(0o755)
    os.environ['PATH'] = str(transport) + os.pathsep + os.environ['PATH']
    jobs = []
    shards = sorted(batch.parent.glob(batch.name + '-shard-*'))
    for shard in shards:
        for directory in sorted(shard.glob('vm-*')):
            if not directory.is_dir():
                continue
            manifests = sorted(directory.glob('*/manifest.json'))
            if not manifests:
                continue
            records = [json.loads(p.read_text()) for p in manifests]
            if any(r['status'] == 'failed' for r in records):
                parser.error(f'Correctness failure requires investigation: {directory}')
            if all(r['status'] == 'complete' for r in records):
                continue
            host = records[0]['vm']
            topology = f'{SOURCE}/results/policy-revision/{shard.name}/{directory.name}'
            result = subprocess.run(ssh_command(host, args.known_hosts_file, existing_queue_command(topology)),
                                    capture_output=True, text=True, check=True)
            entries = json.loads(result.stdout)['runs']
            by_id = {r['run_id']: r for r in records}
            if set(by_id) != {entry['run_id'] for entry in entries}:
                parser.error(f'Remote/local plan mismatch: {directory}')
            pending = [entry for entry in entries if by_id[entry['run_id']]['status'] != 'complete']
            # Preserve partial derived output; check_run creates these directories.
            stamp = datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%S%fZ')
            for entry in pending:
                for name in ('node-logs', 'resources'):
                    target = directory / entry['run_id'] / name
                    if target.exists():
                        target.rename(target.with_name(f'{name}-before-reconnect-{stamp}'))
            jobs.append(dict(host=host, directory=directory, topology=topology, entries=pending))
    print(f'Reconnecting to {len(jobs)} existing queues; no experiments will be restarted.', flush=True)
    with ThreadPoolExecutor(max_workers=max(1, len(jobs))) as pool:
        outcomes = list(pool.map(lambda job: execute_vm(job, args.known_hosts_file), jobs))
    (batch / 'reconnect-results.json').write_text(json.dumps(outcomes, indent=2) + '\n')
    if any(outcome['emulator_returncode'] != 0 or any(r['status'] != 'complete' for r in outcome['executions']) for outcome in outcomes):
        return 1
    if not (batch / 'analysis').exists():
        plan = json.loads((batch / 'plan.json').read_text())
        reference = plan.get('reference_collection', str(ROOT / 'results/stage3/placement'))
        return subprocess.run([sys.executable, '-m', 'experiments.analysis.forecast_repeated',
                               *map(str, shards), '--reference-collection', reference,
                               '--output', str(batch / 'analysis')], cwd=ROOT).returncode
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
