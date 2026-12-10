#!/usr/bin/env python3
import argparse
from datetime import datetime, timezone
import json
import os
from pathlib import Path
import subprocess
import sys
import time


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('batch', type=Path)
    parser.add_argument('--after', type=Path, required=True)
    args = parser.parse_args()
    batch, previous = args.batch.resolve(), args.after.resolve()
    root = Path(__file__).resolve().parents[2]
    # Exclusive creation prevents two supervisors from launching the same queues.
    with (batch / 'supervisor.lock').open('x') as lock:
        lock.write(str(os.getpid()) + '\n')

    def status(state, **fields):
        target = batch / 'queue-status.json'
        temporary = target.with_suffix('.tmp')
        temporary.write_text(json.dumps(dict(status=state, updated_at=datetime.now(timezone.utc).isoformat(),
                                            **fields), indent=2) + '\n')
        temporary.replace(target)

    status('waiting_for_forecast', prerequisite=str(previous), pid=os.getpid())
    while not (previous / 'execution-status.json').exists():
        time.sleep(30)
    prior = json.loads((previous / 'execution-status.json').read_text())
    if not all(shard['status'] == 'complete' for shard in prior):
        status('needs_attention', reason='Forecast campaign did not complete; no oracle jobs launched')
        return 1
    status('launching', pid=os.getpid())
    result = subprocess.run([sys.executable, str(root / 'experiments/policy_revision/supervise_forecast.py'),
                             str(batch)], cwd=root)
    if result.returncode:
        status('needs_attention', returncode=result.returncode)
        return result.returncode
    status('analyzing')
    plan = json.loads((batch / 'plan.json').read_text())
    command = [sys.executable, '-m', 'experiments.analysis.oracle_setup',
               *map(str, sorted(batch.parent.glob(batch.name + '-shard-*'))),
               '--reference-collection', plan.get('reference_collection', str(root / 'results/stage3/placement')),
               '--output', str(batch / 'analysis')]
    result = subprocess.run(command, cwd=root)
    status('complete' if result.returncode == 0 else 'needs_attention', returncode=result.returncode)
    return result.returncode


if __name__ == '__main__':
    raise SystemExit(main())
