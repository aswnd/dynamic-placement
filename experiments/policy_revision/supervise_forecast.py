from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
from pathlib import Path
import argparse
import json
import os
import shlex
import subprocess
import sys


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('batch', type=Path)
    args = parser.parse_args()
    batch = args.batch.resolve()
    root = Path(__file__).resolve().parents[2]
    transport = batch / 'transport'
    transport.mkdir(exist_ok=True)
    shim = transport / 'ssh'
    shim.write_text('#!/bin/sh\nexec ' + shlex.join([
        sys.executable, str(root / 'experiments/policy_revision/ssh_detached.py')]) + ' "$@"\n')
    shim.chmod(0o755)
    env = dict(os.environ, PATH=str(transport) + os.pathsep + os.environ['PATH'], PYTHONUNBUFFERED='1')

    def status(shard, state, **fields):
        record = dict(shard=shard, status=state, updated_at=datetime.now(timezone.utc).isoformat(), **fields)
        target = batch / f'shard-{shard:02d}-status.json'
        temporary = target.with_suffix('.tmp')
        temporary.write_text(json.dumps(record, indent=2) + '\n')
        temporary.replace(target)
        return record

    def run(shard):
        with (batch / f'shard-{shard:02d}.log').open('a') as output:
            process = subprocess.Popen(['/bin/sh', str(batch / 'shards' / f'shard-{shard:02d}.sh')],
                                       cwd=root, env=env, stdout=output, stderr=subprocess.STDOUT)
            status(shard, 'running', pid=process.pid)
            code = process.wait()
        return status(shard, 'complete' if code == 0 else 'needs_attention', returncode=code)

    with ThreadPoolExecutor(max_workers=2) as pool:
        outcomes = list(pool.map(run, (1, 2)))
    (batch / 'execution-status.json').write_text(json.dumps(outcomes, indent=2) + '\n')
    return 0 if all(r['status'] == 'complete' for r in outcomes) else 1


if __name__ == '__main__':
    raise SystemExit(main())
