#!/usr/bin/env python3
from datetime import datetime, timezone, timedelta
import json
import os
from pathlib import Path
import subprocess
import sys
import time


def wait_for_predecessor(directory, pause=time.sleep):
    directory = Path(directory)
    while not (directory / 'detached.exit').exists():
        pid = int((directory / 'detached.pid').read_text())
        os.kill(pid, 0)  # Fail closed if the predecessor disappeared without an exit marker.
        pause(15)
    code = int((directory / 'detached.exit').read_text())
    if code:
        raise RuntimeError(f'predecessor failed with exit code {code}; oracle not started')


def emulator_command(config, now):
    first = config['entries'][0]
    return [
        '/opt/containernet/.venv/bin/python', 'deploy/containernet/emulate.py',
        '--scenario', first['scenario'], '--run-id', first['run_id'],
        '--start-at', (now + timedelta(seconds=120)).strftime('%Y-%m-%dT%H:%M:%SZ'),
        '--object-id-offset', str(first['object_id_offset']),
        '--trace-seed', first['trace_seed'], '--data-dir', config['topology'],
        '--placement-policy', 'static', '--policy-run',
        '--policy-plan', config['topology'] + '/plan.json', '--relocation-mode', 'precopy',
    ]


def main():
    config = json.loads(Path(sys.argv[1]).read_text())
    topology = Path(config['topology'])

    def status(state, **fields):
        temporary = topology / 'queue-status.tmp'
        temporary.write_text(json.dumps(dict(status=state, pid=os.getpid(),
            updated_at=datetime.now(timezone.utc).isoformat(), **fields), indent=2) + '\n')
        temporary.replace(topology / 'queue-status.json')

    try:
        status('waiting_for_forecast', predecessor=config['predecessor'])
        wait_for_predecessor(config['predecessor'])
        names = subprocess.check_output(['docker', 'ps', '--format', '{{.Names}}'], text=True)
        if any(name.startswith('mn.') for name in names.splitlines()):
            raise RuntimeError('another topology is active; oracle not started')
        active = subprocess.run(['pgrep', '-f', '[e]mulate.py'], capture_output=True)
        if active.returncode != 1:
            raise RuntimeError('another emulator is active or process check failed')
        for tag, expected in config['images'].items():
            actual = subprocess.check_output(['docker', 'image', 'inspect', '--format', '{{.Id}}', tag], text=True).strip()
            if actual != expected:
                raise RuntimeError('image changed while waiting: ' + tag)
        status('running', executions=len(config['entries']))
        code = subprocess.run(emulator_command(config, datetime.now(timezone.utc)), cwd=config['source']).returncode
        status('remote_complete' if code == 0 else 'needs_attention', returncode=code,
               validation='local collection and audit still required')
        return code
    except Exception as error:
        status('needs_attention', error=str(error))
        print(str(error), file=sys.stderr, flush=True)
        return 1


if __name__ == '__main__':
    raise SystemExit(main())
