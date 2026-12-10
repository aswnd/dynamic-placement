#!/usr/bin/env python3
from __future__ import annotations
import base64
import json
import os
from pathlib import PurePosixPath
import shlex
import subprocess
import sys
import time

SSH = '/usr/bin/ssh'
OPTIONS = ['-o', 'ServerAliveInterval=15', '-o', 'ServerAliveCountMax=3']


def topology(command):
    parts = shlex.split(command)
    if 'deploy/containernet/emulate.py' not in parts or '--policy-plan' not in parts:
        return None
    value = parts[parts.index('--data-dir') + 1]
    if not value.startswith('/opt/master-thesis-containernet/results/') or '..' in PurePosixPath(value).parts:
        raise ValueError('unexpected emulator data directory')
    return value


def launch_command(command, directory):
    log, pid, done, lock = [directory + '/detached.' + suffix for suffix in ('log','pid','exit','lock')]
    body = (command + '\nresult=$?\nprintf "%s\\n" "$result" > ' + shlex.quote(done+'.tmp')
            + '\nmv ' + shlex.quote(done+'.tmp') + ' ' + shlex.quote(done))
    return ('if mkdir ' + shlex.quote(lock) + ' 2>/dev/null; then '
            'nohup /bin/bash -c ' + shlex.quote(body) + ' > ' + shlex.quote(log)
            + ' 2>&1 < /dev/null & echo $! > ' + shlex.quote(pid)
            + '; else test -f ' + shlex.quote(pid) + ' -o -f ' + shlex.quote(done) + '; fi')


def poll_command(directory, offset):
    # A bounded log chunk makes reconnects safe even after hours offline.
    code = '''import base64,json,os
from pathlib import Path
p=Path(DIRECTORY)
f=p/'detached.log'
data=b''
if f.exists():
 with f.open('rb') as stream:
  stream.seek(OFFSET)
  data=stream.read(1048576)
done=p/'detached.exit'
result=int(done.read_text()) if done.exists() else None
alive=False
try:
 os.kill(int((p/'detached.pid').read_text()),0)
 alive=True
except (OSError,ValueError): pass
print(json.dumps(dict(data=base64.b64encode(data).decode(),code=result,alive=alive)))
'''.replace('DIRECTORY', repr(directory)).replace('OFFSET', str(offset))
    return 'python3 -c ' + shlex.quote(code)


def main():
    args = sys.argv[1:]
    directory = topology(args[-1]) if args else None
    if directory is None:
        os.execv(SSH, [SSH, *OPTIONS, *args])
    connection = [SSH, *OPTIONS, *args[:-1]]
    # mkdir lock makes a repeated launch idempotent after an ambiguous disconnect.
    for attempt in range(10):
        try:
            launch = subprocess.run([*connection, launch_command(args[-1], directory)], timeout=60)
            if launch.returncode == 0:
                break
        except subprocess.TimeoutExpired:
            pass
        time.sleep(10)
    else:
        print('Detached launch could not be confirmed; inspect remote markers before retrying.', file=sys.stderr)
        return 255
    offset = 0
    while True:
        try:
            result = subprocess.run([*connection, poll_command(directory, offset)],
                                    capture_output=True, timeout=60)
            if result.returncode:
                print('SSH unavailable; remote queue remains detached. Reconnecting.', file=sys.stderr, flush=True)
                time.sleep(30)
                continue
            state = json.loads(result.stdout)
            data = base64.b64decode(state['data'])
            sys.stdout.buffer.write(data)
            sys.stdout.buffer.flush()
            offset += len(data)
            if len(data) == 1048576:
                continue
            if state['code'] is not None:
                return state['code']
            if not state['alive']:
                print('Detached emulator exited without an exit marker; retaining all artifacts.', file=sys.stderr)
                return 255
        except (subprocess.TimeoutExpired, ValueError, OSError) as error:
            print(f'Transport interrupted: {error}; reconnecting.', file=sys.stderr, flush=True)
        time.sleep(15)


if __name__ == '__main__':
    raise SystemExit(main())
