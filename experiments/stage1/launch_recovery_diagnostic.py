#!/usr/bin/env python3
import argparse
import io
import json
from pathlib import Path
import shlex
import subprocess
import sys
import tarfile

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT))
from experiments.policy_revision.ssh_detached import launch_command, poll_command

HOST = '62.238.109.232'
REMOTE = '/opt/master-thesis-containernet/results/recovery-diagnostic-20261025'
PREDECESSOR = '/opt/master-thesis-containernet/results/stage2/eager-reference-20261025/vm-01'
BUNDLE = ROOT / 'results/diagnostics/recovery-response-gap/job'


def remote(command, data=None):
    return subprocess.check_output(['ssh','-o','BatchMode=yes','-o','ConnectTimeout=15',f'root@{HOST}',command],input=data)


def prepare():
    BUNDLE.mkdir(parents=True, exist_ok=False)
    files = {}
    names = ['prototype', 'deploy/containernet', 'deploy/hetzner/config',
             'oracle/measurements.yaml', 'experiments/stage1/recovery-diagnostic.yaml',
             'experiments/stage1/queue_recovery_diagnostic.py']
    # Freeze files only; never include symlinks, hidden files, runtime data or caches.
    for name in names:
        path = ROOT / name
        for p in sorted(path.rglob('*')) if path.is_dir() else [path]:
            relative = p.relative_to(ROOT)
            if p.is_symlink() or not p.is_file() or any(part.startswith('.') or part == '__pycache__' for part in relative.parts) or p.suffix == '.pyc': continue
            files[str(relative)] = p.read_bytes()
    buffer = io.BytesIO()
    with tarfile.open(fileobj=buffer,mode='w:gz') as tar:
        for name, data in files.items():
            entry = tarfile.TarInfo(name); entry.size=len(data); entry.mode=0o644
            tar.addfile(entry,io.BytesIO(data))
    payload = buffer.getvalue()
    (BUNDLE/'source.tar.gz').write_bytes(payload)
    config = dict(directory=REMOTE, predecessor=PREDECESSOR,
                  pause_seconds=[30,45,60,45,60,30,60,30,45])
    (BUNDLE/'config.json').write_text(json.dumps(config,indent=2)+'\n')
    manifest = dict(status='prepared_not_submitted',host=HOST,remote_directory=REMOTE,
                    predecessor=PREDECESSOR, trials=9, pause_seconds=[30,45,60],
                    scope='1 MiB response-path diagnostic with native direct/gateway probes; not a controlled-tail recovery repetition',
                    interpretation='Join request IDs across object execution, handler return, transport, gateway access and client events. Compare completion versus actual unpause across durations. Native probes add traffic and may affect detection timing.')
    (BUNDLE/'manifest.json').write_text(json.dumps(manifest,indent=2)+'\n')
    return manifest


def launch():
    manifest=json.loads((BUNDLE/'manifest.json').read_text())
    payload=(BUNDLE/'source.tar.gz').read_bytes(); config=(BUNDLE/'config.json').read_bytes()
    # Fail closed on retries: inspect the remote directory before any resubmission.
    remote('test ! -e '+shlex.quote(REMOTE)+' && mkdir -p '+shlex.quote(REMOTE+'/source'))
    remote('tar -xzf - -C '+shlex.quote(REMOTE+'/source'),payload)
    remote('cat > '+shlex.quote(REMOTE+'/config.json'),config)
    command=shlex.join(['/opt/containernet/.venv/bin/python',REMOTE+'/source/experiments/stage1/queue_recovery_diagnostic.py',REMOTE+'/config.json'])
    remote(launch_command(command,REMOTE))
    state=json.loads(remote(poll_command(REMOTE,0)))
    if state['code'] not in (None,0) or (state['code'] is None and not state['alive']):
        raise RuntimeError('remote launch did not remain alive: '+str(state))
    manifest.pop('submission_block', None)
    manifest.update(status='remote_queue_submitted',laptop_required=False,remote_process_alive=state['alive'])
    (BUNDLE/'manifest.json').write_text(json.dumps(manifest,indent=2)+'\n')
    return manifest


if __name__=='__main__':
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--launch', action='store_true')
    args=parser.parse_args()
    print(json.dumps(launch() if args.launch else prepare(),indent=2))
