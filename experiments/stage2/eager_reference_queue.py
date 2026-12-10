#!/usr/bin/env python3
import argparse
from datetime import datetime, timezone, timedelta
import json
import os
from pathlib import Path
import shlex
import subprocess
import sys
import time

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT))
from experiments.stage2.relocation_scenarios import scenario, setup_scenario
from experiments.policy_revision.ssh_detached import launch_command

SOURCE = '/opt/master-thesis-containernet'
IMAGES = ['prototype-emulation-' + s for s in
          ('node', 'forecast', 'loadgen', 'etcd', 'postgres', 'garage', 'gateway')]


def entries(index, batch):
    modes = ['release-then-assign-eager', 'precopy']
    if index % 2 == 0:
        modes.reverse()
    return [dict(run_id=f'{batch}-r{index:02d}-{mode}', mode=mode,
                 seed=f's2-eager-reference-r{index:02d}', offset=202610250000 + index * 1000)
            for mode in modes]


def remote(host, command, data=None):
    return subprocess.run(['ssh', '-o', 'BatchMode=yes', '-o', 'StrictHostKeyChecking=yes',
        '-o', 'ConnectTimeout=10', 'root@' + host, command], input=data,
        stdout=subprocess.PIPE, stderr=subprocess.PIPE, check=True).stdout


def worker(config):
    directory = Path(config['directory'])
    def status(state, **fields):
        temp = directory / 'queue-status.tmp'
        temp.write_text(json.dumps(dict(status=state, pid=os.getpid(),
            updated_at=datetime.now(timezone.utc).isoformat(), **fields), indent=2) + '\n')
        temp.replace(directory / 'queue-status.json')
    try:
        predecessor = Path(config['predecessor'])
        status('waiting_for_oracle', predecessor=str(predecessor))
        while not (predecessor / 'detached.exit').exists():
            os.kill(int((predecessor / 'detached.pid').read_text()), 0)
            time.sleep(15)
        if int((predecessor / 'detached.exit').read_text()):
            raise RuntimeError('predecessor failed; inspect before rescheduling')
        for entry in config['entries']:
            for tag, expected in config['images'].items():
                actual = subprocess.check_output(['docker','image','inspect','--format','{{.Id}}',tag],text=True).strip()
                if actual != expected:
                    raise RuntimeError('image changed: ' + tag)
            names = subprocess.check_output(['docker','ps','--format','{{.Names}}'],text=True)
            if any(n.startswith('mn.') for n in names.splitlines()):
                raise RuntimeError('another topology is active')
            if subprocess.run(['pgrep','-f','[e]mulate.py'],capture_output=True).returncode != 1:
                raise RuntimeError('another emulator is active or process check failed')
            data = directory / entry['run_id']
            if data.exists():
                raise RuntimeError('refusing to overwrite ' + str(data))
            command = ['/opt/containernet/.venv/bin/python', 'deploy/containernet/emulate.py',
                '--scenario', str(directory / 'traffic.yaml'),
                '--setup-scenario', str(directory / 'setup.yaml'),
                '--start-at', (datetime.now(timezone.utc) + timedelta(seconds=180)).strftime('%Y-%m-%dT%H:%M:%SZ'),
                '--run-id', entry['run_id'], '--object-id-offset', str(entry['offset']),
                '--trace-seed', entry['seed'], '--placement-policy', 'static',
                '--relocation-mode', entry['mode'], '--relocate-to', 'us', '--data-dir', str(data)]
            status('running', run_id=entry['run_id'])
            with (directory / (entry['run_id'] + '.log')).open('x') as log:
                subprocess.run(command,cwd=config['source'],stdout=log,stderr=subprocess.STDOUT,check=True)
            record = json.loads((data / 'relocation.json').read_text())
            if record['returncode'] or not record.get('ten_seconds_target_success'):
                raise RuntimeError('relocation did not prove target service')
        status('remote_complete', validation='Collection, paired analysis, and invariant audit still required')
        return 0
    except Exception as error:
        status('needs_attention', error=str(error))
        print(str(error),file=sys.stderr,flush=True)
        return 1


def stage(args):
    batch = args.batch
    local = ROOT / 'results/containernet/eager-reference' / batch
    local.mkdir(parents=True, exist_ok=False)
    hosts = Path(args.vms).read_text().split()
    all_configs = []
    # Stage every VM before launching any queue.
    for index, host in enumerate(hosts, 1):
        directory = f'{SOURCE}/results/stage2/{batch}/vm-{index:02d}'
        predecessor = f'{SOURCE}/results/policy-revision/{args.after}-shard-{(index-1)//5+1:02d}/vm-{index:02d}'
        source = directory + '/source'
        code = '''import json,os,shutil,subprocess
from pathlib import Path
p=Path(PREDECESSOR)
if not (p/'detached.exit').exists(): os.kill(int((p/'detached.pid').read_text()),0)
elif int((p/'detached.exit').read_text()): raise RuntimeError('predecessor failed')
d=Path(DIRECTORY)
d.mkdir(parents=True,exist_ok=False)
shutil.copytree(p/'source', d/'source')
images={tag:subprocess.check_output(['docker','image','inspect','--format','{{.Id}}',tag],text=True).strip() for tag in IMAGES}
print(json.dumps(dict(images=images)))
'''.replace('PREDECESSOR',repr(predecessor)).replace('DIRECTORY',repr(directory)).replace('IMAGES',repr(IMAGES))
        evidence = json.loads(remote(host, 'python3 -c ' + shlex.quote(code)))
        contents = {'traffic.yaml': scenario('eager_reference',4,20,50).encode(),
                    'setup.yaml': setup_scenario(4).encode()}
        # The worker's imports are available in this small private package tree.
        contents.update({name: (ROOT / name).read_bytes() for name in (
            'experiments/stage2/eager_reference_queue.py',
            'experiments/stage2/relocation_scenarios.py',
            'experiments/policy_revision/ssh_detached.py')})
        for name, content in contents.items():
            path = directory + '/' + name
            remote(host, 'mkdir -p ' + shlex.quote(str(Path(path).parent)) + ' && cat > ' + shlex.quote(path),content)
        config = dict(host=host,directory=directory,source=source,predecessor=predecessor,
                      entries=entries(index,batch),**evidence)
        encoded = (json.dumps(config,indent=2)+'\n').encode()
        remote(host,'cat > ' + shlex.quote(directory+'/queue.json'),encoded)
        (local / f'vm-{index:02d}.json').write_bytes(encoded)
        all_configs.append(config)
        print(f'Staged {host}: {len(config["entries"])} runs',flush=True)
    launch(local, all_configs)


def launch(local, all_configs):
    # Image IDs are VM-local builds; the worker checks continuity within a pair.
    for config in all_configs:
        d = config['directory']
        command = '/opt/containernet/.venv/bin/python ' + shlex.join([
            d+'/experiments/stage2/eager_reference_queue.py','--worker',d+'/queue.json'])
        remote(config['host'],launch_command(command,d))
    time.sleep(2)
    states=[]
    for c in all_configs:
        state=json.loads(remote(c['host'],'cat '+shlex.quote(c['directory']+'/queue-status.json')))
        remote(c['host'],'kill -0 '+str(int(state['pid'])))
        states.append(dict(host=c['host'],directory=c['directory'],**state))
    (local/'queue-status.json').write_text(json.dumps(states,indent=2)+'\n')
    print(json.dumps(states,indent=2))
    if any(s['status'] not in ('waiting_for_oracle','running','remote_complete') for s in states):
        raise RuntimeError('a queue needs attention')


if __name__ == '__main__':
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--worker',type=Path)
    parser.add_argument('--resume-staged',type=Path,help='Launch an already staged, reviewed campaign')
    parser.add_argument('--batch',default='eager-reference-20261025')
    parser.add_argument('--after',default='oracle-setup-20261025')
    parser.add_argument('--vms',default='.vms')
    args=parser.parse_args()
    if args.worker:
        raise SystemExit(worker(json.loads(args.worker.read_text())))
    if not all(c.isalnum() or c in '-_' for c in args.batch + args.after):
        parser.error('batch names must be safe path components')
    if args.resume_staged:
        local=args.resume_staged.resolve()
        configs=[json.loads(p.read_text()) for p in sorted(local.glob('vm-*.json'))]
        if not configs:
            parser.error('no staged VM configurations found')
        launch(local,configs)
    else:
        stage(args)
