#!/usr/bin/env python3
import json
import os
from pathlib import Path
import subprocess
import sys
import time
from datetime import datetime, timezone, timedelta


def run(command, **kwargs):
    subprocess.run(command, check=True, **kwargs)


def main():
    config = json.loads(Path(sys.argv[1]).read_text())
    directory = Path(config['directory'])
    source = directory / 'source'
    def status(state, **fields):
        temp = directory / 'status.tmp'
        temp.write_text(json.dumps(dict(status=state, updated_at=datetime.now(timezone.utc).isoformat(), pid=os.getpid(), **fields), indent=2)+'\n')
        temp.replace(directory / 'status.json')
    try:
        predecessor = Path(config['predecessor'])
        status('waiting_for_predecessor', predecessor=str(predecessor))
        while not (predecessor / 'detached.exit').exists():
            os.kill(int((predecessor / 'detached.pid').read_text()), 0)
            time.sleep(15)
        if int((predecessor / 'detached.exit').read_text()):
            raise RuntimeError('predecessor failed; refusing to start')
        if any(n.startswith('mn.') for n in subprocess.check_output(['docker', 'ps', '--format', '{{.Names}}'], text=True).splitlines()):
            raise RuntimeError('another topology is active')
        if subprocess.run(['pgrep', '-f', '[e]mulate.py'], capture_output=True).returncode != 1:
            raise RuntimeError('another emulator is active or process check failed')
        status('building_and_testing')
        # Unique tags: neither the source nor any shared image tag is overwritten.
        tag = 'recovery-diagnostic-20261025'
        run(['docker', 'build', '--target', 'build', '-t', tag+'-build', 'prototype'], cwd=source)
        run(['docker', 'run', '--rm', tag+'-build', 'go', 'test', './internal/rpctrace', './cmd/node', './node', './node/incarnation/activation'], cwd=source)
        run(['docker', 'build', '-t', tag+'-node', 'prototype'], cwd=source)
        run(['docker', 'build', '-f', 'prototype/loadgen/Dockerfile', '-t', tag+'-loadgen', 'prototype'], cwd=source)
        dockerfile = (source / 'deploy/containernet/Dockerfile').read_text().replace('prototype:dev', tag+'-node').replace('prototype-loadgen:dev', tag+'-loadgen')
        for service in ('node', 'loadgen'):
            subprocess.run(['docker','build','-f','-','--target',service,'-t',tag+'-emulation-'+service,'.'],input=dockerfile,text=True,check=True,cwd=source)
        images = {service: subprocess.check_output(['docker','image','inspect','--format','{{.Id}}',tag+'-emulation-'+service],text=True).strip() for service in ('node','loadgen')}
        for service in ('etcd', 'postgres', 'garage', 'gateway', 'forecast'):
            images[service] = subprocess.check_output(['docker','image','inspect','--format','{{.Id}}','prototype-emulation-'+service],text=True).strip()
        (directory / 'images.json').write_text(json.dumps(images,indent=2)+'\n')
        # Importing the emulator permits private image IDs without adding general
        # deployment configuration or changing shared tags.
        wrapper = "import sys; sys.path.insert(0, 'deploy/containernet'); import emulate; emulate.IMAGES.update(" + repr(images) + "); emulate.main()"
        for index, pause in enumerate(config['pause_seconds']):
            run_id = f'pause-{pause}-trial-{index+1:02d}'
            data = directory / run_id
            if data.exists(): raise RuntimeError('refusing to overwrite trial: '+run_id)
            start = datetime.now(timezone.utc)+timedelta(seconds=120)
            status('running', trial=run_id)
            command = ['/opt/containernet/.venv/bin/python', '-c', wrapper,
                       '--scenario', str(source / 'experiments/stage1/recovery-diagnostic.yaml'),
                       '--start-at', start.strftime('%Y-%m-%dT%H:%M:%SZ'), '--run-id',run_id,
                       '--object-id-offset',str(1792929000000000+index*100),
                       '--trace-seed','recovery-diagnostic-paired', '--placement-policy','static',
                       '--data-dir',str(data),'--recovery-pause-seconds',str(pause)]
            with (directory / (run_id+'.log')).open('x') as log:
                run(command,cwd=source,stdout=log,stderr=subprocess.STDOUT)
        status('remote_complete', validation='collection and analysis still required')
        return 0
    except Exception as error:
        status('needs_attention', error=str(error))
        raise

if __name__ == '__main__': raise SystemExit(main())
