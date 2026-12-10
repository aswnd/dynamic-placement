#!/usr/bin/env python3
import argparse
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
import json
from pathlib import Path
import shlex
import subprocess
import sys

ROOT = Path(__file__).resolve().parents[2]
SSH = ['ssh', '-o', 'BatchMode=yes', '-o', 'StrictHostKeyChecking=yes', '-o', 'ConnectTimeout=10']


def inspect(config):
    code = '''import json,os
from pathlib import Path
p=Path(DIRECTORY)
s=json.loads((p/'queue-status.json').read_text())
s['exit_code']=int((p/'detached.exit').read_text()) if (p/'detached.exit').exists() else None
s['processes']=[]
for pid in {s['pid'],int((p/'detached.pid').read_text())}:
 proc=Path('/proc')/str(pid)
 if proc.exists():
  fields=dict(line.split(':',1) for line in (proc/'status').read_text().splitlines() if ':' in line)
  s['processes'].append(dict(pid=pid,ppid=int(fields['PPid']),stdin=os.readlink(proc/'fd/0'),stdout=os.readlink(proc/'fd/1'),stderr=os.readlink(proc/'fd/2'),ignores_sighup=bool(int(fields['SigIgn'].strip(),16)&1)))
print(json.dumps(s))
'''.replace('DIRECTORY', repr(config['directory']))
    result = subprocess.run([*SSH, 'root@'+config['host'], 'python3 -c '+shlex.quote(code)],
                            check=True, capture_output=True, text=True)
    return dict(host=config['host'], directory=config['directory'], **json.loads(result.stdout))


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--batch',type=Path,default=ROOT/'results/containernet/eager-reference/eager-reference-20261025')
    parser.add_argument('--status-only',action='store_true')
    args=parser.parse_args()
    batch=args.batch.resolve()
    configs=[json.loads(p.read_text()) for p in sorted(batch.glob('vm-*.json'))]
    if not configs:
        parser.error('no saved VM manifests found')
    def inspect_safe(c):
        try:
            return inspect(c)
        except Exception as error:
            return dict(host=c['host'],directory=c['directory'],status='unreachable',error=str(error))
    states=list(ThreadPoolExecutor(max_workers=10).map(inspect_safe,configs))
    report=dict(checked_at=datetime.now(timezone.utc).isoformat(),vms=states)
    (batch/'latest-status.json').write_text(json.dumps(report,indent=2)+'\n')
    failures=False
    for c,s in zip(configs,states):
        print(c['host']+': '+s['status'],flush=True)
        if s['status']=='unreachable':
            failures=True
            continue
        if args.status_only:
            continue
        if s.get('exit_code') is None:
            print('  Still queued/running; rerun this command later.',flush=True)
            failures=True
            continue
        destination=batch/'downloads'/Path(c['directory']).name
        destination.mkdir(parents=True,exist_ok=True)
        # No deletion, no remote changes. Partial files survive interrupted downloads.
        result=subprocess.run(['rsync','-rtz','--partial','--progress','-e',shlex.join(SSH),
            'root@'+c['host']+':'+c['directory']+'/',str(destination)+'/'])
        failures |= result.returncode != 0 or s['exit_code'] != 0
    print('Status saved to '+str(batch/'latest-status.json'),flush=True)
    return int(failures)


if __name__=='__main__':
    raise SystemExit(main())
