#!/usr/bin/env python3
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
import argparse
import json
from pathlib import Path
import shlex
import sys

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT))
from deploy.containernet.install import SOURCE
from experiments.policy_revision import run_oracle_setup as campaign
from experiments.policy_revision import run_repeated as runner
from experiments.policy_revision.ssh_detached import launch_command, poll_command
from experiments.policy_revision.containernet import remote

IMAGES = ['prototype-emulation-' + service for service in
          ('node', 'forecast', 'loadgen', 'etcd', 'postgres', 'garage', 'gateway')]


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('batch', type=Path)
    parser.add_argument('--after', type=Path, required=True)
    parser.add_argument('--known-hosts-file', type=Path)
    args = parser.parse_args()
    batch, previous = args.batch.resolve(), args.after.resolve()
    plan = json.loads((batch / 'plan.json').read_text())
    campaign.REFERENCE = Path(plan.get('reference_collection', ROOT / 'results/stage3/placement'))
    campaign.references.cache_clear()
    payload = (batch / 'source.tar.gz').read_bytes()
    campaign.verify_runtime(
        payload, original=(previous / 'source.tar.gz').read_bytes(), allow_identical=True,
    )
    runner.__file__ = campaign.__file__
    groups = campaign.assignments(list(plan['groups']))
    if {h: [r['name'] for r in runs] for h, runs in groups.items()} != plan['groups']:
        raise ValueError('frozen assignment mismatch')
    # Use the already exported plans rather than recomputing.
    def frozen_plan(path, resolution):
        number = next(n for n, p in runner.SCENARIOS.items() if p == path)
        value = json.loads((batch / 'oracle-plans' / f'{number:02d}.json').read_text())
        if value['resolution_seconds'] != resolution or value['schema_version'] != 3:
            raise ValueError('invalid frozen oracle plan')
        return value
    runner.dynamic_plan = frozen_plan
    shards = []
    for number in (1, 2):
        shard = batch.parent / f'{batch.name}-shard-{number:02d}'
        shard.mkdir(exist_ok=True)
        target = shard / 'source.tar.gz'
        if target.exists() and target.read_bytes() != payload:
            raise ValueError('existing shard source differs')
        target.write_bytes(payload)
        shards.append(shard)

    def stage(item):
        index, (host, runs) = item
        shard = shards[index // 5]
        topology = f'{SOURCE}/results/policy-revision/{shard.name}/vm-{index + 1:02d}'
        predecessor = f'{SOURCE}/results/policy-revision/{previous.name}-shard-{index // 5 + 1:02d}/vm-{index + 1:02d}'
        # Record existing immutable image IDs and require a recorded predecessor.
        check = (f'test -d {shlex.quote(predecessor)}/detached.lock && '
                 f'test -f {shlex.quote(predecessor)}/detached.pid && '
                 f'(test -f {shlex.quote(predecessor)}/detached.exit || kill -0 "$(cat {shlex.quote(predecessor)}/detached.pid)") && '
                 'docker image inspect --format "{{.RepoTags}} {{.Id}}" ' + shlex.join(IMAGES))
        evidence = remote(host, args.known_hosts_file, check).decode()
        images = {}
        for line in evidence.splitlines():
            tags, image_id = line.rsplit(' ', 1)
            for tag in IMAGES:
                if tag + ':latest' in tags:
                    images[tag] = image_id
        if set(images) != set(IMAGES):
            raise ValueError('missing image provenance: ' + host)
        directory = shard / f'vm-{index + 1:02d}'
        if directory.exists():
            # Retry staging only from a saved complete job; never rewrite a live plan.
            job = json.loads((directory / 'remote-job.json').read_text())
            job['directory'] = directory
        else:
            job = campaign.prepare_vm(host, index, runs, shard, args.known_hosts_file, plan['offset_base'])
            source = topology + '/source'
            remote(host, args.known_hosts_file, 'mkdir -p ' + shlex.quote(source) + ' && tar -xzf - -C ' + shlex.quote(source), data=payload)
            worker = (ROOT / 'experiments/policy_revision/remote_oracle_queue.py').read_bytes()
            remote(host, args.known_hosts_file, 'cat > ' + shlex.quote(topology + '/remote-queue.py'), data=worker)
            config = dict(topology=topology, source=source, predecessor=predecessor,
                           entries=job['entries'], images=images)
            encoded = (json.dumps(config, indent=2) + '\n').encode()
            (directory / 'remote-queue.json').write_bytes(encoded)
            remote(host, args.known_hosts_file, 'cat > ' + shlex.quote(topology + '/remote-queue.json'), data=encoded)
            (directory / 'remote-job.json').write_text(json.dumps({**job, 'directory': str(directory)}, indent=2) + '\n')
        command = '/opt/containernet/.venv/bin/python ' + shlex.join([topology + '/remote-queue.py', topology + '/remote-queue.json'])
        remote(host, args.known_hosts_file, launch_command(command, topology))
        state = json.loads(remote(host, args.known_hosts_file, poll_command(topology, 0)))
        if state['code'] not in (None, 0) or (state['code'] is None and not state['alive']):
            raise RuntimeError('remote queue failed to remain alive: ' + host)
        return dict(host=host, topology=topology, runs=len(runs), alive=state['alive'], returncode=state['code'])

    with ThreadPoolExecutor(max_workers=10) as pool:
        states = list(pool.map(stage, enumerate(groups.items())))
    report = dict(status='remote_queues_launched', laptop_required=False,
                  updated_at=datetime.now(timezone.utc).isoformat(), vms=states)
    (batch / 'queue-status.json').write_text(json.dumps(report, indent=2) + '\n')
    print(json.dumps(report, indent=2), flush=True)


if __name__ == '__main__':
    main()
