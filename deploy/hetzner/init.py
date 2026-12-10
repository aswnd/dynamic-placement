#!/usr/bin/env python3
from concurrent.futures import ThreadPoolExecutor
import subprocess

from common import ASH, DEPLOY_DIR, FSN, LOADGEN_HOSTS, SIN, SSH_OPTIONS, SYSTEM_HOSTS, remote


def bootstrap(host: str, role: str) -> None:
    subprocess.run(
        ["scp", "-q", *SSH_OPTIONS, str(DEPLOY_DIR / "bootstrap_vm.py"), f"root@{host}:/tmp/bootstrap_vm.py"],
        check=True,
    )
    peers = f" {FSN} {ASH} {SIN}" if role == "system" else ""
    remote(host, f"python3 /tmp/bootstrap_vm.py {role}{peers}")


with ThreadPoolExecutor(max_workers=6) as pool:
    futures = [pool.submit(bootstrap, host, "system") for host in SYSTEM_HOSTS]
    futures += [pool.submit(bootstrap, host, "loadgen") for host in LOADGEN_HOSTS]
    for future in futures:
        future.result()

with ThreadPoolExecutor(max_workers=3) as pool:
    for future in [pool.submit(remote, host, "docker swarm leave --force >/dev/null 2>&1 || true") for host in SYSTEM_HOSTS]:
        future.result()

remote(FSN, f"docker swarm init --advertise-addr {FSN}")
manager_token = remote(FSN, "docker swarm join-token manager -q", capture=True)
remote(ASH, f"docker swarm join --token {manager_token} --advertise-addr {ASH} {FSN}:2377")
remote(SIN, f"docker swarm join --token {manager_token} --advertise-addr {SIN} {FSN}:2377")

for host, region in ((FSN, "fsn"), (ASH, "ash"), (SIN, "sin")):
    node = remote(host, "docker info --format '{{.Swarm.NodeID}}'", capture=True)
    remote(FSN, f"docker node update --label-add region={region} {node} >/dev/null")

remote(FSN, "docker node ls")
print("\nOne-time VM initialization complete. Publish images, then run deploy.py with IMAGE_TAG set.")
