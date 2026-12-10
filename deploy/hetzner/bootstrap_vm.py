#!/usr/bin/env python3
import os
import subprocess
import sys


def run(*args: str, quiet: bool = False) -> None:
    subprocess.run(args, check=True, stdout=subprocess.DEVNULL if quiet else None)


if os.geteuid() != 0:
    raise SystemExit("run as root")
if len(sys.argv) < 2 or sys.argv[1] not in {"system", "loadgen"}:
    raise SystemExit(f"usage: {sys.argv[0]} system|loadgen [swarm-peer-ip ...]")

role = sys.argv[1]
peers = sys.argv[2:]
if role == "system" and not peers:
    raise SystemExit(f"usage: {sys.argv[0]} system swarm-peer-ip [swarm-peer-ip ...]")

environment = {**os.environ, "DEBIAN_FRONTEND": "noninteractive"}
subprocess.run(["apt-get", "update"], check=True, env=environment)
packages = ["ca-certificates", "chrony", "curl", "docker.io", "jq", "rsync", "ufw"]
if role == "system":
    packages.extend(["python3-docker", "sysstat"])
subprocess.run(
    ["apt-get", "install", "-y", *packages],
    check=True,
    env=environment,
)
run("systemctl", "enable", "--now", "chrony", "docker")
subprocess.run(["chronyc", "-a", "makestep"], stdout=subprocess.DEVNULL)

run("ufw", "--force", "reset")
run("ufw", "default", "deny", "incoming")
run("ufw", "default", "allow", "outgoing")
run("ufw", "allow", "22/tcp")
if role == "system":
    for peer in peers:
        for port, protocol in (("2377", "tcp"), ("7946", "tcp"), ("7946", "udp"), ("4789", "udp")):
            run("ufw", "allow", "from", peer, "to", "any", "port", port, "proto", protocol)
    run("ufw", "allow", "9090/tcp")
    for path in (
        "/opt/prototype/data/etcd",
        "/opt/prototype/data/garage/meta",
        "/opt/prototype/data/garage/data",
        "/opt/prototype/data/postgres",
    ):
        os.makedirs(path, mode=0o755, exist_ok=True)

run("ufw", "--force", "enable")
docker_version = subprocess.run(["docker", "--version"], check=True, text=True, stdout=subprocess.PIPE).stdout.strip()
print(f"bootstrapped role={role} docker={docker_version}")
