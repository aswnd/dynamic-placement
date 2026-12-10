#!/usr/bin/env python3
from __future__ import annotations

import argparse
import io
import ipaddress
import subprocess
import tarfile
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
from pathlib import Path

import yaml

ROOT = Path(__file__).resolve().parents[2]
SOURCE = "/opt/master-thesis-containernet"
CONTAINERNET_COMMIT = "8e0aabef8f23def3961b30897dd486191d9bd693"
FILES = (
    "prototype",
    "deploy/containernet/Dockerfile",
    "deploy/containernet/emulate.py",
    "deploy/containernet/oracle_run.py",
    "deploy/containernet/recovery_diagnostic.py",
    "deploy/containernet/smoke-scenario.yaml",
    "deploy/hetzner/config",
    "oracle/measurements.yaml",
    "experiments/scenarios",
)

INSTALL = r"""set -eu
export DEBIAN_FRONTEND=noninteractive
apt-get update
apt-get install -y docker.io openvswitch-switch python3-venv python3-pip \
  python3-dev python3-setuptools build-essential git iproute2 iputils-ping util-linux
systemctl enable --now docker openvswitch-switch
if [ ! -d /opt/containernet/.git ]; then
  if [ -e /opt/containernet ]; then
    echo '/opt/containernet exists but is not a Git checkout' >&2; exit 1
  fi
  git clone https://github.com/containernet/containernet.git /opt/containernet
fi
git -C /opt/containernet fetch origin @COMMIT@
git -C /opt/containernet checkout --detach @COMMIT@
if [ ! -d /opt/containernet/.venv ]; then
  python3 -m venv /opt/containernet/.venv
fi
/opt/containernet/.venv/bin/pip install -e /opt/containernet
make -C /opt/containernet PYTHON=/opt/containernet/.venv/bin/python install-mnexec
cd @SOURCE@
docker build -t prototype:dev prototype
docker build -f prototype/forecast/Dockerfile -t prototype-forecast:dev prototype
docker build -f prototype/loadgen/Dockerfile -t prototype-loadgen:dev prototype
for service in node etcd garage gateway postgres forecast loadgen; do
  docker build -f deploy/containernet/Dockerfile --target "$service" \
    -t "prototype-emulation-$service" .
done
/opt/containernet/.venv/bin/python -c 'import mininet.net, yaml, docker'
for service in node etcd garage gateway postgres forecast loadgen; do
  docker image inspect "prototype-emulation-$service" >/dev/null
done
echo 'Containernet and seven emulation images ready'
"""


def hosts(path: Path) -> list[str]:
    contents = path.read_text()
    data = yaml.safe_load(contents)
    if isinstance(data, str):
        data = {"vms": [line.strip() for line in contents.splitlines() if line.strip()]}
    if (
        not isinstance(data, dict)
        or not isinstance(data.get("vms"), list)
        or not data["vms"]
    ):
        raise ValueError("VM inventory must contain a nonempty vms list")
    result = []
    for value in data["vms"]:
        try:
            address = str(ipaddress.IPv4Address(value))
        except (ipaddress.AddressValueError, TypeError) as error:
            raise ValueError(f"invalid VM address: {value!r}") from error
        if address in result:
            raise ValueError(f"duplicate VM address: {address}")
        result.append(address)
    return result


def archive() -> bytes:
    buffer = io.BytesIO()
    with tarfile.open(fileobj=buffer, mode="w:gz") as bundle:
        for name in FILES:
            path = ROOT / name
            if path.is_dir():
                for file in path.rglob("*"):
                    if (
                        file.is_file()
                        and not any(
                            part.startswith(".") or part == "__pycache__"
                            for part in file.relative_to(path).parts
                        )
                        and file.suffix != ".pyc"
                    ):
                        bundle.add(file, arcname=file.relative_to(ROOT))
            else:
                bundle.add(path, arcname=name)
    return buffer.getvalue()


def ssh_command(host: str, known_hosts: Path | None, remote_command: str) -> list[str]:
    command = [
        "ssh",
        "-o",
        "BatchMode=yes",
        "-o",
        "StrictHostKeyChecking=yes",
        "-o",
        "ConnectTimeout=10",
    ]
    if known_hosts:
        command += ["-o", f"UserKnownHostsFile={known_hosts}"]
    return [*command, f"root@{host}", remote_command]


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--vms", type=Path, default=Path(__file__).with_name("vms.yaml")
    )
    parser.add_argument("--known-hosts-file", type=Path)
    parser.add_argument("--jobs", type=int, default=10)
    parser.add_argument("--log-dir", type=Path)
    args = parser.parse_args()
    if args.jobs < 1:
        parser.error("--jobs must be positive")
    try:
        machines = hosts(args.vms)
    except (OSError, yaml.YAMLError, ValueError) as error:
        parser.error(str(error))
    known_hosts = (
        args.known_hosts_file.expanduser().resolve() if args.known_hosts_file else None
    )
    if known_hosts and not known_hosts.is_file():
        parser.error(f"known-hosts file does not exist: {known_hosts}")
    # Fail before provisioning anyone if one VM is unreachable or its host key is untrusted.
    logs = args.log_dir or ROOT / "results/provisioning" / datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S%fZ")
    logs.mkdir(parents=True, exist_ok=False)
    print(f"Provisioning logs: {logs}", flush=True)
    def preflight(host):
        with (logs / f"{host}.log").open("wb") as output:
            return subprocess.run(
                ssh_command(host, known_hosts, 'test "$(id -u)" = 0'),
                stdout=output, stderr=subprocess.STDOUT, check=False,
            ).returncode == 0
    with ThreadPoolExecutor(max_workers=args.jobs) as pool:
        checked = list(pool.map(preflight, machines))
    if not all(checked):
        failed = [host for host, ok in zip(machines, checked) if not ok]
        print(f"SSH preflight failed: {failed}; no VMs were modified", flush=True)
        return 1
    payload = archive()
    script = INSTALL.replace("@COMMIT@", CONTAINERNET_COMMIT).replace(
        "@SOURCE@", SOURCE
    )
    def install(host):
        print(f"Installing {host}", flush=True)
        try:
            with (logs / f"{host}.log").open("ab") as output:
                for command, data in (
                    (f"mkdir -p {SOURCE} && tar -xz -C {SOURCE}", payload),
                    ("bash -se", script.encode()),
                ):
                    subprocess.run(ssh_command(host, known_hosts, command), input=data,
                                   stdout=output, stderr=subprocess.STDOUT, check=True)
        except (OSError, subprocess.CalledProcessError) as error:
            print(f"FAILED {host}: {error}; see {logs / (host + '.log')}", flush=True)
            return False
        print(f"READY {host}", flush=True)
        return True
    with ThreadPoolExecutor(max_workers=args.jobs) as pool:
        installed = list(pool.map(install, machines))
    print(f"Installed {sum(installed)}/{len(machines)} VMs. Source: {SOURCE}")
    return 0 if all(installed) else 1


if __name__ == "__main__":
    raise SystemExit(main())
