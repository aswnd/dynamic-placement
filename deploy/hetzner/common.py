#!/usr/bin/env python3
from __future__ import annotations

import base64
import binascii
import io
import ipaddress
import math
import os
import re
import shlex
import subprocess
import tarfile
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
DEPLOY_DIR = ROOT / "deploy" / "hetzner"
VM_CONFIG = Path(os.environ.get("VM_CONFIG", DEPLOY_DIR / "vms.yaml")).expanduser()


def load_vm_config(path: Path) -> dict[str, str]:
    expected = {(region, role) for region in ("fsn", "ash", "sin") for role in ("system", "loadgen")}
    addresses: dict[tuple[str, str], str] = {}
    region: str | None = None

    try:
        lines = path.read_text().splitlines()
    except OSError as error:
        raise SystemExit(f"Cannot read VM configuration {path}: {error}") from error

    for line_number, raw_line in enumerate(lines, start=1):
        content = raw_line.split("#", 1)[0].rstrip()
        if not content.strip():
            continue
        if not content[0].isspace():
            match = re.fullmatch(r"(fsn|ash|sin):", content)
            if not match:
                raise SystemExit(f"Invalid VM configuration at {path}:{line_number}: {raw_line}")
            region = match.group(1)
            continue
        if region is None:
            raise SystemExit(f"VM role without a region at {path}:{line_number}")
        match = re.fullmatch(r"\s+(system|loadgen):\s*([^\s]+)\s*", content)
        if not match:
            raise SystemExit(f"Invalid VM configuration at {path}:{line_number}: {raw_line}")
        key = (region, match.group(1))
        if key in addresses:
            raise SystemExit(f"Duplicate {region}.{key[1]} address in {path}")
        value = match.group(2).strip("'\"")
        try:
            addresses[key] = str(ipaddress.IPv4Address(value))
        except ipaddress.AddressValueError as error:
            raise SystemExit(f"Invalid IPv4 address for {region}.{key[1]} in {path}: {value}") from error

    missing = expected - addresses.keys()
    if missing:
        names = ", ".join(f"{region}.{role}" for region, role in sorted(missing))
        raise SystemExit(f"Missing VM addresses in {path}: {names}")
    return {f"{region}_{role}": address for (region, role), address in addresses.items()}


_VM_ADDRESSES = load_vm_config(VM_CONFIG)


def vm_address(environment_name: str, config_name: str) -> str:
    value = os.environ.get(environment_name, _VM_ADDRESSES[config_name])
    try:
        return str(ipaddress.IPv4Address(value))
    except ipaddress.AddressValueError as error:
        raise SystemExit(f"Invalid IPv4 address in {environment_name}: {value}") from error


FSN = vm_address("FSN", "fsn_system")
ASH = vm_address("ASH", "ash_system")
SIN = vm_address("SIN", "sin_system")
FSN_LOADGEN = vm_address("FSN_LOADGEN", "fsn_loadgen")
ASH_LOADGEN = vm_address("ASH_LOADGEN", "ash_loadgen")
SIN_LOADGEN = vm_address("SIN_LOADGEN", "sin_loadgen")
SYSTEM_HOSTS = (FSN, ASH, SIN)
LOADGEN_HOSTS = (FSN_LOADGEN, ASH_LOADGEN, SIN_LOADGEN)


def ssh_options(known_hosts_file: str | None = None) -> tuple[str, ...]:
    path = known_hosts_file or os.environ.get("SSH_KNOWN_HOSTS_FILE")
    if path:
        return (
            "-o", "BatchMode=yes",
            "-o", "StrictHostKeyChecking=yes",
            "-o", f"UserKnownHostsFile={Path(path).expanduser()}",
        )
    return (
        "-o", "BatchMode=yes",
        "-o", "StrictHostKeyChecking=no",
        "-o", "UserKnownHostsFile=/dev/null",
    )


SSH_OPTIONS = ssh_options()


def run(args: list[str], *, input_text: str | None = None, capture: bool = False) -> str:
    result = subprocess.run(
        args,
        input=input_text,
        text=True,
        check=True,
        stdout=subprocess.PIPE if capture else None,
    )
    return result.stdout.strip() if capture else ""


def remote(host: str, command: str, *, input_text: str | None = None, capture: bool = False) -> str:
    ssh = shlex.split(os.environ.get("SSH", "ssh"))
    return run([*ssh, *SSH_OPTIONS, f"root@{host}", command], input_text=input_text, capture=capture)


def parse_config(text: str) -> dict[str, str]:
    return dict(line.split("=", 1) for line in text.splitlines() if "=" in line)


def read_config() -> dict[str, str] | None:
    text = remote(FSN, "cat /opt/prototype/deployment.env 2>/dev/null || true", capture=True)
    return parse_config(text) if text else None


def validate_config(config: dict[str, str]) -> None:
    start_at = config.get("START_AT", "")
    if not re.fullmatch(r"\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}Z", start_at):
        raise SystemExit("START_AT must use UTC format YYYY-MM-DDTHH:MM:SSZ.")

    scenario = config.get("SCENARIO_YAML_BASE64", "")
    try:
        decoded_scenario = base64.b64decode(scenario, validate=True).decode("utf-8")
    except (binascii.Error, UnicodeDecodeError) as error:
        raise SystemExit("SCENARIO_YAML_BASE64 must contain base64-encoded UTF-8 YAML.") from error
    if not decoded_scenario.strip():
        raise SystemExit("SCENARIO_YAML_BASE64 must not encode an empty scenario.")

    if not re.fullmatch(r"\d+", config.get("OBJECT_ID_OFFSET", "")):
        raise SystemExit("OBJECT_ID_OFFSET must be a non-negative integer.")
    if config.get("PLACEMENT_POLICY") not in {"static", "reactive", "proactive"}:
        raise SystemExit("PLACEMENT_POLICY must be static, reactive, or proactive.")
    if config.get("RELOCATION_MODE", "precopy") not in {
        "release-then-assign",
        "release-then-assign-eager",
        "precopy",
    }:
        raise SystemExit(
            "RELOCATION_MODE must be release-then-assign, release-then-assign-eager, or precopy."
        )

    try:
        amplitude_noise = float(config.get("FORECAST_AMPLITUDE_NOISE", "0"))
        phase_noise = float(config.get("FORECAST_PHASE_NOISE", "0"))
    except ValueError as error:
        raise SystemExit("Forecast noise values must be numbers.") from error
    if not math.isfinite(amplitude_noise) or amplitude_noise < 0:
        raise SystemExit("FORECAST_AMPLITUDE_NOISE must be finite and non-negative.")
    if not math.isfinite(phase_noise) or not 0 <= phase_noise < 1:
        raise SystemExit("FORECAST_PHASE_NOISE must be finite and in [0, 1).")
    if not re.fullmatch(r"-?\d+", config.get("FORECAST_ERROR_SEED", "1")):
        raise SystemExit("FORECAST_ERROR_SEED must be an integer.")


def write_config_and_deploy(config: dict[str, str]) -> None:
    content = "".join(f"{name}={value}\n" for name, value in config.items())
    remote(
        FSN,
        "set -eu; "
        "cat > /opt/prototype/deployment.next.env; "
        "cd /opt/prototype/source/deploy/hetzner; "
        "set -a; . /opt/prototype/deployment.next.env; set +a; "
        "docker stack deploy --resolve-image never -c stack.yaml prototype; "
        "mv /opt/prototype/deployment.next.env /opt/prototype/deployment.env",
        input_text=content,
    )


def _remote_bytes(host: str, command: str, data: bytes) -> None:
    ssh = shlex.split(os.environ.get("SSH", "ssh"))
    subprocess.run([*ssh, *SSH_OPTIONS, f"root@{host}", command], input=data, check=True)


def upload_deploy_directory() -> None:
    archive = io.BytesIO()
    with tarfile.open(fileobj=archive, mode="w:gz") as tar:
        tar.add(DEPLOY_DIR, arcname="deploy/hetzner", filter=lambda info: None if "__pycache__" in info.name else info)
    _remote_bytes(
        FSN,
        "rm -rf /opt/prototype/source && mkdir -p /opt/prototype/source && "
        "tar -xzf - -C /opt/prototype/source",
        archive.getvalue(),
    )


def wait_for_replicas(expected: int, *, zero: bool = False, timeout: int = 90) -> bool:
    target = "0/0" if zero else "1/1"
    for _ in range(timeout):
        replicas = remote(FSN, "docker stack services prototype --format '{{.Replicas}}'", capture=True)
        updates = remote(
            FSN,
            "docker stack services -q prototype | xargs docker service inspect "
            "--format '{{if .UpdateStatus}}{{.UpdateStatus.State}}{{else}}none{{end}}'",
            capture=True,
        )
        converged = all(state in {"none", "completed"} for state in updates.splitlines())
        if sum(line == target for line in replicas.splitlines()) == expected and converged:
            return True
        time.sleep(1)
    return False


def show_stack(*, tasks: bool = False) -> None:
    remote(FSN, "docker stack ps prototype --no-trunc" if tasks else "docker stack services prototype")


def garage_node_id(host: str, service: str) -> str:
    command = (
        f"c=$(docker ps -q --filter label=com.docker.swarm.service.name=prototype_{service}); "
        'docker exec "$c" /garage node id | head -1'
    )
    return remote(host, command, capture=True)


def initialize_garage() -> None:
    fsn_id = garage_node_id(FSN, "garage-fsn")
    ash_id = garage_node_id(ASH, "garage-ash")
    sin_id = garage_node_id(SIN, "garage-sin")
    container = "c=$(docker ps -q --filter label=com.docker.swarm.service.name=prototype_garage-fsn); "
    remote(
        FSN,
        container
        + f'docker exec "$c" /garage node connect {shlex.quote(ash_id)}; '
        + f'docker exec "$c" /garage node connect {shlex.quote(sin_id)}',
    )
    time.sleep(3)

    node_ids = (fsn_id.split("@", 1)[0], ash_id.split("@", 1)[0], sin_id.split("@", 1)[0])
    commands = [
        f'/garage layout assign -z fsn -c 20GB {shlex.quote(node_ids[0])}',
        f'/garage layout assign -z ash -c 20GB {shlex.quote(node_ids[1])}',
        f'/garage layout assign -z sin -c 20GB {shlex.quote(node_ids[2])}',
        "/garage layout apply --version 1",
        # Public, format-valid dummy credentials matching stack.yaml.
        "/garage key import --yes -n prototype GK00000000000000000000000000000000 "
        "0000000000000000000000000000000000000000000000000000000000000000",
        "/garage bucket create object-frames",
        "/garage bucket allow --read --write --owner object-frames --key prototype",
    ]
    remote(FSN, container + "; ".join(f'docker exec "$c" {command}' for command in commands))
