"""Transport, image staging, and validation for the final Containernet campaigns."""
from __future__ import annotations

import argparse
import json
import subprocess
from pathlib import Path

import yaml

from deploy.containernet.install import SOURCE, ssh_command
from experiments.stage3.analysis import (
    CorrectnessFailure, Inconclusive as Inconclusive, analyze, validate_generator_artifacts,
)
from deploy.hetzner.resource_metrics import write_rates

REGIONS = ("eu", "us", "ap")


def remote(
    host: str, known_hosts: Path | None, command: str, *, data: bytes | None = None
) -> bytes:
    return subprocess.run(
        ssh_command(host, known_hosts, command),
        input=data, check=True, stdout=subprocess.PIPE,
    ).stdout


def check_run(
    directory: Path, spec, run_id: str, offset: int, scenario: bytes, start_at: str
) -> None:
    definition = yaml.safe_load(scenario)
    samples = [
        directory / "results" / definition["name"] / region / run_id / "samples.csv"
        for region in REGIONS
    ]
    validate_generator_artifacts(
        samples, scenario.decode(), {f"loadgen-{region}": 0 for region in REGIONS}
    )
    reports = []
    for workload in definition["workloads"]:
        object_id = workload["object"]["id"] + offset
        report = json.loads(
            (directory / "results" / f"audit-{object_id}.json").read_text()
        )
        if not report.get("passed"):
            raise CorrectnessFailure(f"final audit failed for object {object_id}")
        reports.append(report)
    (directory / "audit.json").write_text(
        json.dumps({"passed": True, "objects": reports}, indent=2) + "\n"
    )
    logs = []
    target = directory / "node-logs"
    target.mkdir()
    for region in ("fsn", "ash", "sin"):
        path = target / f"node-{region}.jsonl"
        path.write_bytes(
            (directory / "runs" / run_id / f"node-{region}.jsonl").read_bytes()
        )
        logs.append(path)
    resource_dir = directory / "resources" / "emulated-host"
    resource_dir.mkdir(parents=True)
    raw = directory / "runs" / run_id / "container-stats.jsonl"
    with raw.open() as samples_file:
        if sum(1 for _ in samples_file) < 18:
            raise ValueError(
                "resource sampler did not capture two rounds of node/database stats"
            )
    write_rates(argparse.Namespace(input=raw, output=resource_dir / "container-rates.csv"))
    duration_text = str(definition["duration"])
    duration = float(duration_text[:-1]) * {"s": 1, "m": 60, "h": 3600}[duration_text[-1]]
    analyze(directory, samples, logs, duration, 0, start_at)


def stage_images(
    host: str, known_hosts: Path | None, payload: bytes, log: Path
) -> None:
    remote(host, known_hosts, f"tar -xz -C {SOURCE}", data=payload)
    builds = [
        "docker build -t prototype:dev prototype",
        "docker build -f prototype/forecast/Dockerfile -t prototype-forecast:dev prototype",
        "docker build -f prototype/loadgen/Dockerfile -t prototype-loadgen:dev prototype",
        *(
            f"docker build -f deploy/containernet/Dockerfile --target {service} -t prototype-emulation-{service} ."
            for service in ("node", "forecast", "loadgen")
        ),
    ]
    with log.open("w") as output:
        subprocess.run(
            ssh_command(host, known_hosts, f"cd {SOURCE} && {' && '.join(builds)}"),
            stdout=output, stderr=subprocess.STDOUT, check=True,
        )
