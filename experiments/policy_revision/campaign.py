"""Shared definitions and execution for the final policy and forecast campaigns."""
from __future__ import annotations

import csv
import io
import json
import shlex
import subprocess
import tarfile
from datetime import UTC, datetime, timedelta
from pathlib import Path

import yaml

from deploy.containernet.install import SOURCE, archive as archive, ssh_command
from experiments.stage3.run_containernet_row import collect
from experiments.policy_revision.containernet import (
    CorrectnessFailure, Inconclusive, check_run,
)
from oracle.model import Oracle

ROOT = Path(__file__).resolve().parents[2]
VARIANTS = (
    "static", "fixed-oracle", "reactive-free", "reactive-aware",
    "proactive-free", "proactive-aware", "oracle",
)
SCENARIOS = tuple(
    next((ROOT / "experiments/scenarios").glob(f"{number:02d}-*.yaml")).name
    for number in range(1, 20)
)
NOISE_SCENARIOS = {3, 4, 12, 15, 17}
ERRORS = tuple(
    (
        f"{kind}{round(level * 100):03d}",
        level if kind == "a" else 0.0,
        level if kind == "p" else 0.0,
    )
    for kind in ("a", "p")
    for level in (0.2, 0.4, 0.8)
) + (("ap020", 0.2, 0.2), ("ap040", 0.4, 0.4))


def archive_contents(payload: bytes) -> dict[str, bytes]:
    with tarfile.open(fileobj=io.BytesIO(payload), mode="r:gz") as bundle:
        return {
            member.name: bundle.extractfile(member).read()
            for member in bundle.getmembers() if member.isfile()
        }


def runs_for(scenario: int, repetition: int) -> list[dict]:
    rotation = (repetition - 1) % len(VARIANTS)
    variants = VARIANTS[rotation:] + VARIANTS[:rotation]
    runs = [
        {
            "name": f"P3-{scenario:02d}-r{repetition:02d}-{variant}",
            "scenario": scenario,
            "repetition": repetition,
            "variant": variant,
            "amplitude_noise": 0.0,
            "phase_noise": 0.0,
        }
        for variant in variants
    ]
    if scenario in NOISE_SCENARIOS:
        for variant in ("proactive-free", "proactive-aware"):
            runs.extend(
                {
                    "name": f"P4-{scenario:02d}-r{repetition:02d}-{variant}-{code}",
                    "scenario": scenario,
                    "repetition": repetition,
                    "variant": variant,
                    "amplitude_noise": amplitude,
                    "phase_noise": phase,
                }
                for code, amplitude, phase in ERRORS
            )
    return runs


def check_fixed_placement(directory: Path, definition: dict, offset: int) -> None:
    expected = {
        (workload["object"]["kind"], workload["object"]["id"] + offset):
        workload["object"]["placement_hint"]
        for workload in definition["workloads"]
    }
    observed = set()
    for path in (directory / "node-logs").glob("*.jsonl"):
        for line in path.read_text().splitlines():
            if not line.startswith("{"):
                continue
            event = json.loads(line)
            if event.get("event") == "relocation_stage":
                raise ValueError("fixed placement unexpectedly relocated")
            key = (event.get("object_kind"), event.get("object_id"))
            if (
                event.get("event") == "object_execution"
                and event.get("phase") == "start"
                and key in expected
            ):
                if event.get("serving_cluster_id") != expected[key]:
                    raise ValueError(f"object {key} served outside its fixed cluster")
                observed.add(key)
    if observed != expected.keys():
        raise ValueError(
            f"missing fixed-placement execution evidence: {expected.keys() - observed}"
        )


def write_request_latency(directory: Path, name: str, run_id: str) -> None:
    latencies = []
    for region in ("eu", "us", "ap"):
        with (directory / "results" / name / region / run_id / "samples.csv").open(
            newline=""
        ) as samples:
            for row in csv.DictReader(samples):
                # Do not reward failed requests with artificially low latency.
                latencies.append(
                    float(row["latency_ms"])
                    if row["status"] == "OK" and row["latency_ms"]
                    else 30_000.0
                )
    if not latencies:
        raise ValueError("no offered requests for latency comparison")
    total = sum(Oracle.latency_cost(value) for value in latencies)
    (directory / "request-latency.json").write_text(
        json.dumps(
            {
                "offered_requests": len(latencies),
                "cumulative_request_seconds": total,
                "mean_latency_seconds_per_offered_request": total / len(latencies),
                "above_250ms": sum(value > 250 for value in latencies),
                "above_1s": sum(value > 1000 for value in latencies),
            },
            indent=2,
        ) + "\n"
    )


def execute_vm(job: dict, known_hosts: Path | None) -> dict:
    entries = job["entries"]
    first = entries[0]
    start = (datetime.now(UTC) + timedelta(seconds=120)).strftime("%Y-%m-%dT%H:%M:%SZ")
    command = [
        "/opt/containernet/.venv/bin/python", "deploy/containernet/emulate.py",
        "--scenario", first["scenario"], "--run-id", first["run_id"],
        "--start-at", start, "--object-id-offset", str(first["object_id_offset"]),
        "--trace-seed", first["trace_seed"], "--data-dir", job["topology"],
        "--placement-policy", first["placement_policy"], "--policy-run",
        "--policy-plan", job["topology"] + "/plan.json", "--relocation-mode", "precopy",
    ]
    with (job["directory"] / "emulate.log").open("w") as output:
        result = subprocess.run(
            ssh_command(job["host"], known_hosts, f"cd {SOURCE} && {shlex.join(command)}"),
            stdout=output, stderr=subprocess.STDOUT, check=False,
        )
    outcomes = []
    for entry in entries:
        local = job["directory"] / entry["run_id"]
        record = json.loads((local / "manifest.json").read_text())
        try:
            scenario = (local / "scenario.yaml").read_bytes()
            definition = yaml.safe_load(scenario)
            collect(
                job["host"], known_hosts, job["topology"], local, entry["run_id"],
                definition, entry["object_id_offset"], "batch",
            )
            observed_start = (
                (local / "runs" / entry["run_id"] / "start-at.txt").read_text().strip()
            )
            check_run(
                local, None, entry["run_id"], entry["object_id_offset"],
                scenario, observed_start,
            )
            write_request_latency(local, definition["name"], entry["run_id"])
            if record["variant"] in {"static", "fixed-oracle"}:
                check_fixed_placement(local, definition, entry["object_id_offset"])
            if entry["oracle_plan"]:
                evaluation = json.loads(
                    (local / "runs" / entry["run_id"] / "oracle-evaluation.json").read_text()
                )
                if any(move["returncode"] for move in evaluation["relocations"]):
                    raise ValueError("oracle relocation failed")
            record.update(status="complete", start_at=observed_start)
        except (
            CorrectnessFailure, Inconclusive, OSError, ValueError, KeyError,
            subprocess.CalledProcessError, tarfile.TarError,
        ) as error:
            record.update(
                status="failed" if isinstance(error, CorrectnessFailure) else "inconclusive",
                error=str(error),
            )
            (local / "manifest.json").write_text(json.dumps(record, indent=2) + "\n")
            outcomes.append(record)
            break
        (local / "manifest.json").write_text(json.dumps(record, indent=2) + "\n")
        outcomes.append(record)
    return {
        "host": job["host"],
        "emulator_returncode": result.returncode,
        "executions": outcomes,
    }
