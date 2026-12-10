#!/usr/bin/env python3
from __future__ import annotations

import argparse
import json
import shlex
import sys
import time
from functools import lru_cache
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import UTC, datetime
from pathlib import Path

import yaml

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT))

from deploy.containernet.install import SOURCE, hosts
from experiments.analysis.evidence import policy_cohort
from experiments.analysis.source_archives import observation_reference
from experiments.policy_revision import campaign as revision
from experiments.policy_revision.containernet import remote, stage_images
from oracle.fixed import fixed_plan
from oracle.model import load_scenario
from oracle.plan import plan as dynamic_plan

RESULTS = ROOT / "results/containernet/forecast-repeated"
REFERENCE = ROOT / "results/stage3/placement"
SCENARIOS = {
    number: ROOT / "experiments/scenarios" / revision.SCENARIOS[number - 1]
    for number in sorted(revision.NOISE_SCENARIOS)
}
REPETITIONS = 5
SHARDS = 2
VMS_PER_SHARD = 5


def blocks() -> list[tuple[int, int]]:
    return [
        (scenario, repetition)
        for scenario in SCENARIOS
        for repetition in range(1, REPETITIONS + 1)
    ]


@lru_cache(maxsize=1)
def references():
    return policy_cohort(REFERENCE)


def archive():
    return revision.archive()


def reference_arguments():
    return ["--reference-collection", str(REFERENCE.resolve())]


def assignments(machines: list[str], selected: str | None = None) -> dict[str, list[dict]]:
    paired = references()
    groups = {host: [] for host in machines}
    for scenario, repetition in blocks():
        host = paired[scenario, "proactive-aware", repetition][0]["vm"]
        if host not in groups:
            raise ValueError("reference VM missing from inventory: " + host)
        runs = [run for run in revision.runs_for(scenario, repetition)
                if run["name"].startswith("P4-")]
        # Pair free/aware for each setting; rotate setting and policy order.
        codes = [code for code, _, _ in revision.ERRORS]
        rotation = (repetition - 1) % len(codes)
        codes = codes[rotation:] + codes[:rotation]
        for code in codes:
            pair = [run for run in runs if run["name"].endswith("-" + code)]
            if repetition % 2 == 0:
                pair.reverse()
            groups[host].extend(run for run in pair if selected is None or run["name"] == selected)
    return groups


def write_scripts(
    batch: Path,
    groups: dict[str, list[dict]],
    inventory: Path,
    known_hosts: Path | None,
    source_archive: Path | None,
) -> None:
    scripts = batch / "scripts"
    scripts.mkdir()
    for host, runs in groups.items():
        for run in runs:
            command = [
                sys.executable,
                str(Path(__file__).resolve()),
                "--only",
                run["name"],
                "--host",
                host,
                "--inventory",
                str(inventory),
                "--execute",
                *reference_arguments(),
            ]
            if known_hosts:
                command += ["--known-hosts-file", str(known_hosts)]
            if source_archive:
                command += ["--source-archive", str(source_archive)]
            script = scripts / f"{run['name']}.sh"
            script.write_text("#!/bin/sh\nset -eu\nexec " + shlex.join(command) + "\n")
            script.chmod(0o755)


def write_shards(
    batch: Path, inventory: Path, known_hosts: Path | None, offset_base: int
) -> None:
    scripts = batch / "shards"
    scripts.mkdir()
    for shard in range(1, SHARDS + 1):
        command = [
            sys.executable,
            str(Path(__file__).resolve()),
            "--shard",
            str(shard),
            "--batch-id",
            f"{batch.name}-shard-{shard:02d}",
            "--offset-base",
            str(offset_base),
            "--source-archive",
            str((batch / "source.tar.gz").resolve()),
            "--inventory",
            str(inventory),
            "--execute",
            *reference_arguments(),
        ]
        if known_hosts:
            command += ["--known-hosts-file", str(known_hosts)]
        script = scripts / f"shard-{shard:02d}.sh"
        script.write_text("#!/bin/sh\nset -eu\nexec " + shlex.join(command) + "\n")
        script.chmod(0o755)


def prepare_vm(
    host: str,
    index: int,
    runs: list[dict],
    batch: Path,
    known_hosts: Path | None,
    offset_base: int,
) -> dict:
    directory = batch / f"vm-{index + 1:02d}"
    directory.mkdir()
    topology = f"{SOURCE}/results/policy-revision/{batch.name}/vm-{index + 1:02d}"
    remote(host, known_hosts, f"mkdir -p {shlex.quote(topology)}")
    entries = []
    for number, run in enumerate(runs):
        scenario_path = SCENARIOS[run["scenario"]]
        original = scenario_path.read_bytes()
        variant = run["variant"]
        reference, _, reference_path = references()[run["scenario"], variant, run["repetition"]]
        trace_seed = f"policy-repeated-s{run['scenario']:02d}-r{run['repetition']:02d}"
        if reference["vm"] != host or reference["trace_seed"] != trace_seed:
            raise ValueError("forecast lost reference VM/seed pairing")
        if original != (reference_path / "source-scenario.yaml").read_bytes():
            raise ValueError("forecast scenario differs from reference")
        fixed_scenario, fixed_choice = (
            fixed_plan(scenario_path) if variant == "fixed-oracle" else (None, None)
        )
        scenario = (
            yaml.safe_dump(fixed_scenario, sort_keys=False).encode()
            if fixed_scenario
            else original
        )
        offset = offset_base + index * 100000 + number * 100
        run_id = f"{batch.name}-{run['name']}"
        record = {
            **run,
            "run_id": run_id,
            "status": "pending",
            "perfect_reference_observation": observation_reference(reference_path),
            "vm": host,
            "environment": "containernet",
            "isolation": "topology_reuse_node_restart_unique_object_ids",
            "trace_seed": f"policy-repeated-s{run['scenario']:02d}-r{run['repetition']:02d}",
            "object_id_offset": offset,
        }
        local = directory / run_id
        local.mkdir()
        (local / "manifest.json").write_text(json.dumps(record, indent=2) + "\n")
        (local / "source-scenario.yaml").write_bytes(original)
        (local / "scenario.yaml").write_bytes(scenario)
        if fixed_choice:
            (local / "fixed-choice.json").write_text(
                json.dumps(fixed_choice, indent=2) + "\n"
            )
        remote_path = f"{topology}/{run_id}.yaml"
        remote(host, known_hosts, f"cat > {shlex.quote(remote_path)}", data=scenario)
        plan_path = None
        if variant == "oracle":
            plan_path = f"{topology}/{run_id}-oracle.json"
            dynamic = (
                json.dumps(dynamic_plan(scenario_path, 0.02), indent=2) + "\n"
            ).encode()
            (local / "oracle-plan.json").write_bytes(dynamic)
            remote(host, known_hosts, f"cat > {shlex.quote(plan_path)}", data=dynamic)
        entries.append(
            {
                "scenario": remote_path,
                "run_id": run_id,
                "object_id_offset": offset,
                "trace_seed": record["trace_seed"],
                "amplitude_noise": run["amplitude_noise"],
                "phase_noise": run["phase_noise"],
                "error_seed": run["repetition"],
                "placement_policy": "static"
                if variant in {"static", "fixed-oracle", "oracle"}
                else "reactive"
                if variant.startswith("reactive-")
                else "proactive",
                "movement_pricing": "free"
                if variant.endswith("-free")
                else "demand-weighted",
                "oracle_plan": plan_path,
            }
        )
    remote(
        host,
        known_hosts,
        f"cat > {shlex.quote(topology + '/plan.json')}",
        data=json.dumps({"runs": entries}).encode(),
    )
    return {
        "host": host,
        "directory": directory,
        "topology": topology,
        "entries": entries,
    }


def main(argv: list[str] | None = None) -> int:
    global REFERENCE
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--inventory",
        type=Path,
        required=True,
        help="inventory containing exactly 10 provisioned VMs",
    )
    parser.add_argument("--known-hosts-file", type=Path)
    parser.add_argument(
        "--execute",
        action="store_true",
        help="contact VMs, build images, and run experiments",
    )
    parser.add_argument("--only", help="one named run from a generated script")
    parser.add_argument("--host", help="VM for --only")
    parser.add_argument("--shard", type=int, choices=range(1, SHARDS + 1))
    parser.add_argument("--offset-base", type=int)
    parser.add_argument("--source-archive", type=Path)
    parser.add_argument("--reference-collection", type=Path, default=REFERENCE)
    parser.add_argument(
        "--batch-id", default=f"forecast-repeated-{datetime.now(UTC):%Y%m%dT%H%M%S%fZ}"
    )
    args = parser.parse_args(argv)
    REFERENCE = args.reference_collection.expanduser().resolve()
    references.cache_clear()
    if args.batch_id in {"", ".", ".."} or not all(
        character.isalnum() or character in "-_" for character in args.batch_id
    ):
        parser.error("--batch-id must be a safe single path component")
    if args.only and args.only not in {
        run["name"]
        for scenario, repetition in blocks()
        for run in revision.runs_for(scenario, repetition)
        if run["name"].startswith("P4-")
    }:
        parser.error("unknown --only run")
    if args.shard and (args.only or args.host or not args.source_archive):
        parser.error(
            "--shard requires --source-archive and cannot be combined with --only or --host"
        )
    if args.host and not args.only:
        parser.error("--host requires --only")
    if args.offset_base is not None and args.offset_base < 0:
        parser.error("--offset-base must be non-negative")
    known_hosts = (
        args.known_hosts_file.expanduser().resolve() if args.known_hosts_file else None
    )
    if known_hosts and not known_hosts.is_file():
        parser.error("--known-hosts-file does not exist")
    try:
        machines = hosts(args.inventory)
    except (OSError, ValueError) as error:
        parser.error(str(error))
    if len(machines) != SHARDS * VMS_PER_SHARD:
        parser.error("repeated-forecast requires exactly 10 VMs, including for --only")
    if args.host and args.host not in machines:
        parser.error("--host must name a VM in the inventory")
    groups = assignments(machines, args.only)
    if args.host:
        selected_runs = [run for runs in groups.values() for run in runs]
        if any(run not in groups[args.host] for run in selected_runs):
            parser.error("--host must match the reference VM")
        groups = {host: selected_runs if host == args.host else [] for host in machines}
    if args.shard:
        assigned = machines[
            (args.shard - 1) * VMS_PER_SHARD : args.shard * VMS_PER_SHARD
        ]
        groups = {host: groups[host] for host in assigned}

    current_source = archive() if args.source_archive or not args.only else None
    if args.source_archive:
        frozen_source = args.source_archive.read_bytes()
        if revision.archive_contents(
            current_source
        ) != revision.archive_contents(frozen_source):
            parser.error(
                "source differs from frozen repeated-forecast campaign; plan a new campaign after changes"
            )
    else:
        frozen_source = current_source
    offset_base = (
        args.offset_base
        if args.offset_base is not None
        else int(time.time() * 1000) * 100000
    )
    batch = RESULTS / args.batch_id
    if args.shard and args.execute and batch.exists():
        completed = set()
        attempt = 0
        original_groups = {
            host: [run["name"] for run in runs] for host, runs in groups.items()
        }
        while batch.exists():
            previous = json.loads((batch / "plan.json").read_text())
            if attempt == 0 and previous["groups"] != original_groups:
                parser.error("existing shard batch has a different VM assignment")
            previous_source = batch / "source.tar.gz"
            if previous_source.exists() and revision.archive_contents(previous_source.read_bytes()) != revision.archive_contents(frozen_source):
                parser.error("existing shard attempt used another source archive")
            for manifest in batch.glob("vm-*/*/manifest.json"):
                record = json.loads(manifest.read_text())
                if record["status"] == "complete":
                    completed.add(record["name"])
            attempt += 1
            batch = RESULTS / f"{args.batch_id}-retry-{attempt:02d}"
        groups = {
            host: [run for run in runs if run["name"] not in completed]
            for host, runs in groups.items()
        }
        if not any(groups.values()):
            print(f"All shard runs validated in {attempt} attempt(s)")
            return 0
        offset_base += attempt * 10_000_000
    batch.mkdir(parents=True, exist_ok=False)
    inventory_path = args.inventory.resolve()
    if args.shard is None and args.only is None:
        (batch / "source.tar.gz").write_bytes(frozen_source)
        inventory_path = (batch / "inventory.yaml").resolve()
        inventory_path.write_text(yaml.safe_dump({"vms": machines}))
    write_scripts(
        batch,
        groups,
        inventory_path,
        known_hosts,
        args.source_archive or (batch / "source.tar.gz" if args.only is None else None),
    )
    if args.shard is None and args.only is None:
        write_shards(batch, inventory_path, known_hosts, offset_base)
    (batch / "plan.json").write_text(
        json.dumps(
            {
                "movement_pricing": ["free", "demand-weighted"],
                "shard": args.shard,
                "offset_base": offset_base,
                "repetitions": REPETITIONS,
                "reference_collection": str(REFERENCE),
                "error_settings": revision.ERRORS,
                "scenarios": list(SCENARIOS),
                "groups": {
                    host: [run["name"] for run in runs] for host, runs in groups.items()
                },
            },
            indent=2,
        )
        + "\n"
    )
    print(
        json.dumps(
            {
                "batch": str(batch),
                "runs": sum(map(len, groups.values())),
                "scripts": str(batch / "scripts"),
                "shard_scripts": str(batch / "shards")
                if args.shard is None and args.only is None
                else None,
            },
            indent=2,
        )
    )
    if not args.execute:
        return 0
    active = [
        (machines.index(host), host, runs) for host, runs in groups.items() if runs
    ]
    for _, host, _ in active:
        remote(
            host,
            known_hosts,
            'test "$(id -u)" = 0 && '
            "! docker ps --format '{{.Names}}' | grep -q '^mn\\.' && "
            "! pgrep -f '[e]mulate.py' >/dev/null",
        )
    for index, host, _ in active:
        evidence = remote(host, known_hosts,
                          "uname -a; cat /etc/os-release; nproc; free -b; df -B1 /; "
                          "docker version; git -C /opt/containernet rev-parse HEAD; "
                          "/opt/containernet/.venv/bin/pip freeze")
        (batch / f"vm-{index + 1:02d}-environment.txt").write_bytes(evidence or b"")
    payload = frozen_source if frozen_source is not None else archive()
    (batch / "source.tar.gz").write_bytes(payload)
    with ThreadPoolExecutor(max_workers=len(active)) as pool:
        builds = [
            pool.submit(
                stage_images,
                host,
                known_hosts,
                payload,
                batch / f"vm-{index + 1:02d}-build.log",
            )
            for index, host, _ in active
        ]
        for build in as_completed(builds):
            build.result()
    with ThreadPoolExecutor(max_workers=len(active)) as pool:
        preparations = [
            pool.submit(prepare_vm, host, index, runs, batch, known_hosts, offset_base)
            for index, host, runs in active
        ]
        jobs = [task.result() for task in as_completed(preparations)]
    with ThreadPoolExecutor(max_workers=len(jobs)) as pool:
        outcomes = [
            task.result()
            for task in as_completed(
                [pool.submit(revision.execute_vm, job, known_hosts) for job in jobs]
            )
        ]
    (batch / "results.json").write_text(json.dumps(outcomes, indent=2) + "\n")
    passed = sum(
        entry["status"] == "complete"
        for outcome in outcomes
        for entry in outcome["executions"]
    )
    expected = sum(len(runs) for _, _, runs in active)
    print(f"{passed}/{expected} validated executions: {batch}")
    return (
        0
        if passed == expected
        and all(outcome["emulator_returncode"] == 0 for outcome in outcomes)
        else 1
    )


if __name__ == "__main__":
    raise SystemExit(main())
