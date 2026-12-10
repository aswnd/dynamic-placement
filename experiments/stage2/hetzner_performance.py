#!/usr/bin/env python3
from __future__ import annotations

import argparse
import base64
import csv
import json
import os
import re
import shlex
import subprocess
import sys
import time
from dataclasses import asdict, dataclass
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

ROOT = Path(__file__).resolve().parents[2]
sys.path[:0] = [
    str(ROOT / "deploy/hetzner"),
    str(ROOT / "experiments"),
    str(ROOT / "experiments/analysis"),
]

from common import (
    ASH,
    ASH_LOADGEN,
    FSN,
    FSN_LOADGEN,
    SIN,
    SIN_LOADGEN,
    SSH_OPTIONS,
    read_config,
    remote,
    show_stack,
    validate_config,
    wait_for_replicas,
    write_config_and_deploy,
)
from performance import summarize_client
from clock_bounds import tracking_bound
from run_helpers import (
    copy_remote_directory,
    require_safe_name,
    upload_file,
)

SYSTEMS = {"fsn": FSN, "ash": ASH, "sin": SIN}
SERVICES = ("node-fsn", "node-ash", "node-sin")
REGIONS = {
    "eu": (FSN_LOADGEN, FSN, "RT-FSN-1", "node-fsn"),
    "us": (ASH_LOADGEN, ASH, "RT-ASH-1", "node-ash"),
    "ap": (SIN_LOADGEN, SIN, "RT-SIN-1", "node-sin"),
}
TRAFFIC_LIMIT_SECONDS = 300


@dataclass(frozen=True)
class Spec:
    run: str
    mechanism: str
    state_size: int = 16 << 20
    requests_per_second: int = 50
    write_fraction: float = 0.20
    mutation_size: int = 4 << 10
    target_region: str = "us"
    repetitions: int = 5
    pair: int | None = None


def _specs() -> dict[str, Spec]:
    release = [
        Spec("S2-01", "release-then-assign", state_size=1 << 20, pair=1),
        Spec("S2-02", "release-then-assign", pair=2),
        Spec("S2-03", "release-then-assign", state_size=64 << 20, pair=3),
        Spec(
            "S2-04",
            "release-then-assign",
            requests_per_second=25,
            write_fraction=0.40,
            pair=4,
        ),
        Spec(
            "S2-05",
            "release-then-assign",
            requests_per_second=100,
            write_fraction=0.10,
            pair=5,
        ),
        Spec("S2-06", "release-then-assign", write_fraction=0.05, pair=6),
        Spec("S2-07", "release-then-assign", write_fraction=0.50, pair=7),
        Spec("S2-08", "release-then-assign", write_fraction=0.95, pair=8),
        Spec("S2-09", "release-then-assign", mutation_size=1 << 10, pair=9),
        Spec("S2-10", "release-then-assign", mutation_size=64 << 10, pair=10),
        Spec("S2-11", "release-then-assign", target_region="ap", pair=11),
    ]
    precopy = [
        Spec(
            f"S2-{number:02d}",
            "precopy",
            **{
                key: value
                for key, value in asdict(source).items()
                if key not in {"run", "mechanism", "repetitions"}
            },
        )
        for number, source in zip(range(12, 23), release, strict=True)
    ]
    additional = [
        Spec("S2-24", "precopy", write_fraction=0.95, mutation_size=64 << 10),
        Spec("S2-25", "precopy", write_fraction=0.95, mutation_size=256 << 10),
        Spec("S2-26", "precopy", write_fraction=0.95, mutation_size=1 << 20),
    ]
    return {spec.run: spec for spec in [*release, *precopy, *additional]}


SPECS = _specs()


class Inconclusive(RuntimeError):
    pass


class CorrectnessFailure(RuntimeError):
    pass


def utc_now() -> str:
    return datetime.now(UTC).isoformat(timespec="microseconds").replace("+00:00", "Z")


def atomic_json(path: Path, value: Any) -> None:
    temporary = path.with_suffix(path.suffix + ".tmp")
    temporary.write_text(
        json.dumps(value, indent=2, sort_keys=True) + "\n", encoding="utf-8"
    )
    os.replace(temporary, path)


def loadgen_image(config: dict[str, str]) -> str:
    marker = "/master-thesis-node:"
    if marker not in config.get("NODE_IMAGE", ""):
        raise RuntimeError("cannot infer load-generator image from NODE_IMAGE")
    return config["NODE_IMAGE"].replace(marker, "/master-thesis-loadgen:", 1)


def traffic_process_failed(status: str) -> bool:
    # Locust exits with 1 when any request failed. Relocation deliberately
    # creates temporary request failures, so those must be classified from the
    # recorded samples rather than from Locust's aggregate process status.
    return int(status) not in {0, 1}


def clock_bounds() -> tuple[dict[str, Any], float]:
    hosts = {
        **{f"system-{region}": host for region, host in SYSTEMS.items()},
        "loadgen-eu": FSN_LOADGEN,
        "loadgen-us": ASH_LOADGEN,
        "loadgen-ap": SIN_LOADGEN,
    }
    measurements: dict[str, Any] = {}
    maximum = 0.0
    for name, host in hosts.items():
        tracking = remote(host, "chronyc tracking", capture=True)
        try:
            bound = tracking_bound(tracking)["error_bound_ms"]
        except ValueError as error:
            raise Inconclusive(f"cannot bound clock error on {name}: {error}") from error
        maximum = max(maximum, bound)
        measurements[name] = {
            "host": host,
            "error_bound_ms": bound,
            "tracking": tracking,
        }
    return measurements, maximum


def scenario(spec: Spec, object_id: int, *, setup: bool = False) -> str:
    name = (
        f"s2_pair_{spec.pair:02d}" if spec.pair else spec.run.lower().replace("-", "_")
    )
    rate = 1 if setup else spec.requests_per_second
    methods = (
        "{read: 0, write: 1}"
        if setup
        else f"{{read: {1 - spec.write_fraction}, write: {spec.write_fraction}}}"
    )
    duration = "1s" if setup else f"{TRAFFIC_LIMIT_SECONDS}s"
    ingress = "eu" if setup else spec.target_region
    return f"""version: 1
name: {name}{"_setup" if setup else ""}
description: Stage 2 explicit relocation workload.
duration: {duration}
workloads:
  - name: relocation-object
    object: {{kind: benchmark, id: {object_id}, placement_hint: eu}}
    methods: {methods}
    initial_state_size: {spec.state_size}
    mutation_size: {spec.mutation_size}
    regions:
      eu: [{{at: 0s, rps: {rate if ingress == "eu" else 0}}}]
      us: [{{at: 0s, rps: {rate if ingress == "us" else 0}}}]
      ap: [{{at: 0s, rps: {rate if ingress == "ap" else 0}}}]
"""


def generator_command(
    image: str,
    text: str,
    region: str,
    target: str,
    remote_root: str,
    run_id: str,
    start_at: str,
    trace_seed: str,
    container: str | None = None,
) -> str:
    name = f"--name {shlex.quote(container)} " if container else ""
    stop_file = "--stop-file /results/traffic.stop" if container else ""
    return " ".join(
        (
            "docker run --rm --network host",
            name,
            f"-v {shlex.quote(remote_root)}:/results",
            shlex.quote(image),
            "--headless -u 1 -r 1 --scenario-yaml-base64",
            shlex.quote(base64.b64encode(text.encode()).decode()),
            "--load-region",
            region,
            "--target",
            shlex.quote(target + ":9090"),
            "--results-dir /results --run-id",
            shlex.quote(run_id),
            "--trace-seed",
            shlex.quote(trace_seed),
            "--start-at",
            shlex.quote(start_at),
            stop_file,
            "--max-in-flight 1000 --rpc-timeout 30s",
        )
    )


def log_text(since: str) -> str:
    return "\n".join(
        remote(
            FSN,
            f"docker service logs --raw --timestamps --since {shlex.quote(since)} prototype_{service} 2>&1",
            capture=True,
        )
        for service in SERVICES
    )


def records(text: str, object_id: int | None = None) -> list[dict[str, Any]]:
    result = []
    for line in text.splitlines():
        candidate = line[line.find("{") :] if "{" in line else ""
        try:
            value = json.loads(candidate)
        except json.JSONDecodeError:
            continue
        if isinstance(value, dict) and (
            object_id is None or str(value.get("object_id")) == str(object_id)
        ):
            result.append(value)
    return result


def wait_initial_upload(
    since: str, object_id: int, timeout: int = 240
) -> dict[str, Any]:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        hits = [
            record
            for record in records(log_text(since), object_id)
            if record.get("event") == "durability_upload"
            and record.get("phase") == "end"
            and record.get("outcome") == "ok"
            and int(record.get("garage_through", 0)) >= 1
        ]
        if hits:
            return hits[-1]
        time.sleep(2)
    raise Inconclusive("baseline write was not proved uploaded to Garage")


def wait_target_service(
    since: str, object_id: int, target_runtime: str, timeout: int = 180
) -> tuple[str, str]:
    deadline = time.monotonic() + timeout
    first: datetime | None = None
    first_text = ""
    while time.monotonic() < deadline:
        successful = [
            record
            for record in records(log_text(since), object_id)
            if record.get("event") == "object_execution"
            and record.get("phase") == "end"
            and record.get("outcome") == "ok"
            and record.get("runtime_id") == target_runtime
            and record.get("time")
        ]
        successful.sort(key=lambda record: str(record["time"]))
        for record in successful:
            observed = datetime.fromisoformat(str(record["time"]))
            if first is None:
                first, first_text = observed, str(record["time"])
            if (observed - first).total_seconds() >= 10:
                return first_text, str(record["time"])
        time.sleep(2)
    raise Inconclusive("target did not prove ten seconds of successful service")


def collect_logs(directory: Path, since: str) -> list[Path]:
    target = directory / "node-logs"
    target.mkdir()
    paths = []
    for service in SERVICES:
        path = target / f"{service}.jsonl"
        path.write_text(
            remote(
                FSN,
                f"docker service logs --raw --timestamps --since {shlex.quote(since)} prototype_{service} 2>&1",
                capture=True,
            )
            + "\n",
            encoding="utf-8",
        )
        paths.append(path)
    return paths


def start_collectors(run_id: str) -> None:
    collector = ROOT / "deploy/hetzner/resource_metrics.py"
    for region, host in SYSTEMS.items():
        root = f"/root/results/system/{run_id}/{region}/resources"
        remote(
            host,
            f"test ! -e {shlex.quote(root)}; mkdir -p /opt/prototype/experiment-tools {shlex.quote(root)}",
        )
        upload_file(
            host,
            collector,
            "/opt/prototype/experiment-tools/resource_metrics.py",
            os.environ.get("SSH", "ssh"),
            SSH_OPTIONS,
        )
        remote(
            host,
            f"nohup python3 /opt/prototype/experiment-tools/resource_metrics.py collect --region {region} "
            f"--output-dir {shlex.quote(root)} >{shlex.quote(root + '/collector.log')} 2>&1 & "
            f"echo $! >{shlex.quote(root + '/collector.pid')}",
        )


def stop_collectors(run_id: str, directory: Path) -> None:
    collector = ROOT / "deploy/hetzner/resource_metrics.py"
    errors = []
    for region, host in SYSTEMS.items():
        root = f"/root/results/system/{run_id}/{region}/resources"
        try:
            remote(
                host,
                f"pid=$(cat {shlex.quote(root + '/collector.pid')}); kill -TERM $pid 2>/dev/null || true; "
                "i=0; while kill -0 $pid 2>/dev/null && [ $i -lt 30 ]; do sleep 1; i=$((i+1)); done",
            )
            destination = directory / "resources" / region
            copy_remote_directory(
                host, root, destination, os.environ.get("SSH", "ssh"), SSH_OPTIONS
            )
            subprocess.run(
                [
                    sys.executable,
                    str(collector),
                    "rates",
                    str(destination / "container-stats.jsonl"),
                    "--output",
                    str(destination / "container-rates.csv"),
                ],
                check=True,
            )
        except Exception as error:  # noqa: BLE001 - retain evidence from every collector
            errors.append(f"{region}: {error}")
    if errors:
        raise Inconclusive("resource collection failed: " + "; ".join(errors))


def run_audit(
    directory: Path, image: str, object_id: int, host: str, samples: list[Path]
) -> None:
    remote_root = f"/root/s2-audit/{directory.name}"
    remote(
        host, f"rm -rf {shlex.quote(remote_root)}; mkdir -p {shlex.quote(remote_root)}"
    )
    try:
        arguments = []
        for index, sample in enumerate(samples):
            remote(host, f"mkdir -p {shlex.quote(remote_root + '/' + str(index))}")
            for filename in ("samples.csv", "metadata.json"):
                upload_file(
                    host,
                    sample.with_name(filename),
                    f"{remote_root}/{index}/{filename}",
                    os.environ.get("SSH", "ssh"),
                    SSH_OPTIONS,
                )
            arguments.append(f"/audit/{index}/samples.csv")
        command = (
            f"docker run --rm --network host --entrypoint python -v {shlex.quote(remote_root)}:/audit "
            f"{shlex.quote(image)} /app/benchmark_audit.py --target {FSN}:9090 --object-id {object_id} "
            f"--placement-hint eu --samples {' '.join(arguments)} --output /audit/audit.json "
            f">{shlex.quote(remote_root + '/audit.stdout')} 2>&1; "
            f"echo $? >{shlex.quote(remote_root + '/audit.status')}; true"
        )
        remote(host, command)
        report = json.loads(
            remote(
                host, f"cat {shlex.quote(remote_root + '/audit.json')}", capture=True
            )
        )
        atomic_json(directory / "audit.json", report)
        if int(
            remote(
                host, f"cat {shlex.quote(remote_root + '/audit.status')}", capture=True
            )
        ) or not report.get("passed"):
            raise CorrectnessFailure("final benchmark audit failed")
    finally:
        remote(host, f"rm -rf {shlex.quote(remote_root)}")


def reset_state() -> None:
    environment = os.environ.copy()
    environment["CONFIRM_CLEANUP"] = "DELETE_ALL_STATE"
    subprocess.run(
        [sys.executable, str(ROOT / "deploy/hetzner/reset_state.py")],
        cwd=ROOT,
        env=environment,
        check=True,
    )


def execute_repetition(
    spec: Spec,
    repetition: int,
    run_id: str,
    object_id: int,
    trace_seed: str,
    results_root: Path,
) -> int:
    run_id = require_safe_name(run_id, "run ID")
    directory = results_root.expanduser().resolve() / run_id
    directory.mkdir(parents=True, exist_ok=False)
    started = utc_now()
    traffic = scenario(spec, object_id)
    setup = scenario(spec, object_id, setup=True)
    (directory / "scenario.yaml").write_text(traffic, encoding="utf-8")
    (directory / "setup.yaml").write_text(setup, encoding="utf-8")
    manifest: dict[str, Any] = {
        "schema_version": 1,
        "run": spec.run,
        "run_id": run_id,
        "repetition": repetition,
        "environment": "hetzner",
        "status": "running",
        "started_at": started,
        "mechanism": spec.mechanism,
        "placement_policy": "static",
        "object_id": object_id,
        "trace_seed": trace_seed,
        "scientific_spec": asdict(spec),
    }
    manifest_path = directory / "manifest.json"
    atomic_json(manifest_path, manifest)
    collector_started = False
    try:
        config = read_config()
        if not config:
            raise RuntimeError("no existing Hetzner deployment")
        image = loadgen_image(config)
        reset_state()
        start = datetime.now(UTC) + timedelta(seconds=90)
        config.update(
            {
                "START_AT": start.strftime("%Y-%m-%dT%H:%M:%SZ"),
                "SCENARIO_YAML_BASE64": base64.b64encode(traffic.encode()).decode(),
                "OBJECT_ID_OFFSET": "0",
                "PLACEMENT_POLICY": "static",
                "RELOCATION_MODE": spec.mechanism,
            }
        )
        validate_config(config)
        write_config_and_deploy(config)
        if not wait_for_replicas(16, timeout=120):
            show_stack(tasks=True)
            raise Inconclusive("fresh deployment did not become healthy")
        clocks, clock_error_ms = clock_bounds()
        manifest.update(clock_measurements=clocks, clock_error_bound_ms=clock_error_ms)
        atomic_json(manifest_path, manifest)

        ingress_host, ingress_target, target_runtime, _ = REGIONS[spec.target_region]
        remote_root = f"/root/results/stage2/{run_id}"
        for host in {FSN_LOADGEN, ingress_host}:
            remote(
                host,
                f"test ! -e {shlex.quote(remote_root)}; mkdir -p {shlex.quote(remote_root)}",
            )
        setup_start = (datetime.now(UTC) + timedelta(seconds=20)).strftime(
            "%Y-%m-%dT%H:%M:%SZ"
        )
        remote(
            FSN_LOADGEN,
            generator_command(
                image,
                setup,
                "eu",
                FSN,
                remote_root,
                "setup",
                setup_start,
                trace_seed + "-setup",
            ),
        )
        initial = wait_initial_upload(started, object_id)
        atomic_json(directory / "initial-garage-proof.json", initial)

        collector_started = True
        start_collectors(run_id)
        traffic_start = datetime.now(UTC) + timedelta(seconds=30)
        start_at = traffic_start.strftime("%Y-%m-%dT%H:%M:%SZ")
        container = re.sub(r"[^A-Za-z0-9_.-]", "-", f"s2-{run_id}")[:63]
        command = generator_command(
            image,
            traffic,
            spec.target_region,
            ingress_target,
            remote_root,
            "traffic",
            start_at,
            trace_seed,
            container,
        )
        remote(
            ingress_host,
            f"nohup sh -c {shlex.quote(command + '; echo $? >' + remote_root + '/traffic.status')} "
            f">{shlex.quote(remote_root + '/traffic.log')} 2>&1 &",
        )
        time.sleep(max(0, (traffic_start - datetime.now(UTC)).total_seconds()) + 10)

        source_command = (
            "printf '__START__%s\\n' \"$(date -u +%Y-%m-%dT%H:%M:%S.%6NZ)\"; "
            "cid=$(docker ps -q --filter label=com.docker.swarm.service.name=prototype_node-fsn); "
            'test -n "$cid"; docker exec "$cid" /bin/stale-invoke relocate '
            f"--target=node-fsn:9090 --target-identity=RT-FSN-1 --object-kind=benchmark "
            f"--object-id={object_id} --target-cluster={spec.target_region} --timeout=150s; "
            "status=$?; printf '__END__%s\\n' \"$(date -u +%Y-%m-%dT%H:%M:%S.%6NZ)\"; exit $status"
        )
        relocation = subprocess.run(
            [
                *shlex.split(os.environ.get("SSH", "ssh")),
                *SSH_OPTIONS,
                f"root@{FSN}",
                source_command,
            ],
            text=True,
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
            check=False,
        )
        start_match = re.search(r"^__START__(.+)$", relocation.stdout, re.MULTILINE)
        end_match = re.search(r"^__END__(.+)$", relocation.stdout, re.MULTILINE)
        if start_match is None or end_match is None:
            raise Inconclusive(
                "relocation command has no remote clock boundary timestamps"
            )
        relocation_started = start_match.group(1)
        relocation_completed = end_match.group(1)
        relocation_output = re.sub(
            r"^__(?:START|END)__.*\n?", "", relocation.stdout, flags=re.MULTILINE
        )
        command_result = {
            "started_at": relocation_started,
            "completed_at": relocation_completed,
            "returncode": relocation.returncode,
            "output": relocation_output,
            "clock_error_bound_ms": clock_error_ms,
        }
        atomic_json(directory / "relocation-command.json", command_result)

        service_window: tuple[str, str] | None = None
        service_error: Inconclusive | None = None
        if relocation.returncode == 0:
            try:
                service_window = wait_target_service(started, object_id, target_runtime)
            except Inconclusive as error:
                service_error = error
        remote(ingress_host, f"touch {shlex.quote(remote_root + '/traffic.stop')}")
        deadline = time.monotonic() + 50
        traffic_status = ""
        while time.monotonic() < deadline:
            traffic_status = remote(
                ingress_host,
                f"cat {shlex.quote(remote_root + '/traffic.status')} 2>/dev/null || true",
                capture=True,
            )
            if traffic_status:
                break
            time.sleep(1)
        else:
            remote(
                ingress_host,
                f"docker stop --signal TERM --time 5 {shlex.quote(container)} >/dev/null 2>&1 || true",
            )
            raise Inconclusive("traffic generator did not drain cleanly")
        # Other statuses indicate that the generator itself failed (for
        # example, 137 when the container was OOM-killed).
        if traffic_process_failed(traffic_status):
            raise Inconclusive(
                f"traffic generator exited with status {traffic_status.strip()}"
            )

        copy_remote_directory(
            FSN_LOADGEN,
            remote_root,
            directory / "loadgen-setup",
            os.environ.get("SSH", "ssh"),
            SSH_OPTIONS,
        )
        if ingress_host == FSN_LOADGEN:
            traffic_source = directory / "loadgen-setup"
        else:
            copy_remote_directory(
                ingress_host,
                remote_root,
                directory / "loadgen-traffic",
                os.environ.get("SSH", "ssh"),
                SSH_OPTIONS,
            )
            traffic_source = directory / "loadgen-traffic"
        if service_error is not None:
            raise service_error
        setup_samples = next(traffic_source.glob("**/setup/samples.csv"), None)
        if setup_samples is None:
            setup_samples = next(
                (directory / "loadgen-setup").glob("**/setup/samples.csv")
            )
        traffic_samples = next(traffic_source.glob("**/traffic/samples.csv"))
        with traffic_samples.open(encoding="utf-8", newline="") as handle:
            rows = list(csv.DictReader(handle))
        if not rows:
            raise Inconclusive("traffic generator produced no samples")
        dropped = sum(row.get("status") == "DROPPED_MAX_IN_FLIGHT" for row in rows)
        successful = sum(row.get("status") == "OK" for row in rows)
        writes = sum(
            row.get("status") == "OK" and row.get("method") == "write" for row in rows
        )
        elapsed = max(float(row["scheduled_at_s"]) for row in rows)
        achieved = {
            "sample_count": len(rows),
            "successful": successful,
            "dropped": dropped,
            "observed_duration_seconds": elapsed,
            "achieved_requests_per_second": successful / elapsed if elapsed else None,
            "achieved_writes_per_second": writes / elapsed if elapsed else None,
            "achieved_mutation_bytes_per_second": writes * spec.mutation_size / elapsed
            if elapsed
            else None,
        }
        if dropped:
            raise Inconclusive(
                "generator saturated before the configured relocation result was established"
            )

        logs = collect_logs(directory, started)
        observed = [
            record
            for path in logs
            for record in records(path.read_text(encoding="utf-8"), object_id)
        ]
        operations = {
            str(record.get("operation_id"))
            for record in observed
            if record.get("event") == "relocation_stage" and record.get("operation_id")
        }
        if len(operations) != 1:
            raise Inconclusive(
                f"expected one relocation operation, found {sorted(operations)}"
            )
        if any(record.get("event") == "policy_action" for record in observed):
            raise Inconclusive(
                "automatic placement policy initiated an extra relocation"
            )
        terminal = [
            record
            for record in observed
            if record.get("event") == "relocation_stage"
            and record.get("stage") == "total"
            and record.get("phase") == "end"
        ]
        mechanism_outcome = "completed"
        if relocation.returncode and spec.run not in {"S2-24", "S2-25", "S2-26"}:
            raise Inconclusive(f"relocation command failed: {relocation.stdout}")
        if not terminal:
            raise Inconclusive("relocation has no completed total stage")
        if relocation.returncode:
            catchup = [
                record
                for record in observed
                if record.get("event") == "relocation_stage"
                and record.get("stage") == "precopy_catchup"
                and record.get("phase") == "end"
                and record.get("outcome") == "error"
            ]
            if not catchup or not any(
                "deadline" in str(record.get("error", "")).lower() for record in catchup
            ):
                raise Inconclusive(
                    "pre-copy failed for a reason other than its preparation deadline"
                )
            mechanism_outcome = "non_convergent"

        run_audit(
            directory, image, object_id, ingress_host, [setup_samples, traffic_samples]
        )
        invariant = subprocess.run(
            [
                sys.executable,
                str(ROOT / "experiments/analysis/invariant_check.py"),
                *map(str, logs),
                "--samples",
                str(setup_samples),
                str(traffic_samples),
            ],
            text=True,
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
            check=False,
        )
        (directory / "invariant.txt").write_text(invariant.stdout, encoding="utf-8")
        if invariant.returncode == 1:
            raise CorrectnessFailure("single-active invariant failed")
        if invariant.returncode:
            raise Inconclusive("invariant evidence was incomplete")
        with (directory / "relocation-summary.csv").open(
            "w", encoding="utf-8"
        ) as output:
            analysis = subprocess.run(
                [
                    sys.executable,
                    str(ROOT / "experiments/analysis/relocation_logs.py"),
                    *map(str, logs),
                    "--csv",
                    str(directory / "relocation-stages.csv"),
                ],
                text=True,
                stdout=output,
                check=False,
            )
        if analysis.returncode:
            raise Inconclusive("relocation stage analysis found no completed stages")

        metadata = json.loads(
            traffic_samples.with_name("metadata.json").read_text(encoding="utf-8")
        )
        origin = datetime.fromisoformat(metadata["actual_start_utc"])
        command_started_at = datetime.fromisoformat(relocation_started)
        command_completed_at = datetime.fromisoformat(relocation_completed)
        relocation_offset = (command_started_at - origin).total_seconds()
        end = max(float(row["scheduled_at_s"]) for row in rows) + 1
        ready_records = [
            record
            for record in observed
            if record.get("event") == "activation_ready"
            and record.get("outcome") == "ok"
            and record.get("time")
            and record.get("runtime_id") == target_runtime
        ]
        ready_at = (
            datetime.fromisoformat(str(ready_records[-1]["time"]))
            if ready_records
            else None
        )
        commits = [
            record
            for record in observed
            if record.get("event") == "relocation_stage"
            and record.get("stage") == "commit"
            and record.get("phase") == "end"
            and record.get("outcome") == "ok"
            and record.get("time")
        ]
        commit_at = (
            datetime.fromisoformat(str(commits[-1]["time"])) if commits else None
        )
        target_request_ids = {
            str(record.get("request_id"))
            for record in observed
            if record.get("event") == "object_execution"
            and record.get("phase") == "end"
            and record.get("outcome") == "ok"
            and record.get("runtime_id") == target_runtime
            and record.get("request_id")
        }
        successful_completions = [
            (
                origin + timedelta(seconds=float(row["completed_at_s"])),
                str(row.get("request_id", "")),
            )
            for row in rows
            if row.get("status") == "OK" and row.get("completed_at_s")
        ]
        last_pre_cutover = max(
            (
                completed
                for completed, _ in successful_completions
                if commit_at is not None and completed <= commit_at
            ),
            default=None,
        )
        first_target_success = min(
            (
                completed
                for completed, request_id in successful_completions
                if request_id in target_request_ids
            ),
            default=None,
        )
        during_end = (
            (first_target_success - origin).total_seconds()
            if first_target_success is not None
            else end
        )
        windows = {
            "before": summarize_client(
                [traffic_samples], max(0, relocation_offset - 10), relocation_offset
            ),
            "during": summarize_client(
                [traffic_samples], relocation_offset, max(relocation_offset, during_end)
            ),
            "after": summarize_client(
                [traffic_samples], during_end, min(end, during_end + 10)
            )
            if during_end < end
            else None,
        }
        atomic_json(directory / "request-windows.json", windows)
        atomic_json(
            directory / "measurements.json",
            {
                "operation_id": next(iter(operations)),
                "mechanism_outcome": mechanism_outcome,
                "relocation_command": command_result,
                "target_service_window": service_window,
                "command_duration_ms": (
                    command_completed_at - command_started_at
                ).total_seconds()
                * 1000,
                "command_start_to_ready_ms": (
                    (ready_at - command_started_at).total_seconds() * 1000
                    if ready_at is not None
                    else None
                ),
                "application_interruption_ms": (
                    (first_target_success - last_pre_cutover).total_seconds() * 1000
                    if first_target_success is not None and last_pre_cutover is not None
                    else None
                ),
                "commit_at": commit_at.isoformat() if commit_at is not None else None,
                "activation_ready_at": ready_at.isoformat()
                if ready_at is not None
                else None,
                "last_success_before_cutover_at": (
                    last_pre_cutover.isoformat()
                    if last_pre_cutover is not None
                    else None
                ),
                "first_target_success_at": (
                    first_target_success.isoformat()
                    if first_target_success is not None
                    else None
                ),
                "configured": asdict(spec),
                "achieved": achieved,
            },
        )
        collector_started = False
        stop_collectors(run_id, directory)
        if not wait_for_replicas(16, timeout=90):
            raise Inconclusive("deployment failed the post-run health gate")
        manifest.update(
            status="complete",
            completed_at=utc_now(),
            mechanism_outcome=mechanism_outcome,
            artifacts={
                "measurements": "measurements.json",
                "stages": "relocation-stages.csv",
                "requests": "request-windows.json",
                "audit": "audit.json",
                "invariant": "invariant.txt",
                "resources": "resources",
            },
        )
        atomic_json(manifest_path, manifest)
        print(f"COMPLETE: {directory}")
        return 0
    except CorrectnessFailure as caught:
        failure_error = caught
        status, code = "failed", 1
    except Exception as caught:  # noqa: BLE001 - every incomplete run must retain evidence
        failure_error = caught
        status, code = "inconclusive", 2
    if collector_started:
        try:
            stop_collectors(run_id, directory)
        except Exception as collector_error:  # noqa: BLE001 - preserve primary failure
            manifest["resource_collection_error"] = str(collector_error)
    manifest.update(status=status, completed_at=utc_now(), error=str(failure_error))
    atomic_json(manifest_path, manifest)
    print(f"{status.upper()}: {directory}")
    return code


def run(spec: Spec, argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description=f"Execute {spec.run} Stage 2 Hetzner relocation row"
    )
    parser.add_argument(
        "--repetition", type=int, choices=range(1, spec.repetitions + 1)
    )
    parser.add_argument(
        "--run-id", help="exact ID for one repetition; otherwise generated"
    )
    parser.add_argument("--object-id", type=int)
    parser.add_argument(
        "--trace-seed", help="shared paired-mechanism request trace seed"
    )
    parser.add_argument(
        "--results-root", type=Path, default=ROOT / "results/stage2" / spec.run
    )
    args = parser.parse_args(argv)
    if args.run_id and args.repetition is None and spec.repetitions > 1:
        parser.error("--run-id requires --repetition for a repeated row")
    repetitions = (
        [args.repetition] if args.repetition else list(range(1, spec.repetitions + 1))
    )
    stamp = datetime.now(UTC).strftime("%Y%m%dT%H%M%SZ")
    outcomes = []
    for repetition in repetitions:
        assert repetition is not None
        run_id = args.run_id or f"{spec.run}-r{repetition:02d}-{stamp}"
        if spec.repetitions == 1:
            run_id = args.run_id or f"{spec.run}-{stamp}"
        object_id = (
            args.object_id
            if args.object_id is not None
            else int(time.time()) * 100 + repetition
        )
        trace_seed = args.trace_seed or f"{spec.run}-r{repetition:02d}-{stamp}"
        if object_id < 0:
            parser.error("--object-id must be non-negative")
        outcomes.append(
            execute_repetition(
                spec, repetition, run_id, object_id, trace_seed, args.results_root
            )
        )
    return 1 if 1 in outcomes else 2 if 2 in outcomes else 0


def entry(run_name: str) -> int:
    return run(SPECS[run_name])
