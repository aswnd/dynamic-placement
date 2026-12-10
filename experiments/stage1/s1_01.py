#!/usr/bin/env python3
from __future__ import annotations

import argparse
import base64
import csv
import json
import os
import shlex
import shutil
import subprocess
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any


ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "deploy" / "hetzner"))
sys.path.insert(0, str(ROOT / "experiments"))
sys.path.insert(0, str(ROOT / "experiments" / "analysis"))

from common import (  # noqa: E402
    ASH, ASH_LOADGEN, FSN, FSN_LOADGEN, SIN, SIN_LOADGEN, SSH_OPTIONS,
    read_config, remote, show_stack, validate_config, wait_for_replicas,
    write_config_and_deploy,
)
from helpers import write_json  # noqa: E402
from clock_bounds import tracking_bound  # noqa: E402
from performance import combine_intervals, summarize, summarize_resources, write_latency_breakdown  # noqa: E402
from run_helpers import (  # noqa: E402
    copy_remote_directory, require_safe_name, start_ssh, upload_file, wait_processes,
)


SCENARIO = ROOT / "experiments" / "scenarios" / "00-correct-normal-execution.yaml"
REGIONS = {
    "eu": (FSN_LOADGEN, FSN),
    "us": (ASH_LOADGEN, ASH),
    "ap": (SIN_LOADGEN, SIN),
}
SYSTEMS = {"fsn": FSN, "ash": ASH, "sin": SIN}
SERVICES = ("node-fsn", "node-ash", "node-sin")
SCENARIO_NAME = "correct-normal-execution"
BASE_OBJECT_ID = 101
RUN_SECONDS = 600

class Inconclusive(RuntimeError):
    pass

class CorrectnessFailure(RuntimeError):
    pass


def utc(value: datetime) -> str:
    return value.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def loadgen_image(config: dict[str, str]) -> str:
    node_image = config.get("NODE_IMAGE", "")
    marker = "/master-thesis-node:"
    if marker not in node_image:
        raise ValueError("cannot infer the load-generator image from deployed NODE_IMAGE")
    return node_image.replace(marker, "/master-thesis-loadgen:", 1)


def clock_measurements() -> tuple[dict[str, Any], float]:
    measurements: dict[str, Any] = {}
    maximum_ms = 0.0
    hosts = {**{f"system-{key}": value for key, value in SYSTEMS.items()}, **{
        f"loadgen-{region}": values[0] for region, values in REGIONS.items()
    }}
    for name, host in hosts.items():
        output = remote(host, "chronyc tracking", capture=True)
        try:
            bound = tracking_bound(output)["error_bound_ms"]
        except ValueError as error:
            raise Inconclusive(f"cannot bound clock error on {name}: {error}") from error
        maximum_ms = max(maximum_ms, bound)
        measurements[name] = {"host": host, "error_bound_ms": bound, "tracking": output}
    return measurements, maximum_ms


def latest_network_baseline() -> Path | None:
    baseline = ROOT / "results/network/wan"
    if all((baseline / name).is_file() for name in ("collection.json", "metadata.json", "samples.csv", "summary.csv")):
        return baseline
    return None


def generator_command(
    image: str, scenario_b64: str, region: str, target: str, run_id: str,
    object_offset: int, start_at: str,
) -> str:
    result_root = "/root/results"
    return " ".join([
        "set -eu;", f"test ! -e {shlex.quote(f'{result_root}/{SCENARIO_NAME}/{region}/{run_id}')};",
        f"mkdir -p {result_root};", "docker run --rm --network host",
        f"--name {shlex.quote(run_id + '-' + region)}", f"-v {result_root}:/results",
        shlex.quote(image), "--headless -u 1 -r 1",
        "--scenario-yaml-base64", shlex.quote(scenario_b64),
        "--load-region", region, "--object-id-offset", str(object_offset),
        "--target", shlex.quote(target + ":9090"), "--results-dir /results",
        "--run-id", shlex.quote(run_id), "--start-at", shlex.quote(start_at),
        "--max-in-flight 1000 --rpc-timeout 30s",
    ])


def collect_logs(run_dir: Path, since: str) -> list[Path]:
    directory = run_dir / "node-logs"
    directory.mkdir()
    paths = []
    for service in SERVICES:
        path = directory / f"{service}.jsonl"
        path.write_text(
            remote(
                FSN,
                f"docker service logs --raw --timestamps --since {shlex.quote(since)} prototype_{service}",
                capture=True,
            ) + "\n",
            encoding="utf-8",
        )
        paths.append(path)
    return paths


def run_audit(
    run_dir: Path, sample_paths: list[Path], image: str, object_id: int,
) -> dict[str, Any]:
    remote_dir = f"/root/s1-audit/{run_dir.name}"
    remote(FSN_LOADGEN, f"rm -rf {shlex.quote(remote_dir)}; mkdir -p {shlex.quote(remote_dir)}")
    try:
        for path in sample_paths:
            region = path.parent.name
            remote(FSN_LOADGEN, f"mkdir -p {shlex.quote(f'{remote_dir}/{region}')}")
            upload_file(
                FSN_LOADGEN, path, f"{remote_dir}/{region}/samples.csv",
                os.environ.get("SSH", "ssh"), SSH_OPTIONS,
            )
            metadata = path.with_name("metadata.json")
            upload_file(
                FSN_LOADGEN, metadata, f"{remote_dir}/{region}/metadata.json",
                os.environ.get("SSH", "ssh"), SSH_OPTIONS,
            )
        sample_args = " ".join(
            shlex.quote(f"/audit/{path.parent.name}/samples.csv") for path in sample_paths
        )
        command = (
            f"docker run --rm --network host --entrypoint python -v {shlex.quote(remote_dir)}:/audit "
            f"{shlex.quote(image)} /app/benchmark_audit.py --target {FSN}:9090 "
            f"--object-id {object_id} --placement-hint eu --samples {sample_args} "
            f"--output /audit/audit.json >{shlex.quote(remote_dir + '/audit.stdout')} 2>&1; "
            f"echo $? >{shlex.quote(remote_dir + '/audit.status')}; true"
        )
        remote(FSN_LOADGEN, command)
        report = json.loads(remote(FSN_LOADGEN, f"cat {shlex.quote(remote_dir)}/audit.json", capture=True))
        (run_dir / "audit.json").write_text(json.dumps(report, indent=2, sort_keys=True) + "\n")
        status = int(remote(FSN_LOADGEN, f"cat {shlex.quote(remote_dir)}/audit.status", capture=True))
        if status != 0 or not report.get("passed"):
            raise CorrectnessFailure(f"benchmark audit failed with status {status}")
        return report
    finally:
        remote(FSN_LOADGEN, f"rm -rf {shlex.quote(remote_dir)}")


def analyze(run_dir: Path, samples: list[Path], logs: list[Path], clock_skew_ms: float) -> None:
    analysis_path = ROOT / "experiments" / "analysis"
    write_json(
        run_dir / "performance.json",
        summarize(samples, logs, 60, 600, clock_skew_ms, require_breakdown=True),
    )
    write_latency_breakdown(
        run_dir / "latency-breakdown.csv", samples, logs, 0, 600,
        clock_skew_ms, require_breakdown=True,
    )
    intervals = [path.with_name("intervals.csv") for path in samples]
    combine_intervals(intervals, run_dir / "timeseries.csv")
    rates = sorted(run_dir.glob("resources/*/container-rates.csv"))
    start_at = json.loads((run_dir / "manifest.json").read_text(encoding="utf-8"))["start_at"]
    write_json(
        run_dir / "resources.json",
        summarize_resources(rates, start_at, 60, 600),
    )
    performance = json.loads((run_dir / "performance.json").read_text(encoding="utf-8"))
    saturated = bool(performance["whole_run_outcomes"]["dropped"])
    invariant = subprocess.run([
        sys.executable, str(analysis_path / "invariant_check.py"), *map(str, logs),
        "--samples", *map(str, samples), "--clock-skew-ms", str(clock_skew_ms),
    ], text=True, stdout=subprocess.PIPE, stderr=subprocess.STDOUT)
    (run_dir / "invariant.txt").write_text(invariant.stdout, encoding="utf-8")
    if invariant.returncode == 1:
        raise CorrectnessFailure("single-active invariant failed")
    if invariant.returncode:
        raise Inconclusive(f"invariant checker exited with status {invariant.returncode}")
    if saturated:
        raise Inconclusive("generator saturated in a non-capacity run")


def validate_sample_counts(samples: list[Path]) -> None:
    expected = {"eu": 15_000, "us": 15_000, "ap": 0}
    for path in samples:
        for required in (path, path.with_name("intervals.csv"), path.with_name("metadata.json")):
            if not required.is_file():
                raise Inconclusive(f"load-generator artifact is missing: {required}")
        with path.open(encoding="utf-8", newline="") as handle:
            observed = sum(1 for _ in csv.DictReader(handle))
        region = path.parent.name
        if observed != expected[region]:
            raise Inconclusive(
                f"{region} generator recorded {observed} of {expected[region]} offered requests"
            )


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--run-id", help="globally unique run ID; defaults to a UTC timestamp")
    parser.add_argument("--object-id-offset", type=int, help="fresh object-ID offset; defaults to a UTC timestamp")
    parser.add_argument("--start-delay-seconds", type=int, default=180)
    parser.add_argument("--results-root", type=Path, default=ROOT / "results" / "stage1" / "S1-01")
    parser.add_argument("--network-baseline", type=Path, default=latest_network_baseline())
    args = parser.parse_args()
    if args.object_id_offset is not None and args.object_id_offset < 0:
        parser.error("--object-id-offset must be non-negative")
    if args.start_delay_seconds < 60:
        parser.error("--start-delay-seconds must be at least 60")
    return args


def main() -> int:
    args = parse_args()
    now = datetime.now(timezone.utc)
    stamp = now.strftime("%Y%m%dT%H%M%SZ")
    run_id = require_safe_name(args.run_id or f"S1-01-{stamp}", "run ID")
    object_offset = args.object_id_offset if args.object_id_offset is not None else int(now.strftime("%Y%m%d%H%M%S"))
    run_dir = args.results_root.expanduser().resolve() / run_id
    run_dir.mkdir(parents=True, exist_ok=False)
    scenario_text = SCENARIO.read_text(encoding="utf-8")
    (run_dir / "scenario.yaml").write_text(scenario_text, encoding="utf-8")
    manifest: dict[str, Any] = {
        "schema_version": 1,
        "run": "S1-01",
        "run_id": run_id,
        "implementation_cohort": "after-placement-cache-updates",
        "status": "running",
        "orchestrator_started_at": utc(now),
        "scenario": str(SCENARIO.relative_to(ROOT)),
        "object_id_offset": object_offset,
        "effective_object_id": BASE_OBJECT_ID + object_offset,
        "placement_policy": "static",
        "environment": "hetzner",
        "fault": None,
        "generator": {"users": 1, "max_in_flight": 1000, "rpc_timeout_seconds": 30},
        "command": [str(Path(sys.argv[0]).resolve()), *sys.argv[1:]],
    }
    manifest_path = run_dir / "manifest.json"
    manifest_path.write_text(json.dumps(manifest, indent=2, sort_keys=True) + "\n")
    try:
        config = read_config()
        if not config:
            raise RuntimeError("no Hetzner deployment exists; run deploy.py once before this run")
        image = loadgen_image(config)
        for region, (host, _) in REGIONS.items():
            remote(host, f"test ! -e /root/results/{SCENARIO_NAME}/{region}/{run_id}")
        for physical, host in SYSTEMS.items():
            remote(
                host,
                f"set -eu; test ! -e /root/results/system/{run_id}/{physical}/resources; "
                "python3 -c 'import docker'; command -v iostat >/dev/null",
            )
        start = datetime.now(timezone.utc) + timedelta(seconds=args.start_delay_seconds)
        start_at = utc(start)
        config.update({
            "START_AT": start_at,
            "SCENARIO_YAML_BASE64": base64.b64encode(scenario_text.encode()).decode(),
            "OBJECT_ID_OFFSET": str(object_offset),
            "PLACEMENT_POLICY": "static",
        })
        validate_config(config)
        print(f"Reconfiguring the existing deployment for {run_id} (start {start_at})...")
        write_config_and_deploy(config)
        if not wait_for_replicas(16):
            show_stack(tasks=True)
            raise RuntimeError("timed out waiting for the existing Swarm to converge")
        clocks, clock_skew_ms = clock_measurements()
        manifest.update({
            "start_at": start_at,
            "clock_measurements": clocks,
            "clock_error_bound_ms": clock_skew_ms,
        })
        if args.network_baseline:
            baseline = args.network_baseline.expanduser().resolve()
            if not baseline.is_dir():
                raise RuntimeError(f"network baseline does not exist: {baseline}")
            shutil.copytree(baseline, run_dir / "network-baseline")
            manifest["network_baseline"] = "network-baseline"
        manifest_path.write_text(json.dumps(manifest, indent=2, sort_keys=True) + "\n")

        collector_source = ROOT / "deploy" / "hetzner" / "resource_metrics.py"
        if (start - datetime.now(timezone.utc)).total_seconds() < 60:
            raise RuntimeError("less than 60 seconds remain before the coordinated start; increase --start-delay-seconds")
        collection_seconds = max(1, int((start - datetime.now(timezone.utc)).total_seconds())) + RUN_SECONDS + 45
        processes = {}
        for physical, host in SYSTEMS.items():
            remote_path = f"/root/results/system/{run_id}/{physical}/resources"
            remote(host, f"test ! -e {shlex.quote(remote_path)}; mkdir -p /opt/prototype/experiment-tools")
            upload_file(
                host, collector_source, "/opt/prototype/experiment-tools/resource_metrics.py",
                os.environ.get("SSH", "ssh"), SSH_OPTIONS,
            )
            command = (
                f"python3 /opt/prototype/experiment-tools/resource_metrics.py collect --region {physical} "
                f"--duration {collection_seconds} --output-dir {shlex.quote(remote_path)}"
            )
            processes[f"metrics-{physical}"] = start_ssh(
                host, command, run_dir / "orchestrator-logs" / f"metrics-{physical}.log",
                os.environ.get("SSH", "ssh"), SSH_OPTIONS,
            )
        scenario_b64 = config["SCENARIO_YAML_BASE64"]
        for region, (load_host, target) in REGIONS.items():
            processes[f"loadgen-{region}"] = start_ssh(
                load_host,
                generator_command(image, scenario_b64, region, target, run_id, object_offset, start_at),
                run_dir / "orchestrator-logs" / f"loadgen-{region}.log",
                os.environ.get("SSH", "ssh"), SSH_OPTIONS,
            )
        loadgen_processes = {f"loadgen-{region}" for region in REGIONS}
        manifest["process_exit_statuses"] = wait_processes(processes, loadgen_processes)
        manifest_path.write_text(json.dumps(manifest, indent=2, sort_keys=True) + "\n")

        for region, (host, _) in REGIONS.items():
            copy_remote_directory(
                host, f"/root/results/{SCENARIO_NAME}/{region}/{run_id}",
                run_dir / "loadgen" / region, os.environ.get("SSH", "ssh"), SSH_OPTIONS,
            )
        for physical, host in SYSTEMS.items():
            destination = run_dir / "resources" / physical
            copy_remote_directory(
                host, f"/root/results/system/{run_id}/{physical}/resources", destination,
                os.environ.get("SSH", "ssh"), SSH_OPTIONS,
            )
            subprocess.run([
                sys.executable, str(collector_source), "rates", str(destination / "container-stats.jsonl"),
                "--output", str(destination / "container-rates.csv"),
            ], check=True)

        samples = [run_dir / "loadgen" / region / "samples.csv" for region in REGIONS]
        validate_sample_counts(samples)
        run_audit(run_dir, samples, image, BASE_OBJECT_ID + object_offset)
        logs = collect_logs(run_dir, manifest["orchestrator_started_at"])
        analyze(run_dir, samples, logs, clock_skew_ms)
        manifest["status"] = "complete"
        manifest["completed_at"] = utc(datetime.now(timezone.utc))
        manifest["artifacts"] = {
            "performance": "performance.json", "timeseries": "timeseries.csv",
            "resources": "resources.json", "latency_breakdown": "latency-breakdown.csv",
            "audit": "audit.json", "invariant": "invariant.txt",
            "samples": [f"loadgen/{region}/samples.csv" for region in REGIONS],
            "node_logs": [str(path.relative_to(run_dir)) for path in logs],
        }
        manifest_path.write_text(json.dumps(manifest, indent=2, sort_keys=True) + "\n")
        print(f"S1-01 complete: {run_dir}")
        return 0
    except CorrectnessFailure as error:
        manifest["status"] = "failed"
        manifest["completed_at"] = utc(datetime.now(timezone.utc))
        manifest["error"] = str(error)
        manifest_path.write_text(json.dumps(manifest, indent=2, sort_keys=True) + "\n")
        return 1
    except Exception as error:
        manifest["status"] = "inconclusive"
        manifest["completed_at"] = utc(datetime.now(timezone.utc))
        manifest["error"] = str(error)
        manifest_path.write_text(json.dumps(manifest, indent=2, sort_keys=True) + "\n")
        return 2


if __name__ == "__main__":
    raise SystemExit(main())
