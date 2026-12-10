#!/usr/bin/env python3
from __future__ import annotations

import argparse
import base64
import json
import os
import re
import secrets
import subprocess
import sys
import time
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
COMPOSE = ROOT / "deploy/local/compose.yaml"
FAULTS = ROOT / "deploy/local/compose.faults.yaml"
FAULT_ENV = ROOT / "deploy/local/faults/compose.env"
PARTITION = ROOT / "deploy/local/faults/dependency_partition.py"
PROBE = Path(__file__).with_name("local_probe.py")
SCENARIO = ROOT / "experiments/scenarios/00-correct-normal-execution.yaml"
IMAGE = "prototype-stage1-local-probe:dev"
HEADER = "workload,object_kind,object_id,method,request_id,operation_id,scheduled_at_s,started_at_s,completed_at_s,start_delay_ms,latency_ms,status,response_bytes,state_sequence,state_digest,operation_sequence,previous_state_digest,operation_state_digest\n"


@dataclass(frozen=True)
class Spec:
    run: str
    failpoint: str | None = None
    partition: str | None = None


SPECS = {
    "S1-19": Spec("S1-19", "normal.after_execution@4"),
    "S1-20": Spec("S1-20", "normal.after_persistence@4"),
    "S1-21": Spec("S1-21", partition="etcd"),
    "S1-22": Spec("S1-22", partition="postgres-eu"),
    "S1-23": Spec("S1-23", partition="garage"),
    "S1-24": Spec("S1-24", "recovery.before_target_active@1"),
    "S1-25": Spec("S1-25", "failover.after_source_seal@1"),
    "S1-26": Spec("S1-26", "failover.after_tail_upload@1"),
    "S1-27": Spec("S1-27", "failover.after_source_done@1"),
    "S1-28": Spec("S1-28", "failover.after_target_active@1"),
}


class Inconclusive(RuntimeError): pass
class CorrectnessFailure(RuntimeError): pass


def events(text: str) -> list[dict]:
    result = []
    for line in text.splitlines():
        try:
            value = json.loads(line)
        except json.JSONDecodeError:
            continue
        if isinstance(value, dict): result.append(value)
    return result


def expected_failpoint(spec: Spec) -> tuple[str, int] | None:
    if not spec.failpoint: return None
    name, _, count = spec.failpoint.partition("@")
    return name, int(count or "1")


class Run:
    def __init__(self, spec: Spec, directory: Path, object_id: int, dry_run: bool):
        self.spec, self.dir, self.object_id, self.dry = spec, directory, object_id, dry_run
        self.samples = directory / "samples.csv"
        self.overlay = spec.partition is not None
        self.partitioned = False
        self.env = os.environ.copy()
        self.env.update(START_AT=datetime.now(timezone.utc).isoformat(), OBJECT_ID_OFFSET="0",
                        PLACEMENT_POLICY="static", RELOCATION_MODE="release-then-assign",
                        SCENARIO_YAML_BASE64=base64.b64encode(SCENARIO.read_bytes()).decode())
        if spec.run in ("S1-19", "S1-20"): self.env["FAILPOINTS_EU_1"] = spec.failpoint or ""
        if spec.run >= "S1-24": self.env["FAILPOINTS_EU_2"] = spec.failpoint or ""

    def compose(self, *args: str, capture=False, check=True) -> subprocess.CompletedProcess:
        cmd = ["docker", "compose"]
        if self.overlay: cmd += ["--env-file", str(FAULT_ENV)]
        cmd += ["-f", str(COMPOSE)]
        if self.overlay: cmd += ["-f", str(FAULTS)]
        cmd += list(args)
        return self.command(cmd, capture=capture, check=check)

    def command(self, cmd: list[str], capture=False, check=True, timeout=None):
        print("+", " ".join(cmd), flush=True)
        if self.dry: return subprocess.CompletedProcess(cmd, 0, "" if capture else None)
        return subprocess.run(cmd, env=self.env, text=True, stdout=subprocess.PIPE if capture else None,
                              stderr=subprocess.STDOUT if capture else None, check=check, timeout=timeout)

    def probe(self, label: str, method: str, target="node-eu-1:9090", expect="OK", timeout=30):
        rid, oid = secrets.token_hex(16), secrets.token_hex(16) if method == "write" else ""
        command = ["docker", "run", "--rm", "--network", "prototype_default",
                   "-v", f"{PROBE}:/probe.py:ro", "-v", f"{self.dir}:/results", "--entrypoint", "python",
                   IMAGE, "/probe.py", "--target", target, "--object-id", str(self.object_id), "--method", method,
                   "--request-id", rid, "--samples", "/results/samples.csv", "--timeout", str(timeout)]
        if oid: command += ["--operation-id", oid]
        result = self.command(command, capture=True, check=False, timeout=timeout + 15)
        (self.dir / "probe-events.jsonl").open("a", encoding="utf-8").write(json.dumps(
            {"label": label, "method": method, "target": target, "request_id": rid,
             "operation_id": oid, "returncode": result.returncode, "output": result.stdout}) + "\n")
        actual = "OK" if result.returncode == 0 else "NON_OK"
        if expect != actual: raise CorrectnessFailure(f"{label}: expected {expect}, got {actual}: {result.stdout}")

    def wait_event(self, event: str, timeout: float, after: datetime | None = None, **fields):
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            text = self.compose("logs", "--no-color", "--no-log-prefix", capture=True, check=False).stdout or ""
            for record in events(text):
                if record.get("event") != event or not all(record.get(k) == v for k, v in fields.items()):
                    continue
                timestamp = record.get("time")
                if after is not None and (not timestamp or datetime.fromisoformat(str(timestamp)) < after):
                    continue
                return record
            time.sleep(1)
        raise Inconclusive(f"timed out after {timeout}s waiting for {event} {fields}")

    def incarnation_ids(self, runtime_id: str) -> set[str]:
        text = self.compose("logs", "--no-color", "--no-log-prefix", capture=True, check=False).stdout or ""
        return {str(record["incarnation_id"]) for record in events(text)
                if record.get("event") == "runtime_incarnation_started"
                and record.get("runtime_id") == runtime_id and record.get("incarnation_id")}

    def wait_new_incarnation(self, runtime_id: str, previous: set[str], timeout: float):
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            current = self.incarnation_ids(runtime_id)
            if current - previous:
                return
            time.sleep(1)
        raise Inconclusive(f"timed out after {timeout}s waiting for a new {runtime_id} incarnation")

    def partition(self, action: str, dependency: str):
        self.command([sys.executable, str(PARTITION), action, "node-eu-1", dependency])
        self.partitioned = action == "down"

    @staticmethod
    def wait_partition_duration(started: float):
        time.sleep(max(0, 60 - (time.monotonic() - started)))

    def setup(self):
        self.compose("down", "--volumes", "--remove-orphans", check=False)
        self.command(["docker", "build", "-f", str(ROOT / "prototype/loadgen/Dockerfile"), "-t", IMAGE, str(ROOT / "prototype")])
        self.compose("up", "--build", "-d", "--wait")
        self.probe("configure", "configure")
        self.probe("baseline-write", "write")
        self.probe("baseline-read", "read")

    def procedure(self):
        n = self.spec.run
        if n in ("S1-19", "S1-20"):
            previous = self.incarnation_ids("RT-EU-1")
            self.probe("trigger-write", "write", expect="NON_OK")
            name, hit = expected_failpoint(self.spec) or ("", 0)
            self.wait_event("failpoint_triggered", 20, name=name, hit=hit, action="crash")
            self.wait_new_incarnation("RT-EU-1", previous, 30)
            self.probe("recovery-read", "read", target="node-eu-2:9090", timeout=60)
        elif n == "S1-21":
            capture = self.dir / "old-placement.json"
            result = self.compose("exec", "-T", "node-eu-1", "/bin/stale-invoke", "capture",
                                  "--object-kind=benchmark", f"--object-id={self.object_id}", capture=True)
            capture.write_text(result.stdout, encoding="utf-8")
            partition_started = time.monotonic(); self.partition("down", "etcd"); time.sleep(18)
            self.wait_event("runtime_fenced", 10, runtime_id="RT-EU-1")
            self.compose("cp", str(capture), "node-eu-1:/old-placement.json")
            self.compose("exec", "-T", "node-eu-1", "/bin/stale-invoke", "invoke",
                         "--placement=/old-placement.json", "--method=read", "--expect-code=Aborted")
            self.probe("recovery-drive", "read", target="node-eu-2:9090", timeout=60)
            self.wait_event("placement_reassigned", 30, target_runtime_id="RT-EU-2")
            self.wait_partition_duration(partition_started); self.partition("up", "etcd")
            self.probe("post-recovery-read", "read", target="node-eu-2:9090")
        elif n == "S1-22":
            partition_started = time.monotonic()
            self.partition("down", "postgres-eu"); self.probe("partitioned-write", "write", expect="NON_OK", timeout=30)
            self.wait_partition_duration(partition_started); self.partition("up", "postgres-eu")
            self.probe("post-restore-read", "read", timeout=60)
        elif n == "S1-23":
            partition_started = time.monotonic()
            partition_started_at = datetime.now(timezone.utc)
            self.partition("down", "garage"); self.probe("backlogged-write", "write")
            upload = self.wait_event("durability_upload", 20, after=partition_started_at,
                                     phase="start", object_id=self.object_id)
            self.wait_partition_duration(partition_started); self.partition("up", "garage")
            self.wait_event("durability_upload", 60, phase="end", outcome="ok", object_id=self.object_id,
                            first_sequence=upload["first_sequence"], last_sequence=upload["last_sequence"])
            self.probe("post-catchup-read", "read")
        else:
            previous = self.incarnation_ids("RT-EU-2")
            self.compose("stop", "node-eu-1")
            time.sleep(18)
            self.probe("recovery-trigger", "read", target="node-eu-2:9090", expect="NON_OK", timeout=60)
            name, hit = expected_failpoint(self.spec) or ("", 0)
            self.wait_event("failpoint_triggered", 30, name=name, hit=hit, action="crash")
            self.wait_new_incarnation("RT-EU-2", previous, 30)
            self.probe("recovery-read", "read", target="node-eu-2:9090", timeout=120)
            self.wait_event("activation_ready", 30, object_id=self.object_id,
                            startup_mode="recovery", outcome="ok")

    def verify(self):
        logs = self.compose("logs", "--no-color", "--no-log-prefix", capture=True).stdout or ""
        (self.dir / "compose.jsonl").write_text(logs, encoding="utf-8")
        records = events(logs)
        expected = expected_failpoint(self.spec)
        if expected:
            matched = [r for r in records if r.get("event") == "failpoint_triggered" and r.get("name") == expected[0]
                       and r.get("hit") == expected[1] and r.get("action") == "crash"]
            if len(matched) != 1: raise Inconclusive(f"expected exactly one {expected}, found {len(matched)}")
        names = {record.get("event") for record in records}
        if self.spec.run == "S1-21" and not {"runtime_fenced", "failure_detected", "placement_reassigned"} <= names:
            raise Inconclusive("missing lease-loss fencing or recovery events")
        if self.spec.run in ("S1-22", "S1-23") and "placement_reassigned" in names:
            raise CorrectnessFailure("dependency partition reassigned placement while the owner lease remained valid")
        if self.spec.run == "S1-23" and "durability_upload" not in names:
            raise Inconclusive("missing Garage upload-attempt/catch-up event")
        audit = self.command(["docker", "run", "--rm", "--network", "prototype_default", "-v", f"{self.dir}:/results",
                              "--entrypoint", "python", IMAGE, "/app/benchmark_audit.py", "--target", "node-eu-2:9090",
                              "--object-id", str(self.object_id), "--samples", "/results/samples.csv",
                              "--output", "/results/audit.json"], check=False)
        if audit.returncode: raise CorrectnessFailure("final benchmark audit failed")
        inv = self.command([sys.executable, str(ROOT / "experiments/analysis/invariant_check.py"),
                            str(self.dir / "compose.jsonl"), "--samples", str(self.samples)], capture=True, check=False)
        (self.dir / "invariant.txt").write_text(inv.stdout or "", encoding="utf-8")
        if inv.returncode == 1: raise CorrectnessFailure("single-active invariant failed")
        if inv.returncode: raise Inconclusive("invariant evidence was incomplete")


def execute(spec: Spec, argv=None) -> int:
    p = argparse.ArgumentParser(description=f"Execute {spec.run} local Compose correctness experiment")
    p.add_argument("--run-id", default=f"{spec.run}-{datetime.now(timezone.utc):%Y%m%dT%H%M%SZ}")
    p.add_argument("--object-id", type=int, default=int(datetime.now(timezone.utc).timestamp()))
    p.add_argument("--results-root", type=Path, default=ROOT / "results/stage1" / spec.run)
    p.add_argument("--dry-run", action="store_true", help="print commands without requiring Docker")
    a = p.parse_args(argv)
    if not re.fullmatch(r"[A-Za-z0-9_.-]+", a.run_id):
        p.error("--run-id may contain only letters, digits, '.', '_' and '-'")
    if a.object_id < 0:
        p.error("--object-id must be non-negative")
    directory = a.results_root.resolve() / a.run_id
    directory.mkdir(parents=True, exist_ok=False)
    (directory / "samples.csv").write_text(HEADER, encoding="utf-8")
    manifest = {"schema_version": 1, "run": spec.run, "run_id": a.run_id, "object_id": a.object_id,
                "implementation_cohort": "after-placement-cache-updates",
                "status": "running", "fault": spec.failpoint or spec.partition,
                "started_at": datetime.now(timezone.utc).isoformat()}
    (directory / "manifest.json").write_text(
        json.dumps(manifest, indent=2, sort_keys=True) + "\n", encoding="utf-8"
    )
    runner = Run(spec, directory, a.object_id, a.dry_run)
    outcome = 0
    try:
        runner.setup(); runner.procedure(); runner.verify()
        manifest["status"] = "complete"
    except CorrectnessFailure as error:
        manifest.update(status="failed", error=str(error)); outcome = 1
    except Exception as error:
        manifest.update(status="inconclusive", error=str(error)); outcome = 2
    finally:
        try:
            if runner.partitioned: runner.partition("up", spec.partition or "")
            if spec.run >= "S1-24": runner.compose("start", "node-eu-1", check=False)
            if not a.dry_run and not (directory / "compose.jsonl").exists():
                (directory / "compose.jsonl").write_text(runner.compose("logs", "--no-color", "--no-log-prefix", capture=True, check=False).stdout or "", encoding="utf-8")
            runner.compose("down", "--volumes", "--remove-orphans", check=False)
        except Exception as cleanup_error:
            manifest.update(status="inconclusive", cleanup_error=str(cleanup_error)); outcome = 2
        manifest["completed_at"] = datetime.now(timezone.utc).isoformat()
        (directory / "manifest.json").write_text(json.dumps(manifest, indent=2, sort_keys=True) + "\n", encoding="utf-8")
        for path in directory.iterdir():
            if path.is_file(): path.chmod(0o444)
    print(f"{manifest['status'].upper()}: {directory}")
    return outcome


def entry(run: str) -> int: return execute(SPECS[run])
