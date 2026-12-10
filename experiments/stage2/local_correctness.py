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
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

ROOT = Path(__file__).resolve().parents[2]
COMPOSE = ROOT / "deploy/local/compose.yaml"
PROBE = ROOT / "experiments/stage1/local_probe.py"
SCENARIO = ROOT / "experiments/scenarios/00-correct-normal-execution.yaml"
IMAGE = "prototype-stage2-local-probe:dev"
HEADER = "workload,object_kind,object_id,method,request_id,operation_id,scheduled_at_s,started_at_s,completed_at_s,start_delay_ms,latency_ms,status,response_bytes,state_sequence,state_digest,operation_sequence,previous_state_digest,operation_state_digest\n"


@dataclass(frozen=True)
class Spec:
    run: str
    mechanism: str
    failpoint: str | None = None
    failpoint_node: str | None = None
    stale_routing: bool = False
    suffix_frames: int = 0
    extra_prefix_writes: int = 0


SPECS = {
    **{
        f"S2-{number}": Spec(
            f"S2-{number}", "release-then-assign", failpoint, "node-eu-1"
        )
        for number, failpoint in zip(
            range(27, 32),
            (
                "relocation.after_reserve",
                "relocation.after_mark_draining",
                "relocation.after_drain",
                "relocation.after_seal",
                "relocation.after_commit",
            ),
            strict=True,
        )
    },
    **{
        f"S2-{number}": Spec(f"S2-{number}", "precopy", failpoint, "node-eu-1")
        for number, failpoint in zip(
            range(32, 37),
            (
                "relocation.after_reserve",
                "relocation.after_mark_draining",
                "relocation.after_drain",
                "relocation.after_seal",
                "relocation.after_commit",
            ),
            strict=True,
        )
    },
    "S2-37": Spec(
        "S2-37", "precopy", "precopy.target_after_passive_prepare", "node-us-1"
    ),
    "S2-38": Spec(
        "S2-38",
        "release-then-assign-eager",
        "relocation.notification_failure",
        "node-eu-1",
    ),
    "S2-39": Spec("S2-39", "release-then-assign", stale_routing=True),
    "S2-40": Spec("S2-40", "precopy", stale_routing=True),
    "S2-41": Spec(
        "S2-41",
        "precopy",
        "precopy.stop_before_final_frame",
        "node-eu-1",
        suffix_frames=1,
    ),
    "S2-42": Spec(
        "S2-42",
        "precopy",
        "precopy.stop_before_two_final_frames",
        "node-eu-1",
        suffix_frames=2,
    ),
    "S2-43": Spec(
        "S2-43",
        "precopy",
        "precopy.stop_before_final_frame",
        "node-eu-1",
        suffix_frames=1,
        extra_prefix_writes=2,
    ),
}


class Inconclusive(RuntimeError):
    pass


class CorrectnessFailure(RuntimeError):
    pass


def events(text: str) -> list[dict[str, Any]]:
    records = []
    for line in text.splitlines():
        candidate = line[line.find("{") :] if "{" in line else ""
        try:
            record = json.loads(candidate)
        except json.JSONDecodeError:
            continue
        if isinstance(record, dict):
            records.append(record)
    return records


def verify_precopy_suffix(
    records: list[dict[str, Any]],
    object_id: int,
    suffix_frames: int,
    prefix_sequence: int,
) -> dict[str, dict[str, Any]]:
    def one(event: str, **fields: object) -> dict[str, Any]:
        matches = [
            record
            for record in records
            if record.get("event") == event
            and record.get("object_id") == object_id
            and all(record.get(key) == value for key, value in fields.items())
        ]
        if len(matches) != 1:
            raise CorrectnessFailure(
                f"expected one {event} {fields}, found {len(matches)}"
            )
        return matches[0]

    armed = one("precopy_stream_stop_armed")
    stopped = one("precopy_stream_stopped")
    seal = one("relocation_stage", stage="seal", phase="end", outcome="ok")
    if (
        stopped["sequence"] != seal["final_sequence"]
        or armed["after_sequence"] != prefix_sequence
        or armed["after_sequence"] + suffix_frames != stopped["sequence"]
    ):
        raise CorrectnessFailure(
            "the withheld frame was not the only frame after catch-up or not final"
        )
    one("precopy_target_stage", stage="accept_handover", phase="end", outcome="error")
    download = one(
        "recovery_garage", stage="download_completed_source", phase="end", outcome="ok"
    )
    replay = one(
        "replay", stage="materialize_completed_source", phase="end", outcome="ok"
    )
    if (
        download.get("checkpoint_sequence") != armed["after_sequence"]
        or download.get("checkpoint_bytes") != 0
        or download.get("downloaded_frames") != suffix_frames
        or download.get("frame_bytes", 0) <= 0
        or replay.get("final_sequence") != stopped["sequence"]
        or replay.get("applied_frames") != suffix_frames
    ):
        raise CorrectnessFailure(
            "target did not reuse the passive prefix and replay only the missing Garage frames"
        )
    return {"armed": armed, "stopped": stopped, "download": download, "replay": replay}


class Run:
    def __init__(self, spec: Spec, directory: Path, object_id: int, dry_run: bool):
        self.spec = spec
        self.directory = directory
        self.object_id = object_id
        self.dry_run = dry_run
        self.samples = directory / "samples.csv"
        self.command_status: int | None = None
        self.env = os.environ.copy()
        self.env.update(
            START_AT=datetime.now(UTC).isoformat(),
            OBJECT_ID_OFFSET="0",
            PLACEMENT_POLICY="static",
            RELOCATION_MODE=spec.mechanism,
            SCENARIO_YAML_BASE64=base64.b64encode(SCENARIO.read_bytes()).decode(),
        )
        if spec.failpoint_node:
            suffix = spec.failpoint_node.removeprefix("node-").replace("-", "_").upper()
            self.env[f"FAILPOINTS_{suffix}"] = spec.failpoint or ""

    def command(
        self,
        command: list[str],
        *,
        capture: bool = False,
        check: bool = True,
        timeout: float | None = None,
    ) -> subprocess.CompletedProcess:
        print("+", " ".join(command), flush=True)
        if self.dry_run:
            return subprocess.CompletedProcess(command, 0, "" if capture else None)
        return subprocess.run(
            command,
            cwd=ROOT,
            env=self.env,
            text=True,
            stdout=subprocess.PIPE if capture else None,
            stderr=subprocess.STDOUT if capture else None,
            check=check,
            timeout=timeout,
        )

    def compose(
        self,
        *arguments: str,
        capture: bool = False,
        check: bool = True,
        timeout: float | None = None,
    ) -> subprocess.CompletedProcess:
        return self.command(
            ["docker", "compose", "-f", str(COMPOSE), *arguments],
            capture=capture,
            check=check,
            timeout=timeout,
        )

    def logs(self) -> str:
        return (
            self.compose(
                "logs", "--no-color", "--no-log-prefix", capture=True, check=False
            ).stdout
            or ""
        )

    def wait_event(self, event: str, timeout: float, **fields: Any) -> dict[str, Any]:
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            for record in events(self.logs()):
                if record.get("event") == event and all(
                    record.get(key) == value for key, value in fields.items()
                ):
                    return record
            time.sleep(1)
        raise Inconclusive(f"timed out waiting for {event} {fields}")

    def incarnation_ids(self, runtime_id: str) -> set[str]:
        return {
            str(record["incarnation_id"])
            for record in events(self.logs())
            if record.get("event") == "runtime_incarnation_started"
            and record.get("runtime_id") == runtime_id
            and record.get("incarnation_id")
        }

    def wait_new_incarnation(
        self, runtime_id: str, previous: set[str], timeout: float
    ) -> None:
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            if self.incarnation_ids(runtime_id) - previous:
                return
            time.sleep(1)
        raise Inconclusive(f"timed out waiting for a new {runtime_id} incarnation")

    def probe(
        self,
        label: str,
        method: str,
        *,
        target: str = "node-ap-1:9090",
        expect_ok: bool = True,
        timeout: int = 30,
    ) -> bool:
        request_id = secrets.token_hex(16)
        operation_id = secrets.token_hex(16) if method == "write" else ""
        command = [
            "docker",
            "run",
            "--rm",
            "--network",
            "prototype_default",
            "-v",
            f"{PROBE}:/probe.py:ro",
            "-v",
            f"{self.directory}:/results",
            "--entrypoint",
            "python",
            IMAGE,
            "/probe.py",
            "--target",
            target,
            "--object-id",
            str(self.object_id),
            "--method",
            method,
            "--request-id",
            request_id,
            "--samples",
            "/results/samples.csv",
            "--timeout",
            str(timeout),
        ]
        if operation_id:
            command += ["--operation-id", operation_id]
        result = self.command(command, capture=True, check=False, timeout=timeout + 15)
        with (self.directory / "probe-events.jsonl").open(
            "a", encoding="utf-8"
        ) as output:
            output.write(
                json.dumps(
                    {
                        "label": label,
                        "method": method,
                        "target": target,
                        "request_id": request_id,
                        "operation_id": operation_id,
                        "returncode": result.returncode,
                        "output": result.stdout,
                    }
                )
                + "\n"
            )
        ok = result.returncode == 0
        if ok != expect_ok:
            raise CorrectnessFailure(
                f"{label}: expected {'OK' if expect_ok else 'non-OK'}, got {result.stdout}"
            )
        return ok

    def probe_until_ok(self, label: str, timeout: float = 120) -> None:
        deadline = time.monotonic() + timeout
        attempt = 0
        while time.monotonic() < deadline:
            attempt += 1
            try:
                if self.probe(f"{label}-{attempt}", "read", expect_ok=True, timeout=15):
                    return
            except CorrectnessFailure:
                time.sleep(1)
        raise Inconclusive(f"{label}: no successful read within {timeout}s")

    def setup(self) -> None:
        self.compose("down", "--volumes", "--remove-orphans", check=False)
        self.command(
            [
                "docker",
                "build",
                "-f",
                str(ROOT / "prototype/loadgen/Dockerfile"),
                "-t",
                IMAGE,
                str(ROOT / "prototype"),
            ]
        )
        self.compose("up", "--build", "-d", "--wait")
        # Placement selection is intentionally random. Remove EU-2's lease
        # while creating the object so every row has the failpoint-armed EU-1
        # runtime as its source, then restore EU-2 before the experiment.
        self.compose("stop", "node-eu-2")
        time.sleep(18)
        self.probe("configure", "configure", target="node-eu-1:9090")
        self.probe("baseline-write", "write", target="node-eu-1:9090")
        self.wait_event(
            "durability_upload", 60, object_id=self.object_id, phase="end", outcome="ok"
        )
        previous = self.incarnation_ids("RT-EU-2")
        self.compose("start", "node-eu-2")
        self.wait_new_incarnation("RT-EU-2", previous, 30)
        self.probe("baseline-read", "read", target="node-eu-2:9090")
        for index in range(self.spec.extra_prefix_writes):
            self.probe(f"prefix-write-{index + 1}", "write", target="node-eu-1:9090")
        if self.spec.extra_prefix_writes:
            self.wait_event(
                "durability_upload",
                60,
                object_id=self.object_id,
                phase="end",
                outcome="ok",
                garage_through=2 + self.spec.extra_prefix_writes,
            )

    def capture_old_placement(self) -> Path:
        path = self.directory / "old-placement.json"
        result = self.compose(
            "exec",
            "-T",
            "node-eu-1",
            "/bin/stale-invoke",
            "capture",
            "--object-kind=benchmark",
            f"--object-id={self.object_id}",
            capture=True,
        )
        path.write_text(result.stdout or "", encoding="utf-8")
        return path

    def relocate(self) -> subprocess.CompletedProcess:
        started = datetime.now(UTC).isoformat()
        (self.directory / "relocation-command.json").write_text(
            json.dumps(
                {
                    "started_at": started,
                    "source": "RT-EU-1",
                    "target_cluster": "us",
                },
                indent=2,
            )
            + "\n",
            encoding="utf-8",
        )
        result = self.compose(
            "exec",
            "-T",
            "node-eu-1",
            "/bin/stale-invoke",
            "relocate",
            "--target=node-eu-1:9090",
            "--target-identity=RT-EU-1",
            "--object-kind=benchmark",
            f"--object-id={self.object_id}",
            "--target-cluster=us",
            "--timeout=120s",
            capture=True,
            check=False,
            timeout=135,
        )
        self.command_status = result.returncode
        path = self.directory / "relocation-command.json"
        value = json.loads(path.read_text(encoding="utf-8"))
        value.update(
            completed_at=datetime.now(UTC).isoformat(),
            returncode=result.returncode,
            output=result.stdout,
        )
        path.write_text(
            json.dumps(value, indent=2, sort_keys=True) + "\n", encoding="utf-8"
        )
        return result

    def invoke_stale(self, placement: Path, method: str, suffix: str) -> str:
        remote_path = f"/old-placement-{suffix}.json"
        self.compose("cp", str(placement), f"node-eu-1:{remote_path}")
        request_id = secrets.token_hex(16)
        result = self.compose(
            "exec",
            "-T",
            "node-eu-1",
            "/bin/stale-invoke",
            "invoke",
            f"--placement={remote_path}",
            f"--method={method}",
            f"--request-id={request_id}",
            "--expect-code=Aborted",
            capture=True,
            check=False,
        )
        if result.returncode:
            raise CorrectnessFailure(
                f"stale {method} was not rejected: {result.stdout}"
            )
        with (self.directory / "stale-probes.jsonl").open(
            "a", encoding="utf-8"
        ) as output:
            output.write(
                json.dumps(
                    {
                        "phase": suffix,
                        "method": method,
                        "request_id": request_id,
                        "output": result.stdout,
                    }
                )
                + "\n"
            )
        return request_id

    def procedure(self) -> None:
        if self.spec.suffix_frames:
            with ThreadPoolExecutor(max_workers=1) as executor:
                relocation = executor.submit(self.relocate)
                self.wait_event(
                    "precopy_stream_stop_armed", 60, object_id=self.object_id
                )
                for index in range(self.spec.suffix_frames):
                    self.probe(
                        f"final-write-{index + 1}", "write", target="node-eu-1:9090"
                    )
                self.wait_event("precopy_stream_stopped", 60, object_id=self.object_id)
                result = relocation.result(timeout=135)
            if result.returncode:
                raise CorrectnessFailure(f"relocation failed: {result.stdout}")
            self.probe_until_ok("target-ready")
            self.probe("final-read", "read")
            return

        placement = self.capture_old_placement() if self.spec.stale_routing else None
        if self.spec.run == "S2-37":
            # Force the passive target to the only failpoint-armed US runtime.
            self.compose("stop", "node-us-2")
            time.sleep(18)
        result = self.relocate()
        if self.spec.run == "S2-37":
            previous = self.incarnation_ids("RT-US-2")
            self.compose("start", "node-us-2")
            self.wait_new_incarnation("RT-US-2", previous, 30)
        if self.spec.stale_routing:
            if result.returncode:
                raise Inconclusive(
                    f"successful relocation command failed: {result.stdout}"
                )
            self.probe_until_ok("target-ready")
            assert placement is not None
            stale_ids = [
                self.invoke_stale(placement, method, "before-restart")
                for method in ("read", "write")
            ]
            previous = self.incarnation_ids("RT-EU-1")
            self.compose("restart", "node-eu-1")
            self.wait_new_incarnation("RT-EU-1", previous, 30)
            stale_ids += [
                self.invoke_stale(placement, method, "after-restart")
                for method in ("read", "write")
            ]
            (self.directory / "stale-request-ids.json").write_text(
                json.dumps(stale_ids, indent=2) + "\n", encoding="utf-8"
            )
        else:
            assert self.spec.failpoint is not None
            action = "return_error" if self.spec.run == "S2-38" else "crash"
            self.wait_event(
                "failpoint_triggered", 60, name=self.spec.failpoint, action=action
            )
            self.probe_until_ok("post-failure-read", timeout=180)
        self.probe("final-read", "read")

    def verify(self) -> str:
        text = self.logs()
        (self.directory / "compose.jsonl").write_text(text, encoding="utf-8")
        records = events(text)
        if self.spec.failpoint:
            action = (
                "return_error"
                if self.spec.failpoint
                in {
                    "relocation.notification_failure",
                    "precopy.stop_before_final_frame",
                    "precopy.stop_before_two_final_frames",
                }
                else "crash"
            )
            triggered = [
                record
                for record in records
                if record.get("event") == "failpoint_triggered"
                and record.get("name") == self.spec.failpoint
                and record.get("action") == action
            ]
            if len(triggered) != 1:
                raise Inconclusive(
                    f"expected exactly one {self.spec.failpoint}/{action}, found {len(triggered)}"
                )
        if self.spec.suffix_frames:
            evidence = verify_precopy_suffix(
                records,
                self.object_id,
                self.spec.suffix_frames,
                2 + self.spec.extra_prefix_writes,
            )
            (self.directory / "suffix-evidence.json").write_text(
                json.dumps(evidence, indent=2) + "\n", encoding="utf-8"
            )
        policy_actions = [
            record for record in records if record.get("event") == "policy_action"
        ]
        if policy_actions:
            raise Inconclusive("automatic policy initiated an extra relocation")
        if self.spec.stale_routing:
            stale_ids = set(
                json.loads((self.directory / "stale-request-ids.json").read_text())
            )
            executed = {
                str(record.get("request_id"))
                for record in records
                if record.get("event") == "object_execution"
                and record.get("phase") == "start"
            }
            if stale_ids & executed:
                raise CorrectnessFailure("a stale request reached object execution")

        audit = self.command(
            [
                "docker",
                "run",
                "--rm",
                "--network",
                "prototype_default",
                "-v",
                f"{self.directory}:/results",
                "--entrypoint",
                "python",
                IMAGE,
                "/app/benchmark_audit.py",
                "--target",
                "node-ap-1:9090",
                "--object-id",
                str(self.object_id),
                "--samples",
                "/results/samples.csv",
                "--output",
                "/results/audit.json",
            ],
            check=False,
        )
        if audit.returncode:
            raise CorrectnessFailure("final benchmark audit failed")
        invariant = self.command(
            [
                sys.executable,
                str(ROOT / "experiments/analysis/invariant_check.py"),
                str(self.directory / "compose.jsonl"),
                "--samples",
                str(self.samples),
            ],
            capture=True,
            check=False,
        )
        (self.directory / "invariant.txt").write_text(
            invariant.stdout or "", encoding="utf-8"
        )
        if invariant.returncode == 1:
            raise CorrectnessFailure("single-active invariant failed")
        if invariant.returncode:
            raise Inconclusive("invariant evidence was incomplete")

        successful_relocation = any(
            record.get("event") == "relocation_stage"
            and record.get("stage")
            == (
                "commit"
                if self.spec.failpoint == "relocation.after_commit"
                else "total"
            )
            and record.get("phase") == "end"
            and record.get("outcome") == "ok"
            for record in records
        )
        reassigned = any(
            record.get("event") == "placement_reassigned" for record in records
        )
        if successful_relocation:
            return "relocation_completed"
        if reassigned:
            return "failover_recovered"
        if self.command_status != 0 and self.spec.failpoint in {
            "relocation.after_reserve",
            "precopy.target_after_passive_prepare",
        }:
            return "relocation_aborted_source_authoritative"
        raise Inconclusive("run has no explicit terminal relocation outcome")


def execute(spec: Spec, argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description=f"Execute {spec.run} local relocation correctness experiment"
    )
    parser.add_argument(
        "--run-id", default=f"{spec.run}-{datetime.now(UTC):%Y%m%dT%H%M%SZ}"
    )
    parser.add_argument(
        "--object-id", type=int, default=int(datetime.now(UTC).timestamp())
    )
    parser.add_argument(
        "--results-root", type=Path, default=ROOT / "results/stage2" / spec.run
    )
    parser.add_argument("--dry-run", action="store_true")
    args = parser.parse_args(argv)
    if not re.fullmatch(r"[A-Za-z0-9_.-]+", args.run_id):
        parser.error("--run-id may contain only letters, digits, '.', '_' and '-'")
    if args.object_id < 0:
        parser.error("--object-id must be non-negative")
    directory = args.results_root.resolve() / args.run_id
    directory.mkdir(parents=True, exist_ok=False)
    (directory / "samples.csv").write_text(HEADER, encoding="utf-8")
    manifest: dict[str, Any] = {
        "schema_version": 1,
        "run": spec.run,
        "run_id": args.run_id,
        "environment": "local-compose",
        "mechanism": spec.mechanism,
        "object_id": args.object_id,
        "fault": spec.failpoint,
        "status": "running",
        "started_at": datetime.now(UTC).isoformat(),
    }
    manifest_path = directory / "manifest.json"
    manifest_path.write_text(json.dumps(manifest, indent=2, sort_keys=True) + "\n")
    runner = Run(spec, directory, args.object_id, args.dry_run)
    outcome = 0
    try:
        runner.setup()
        runner.procedure()
        manifest.update(status="complete", terminal_outcome=runner.verify())
    except CorrectnessFailure as error:
        manifest.update(status="failed", error=str(error))
        outcome = 1
    except Exception as error:  # noqa: BLE001 - incomplete runs retain their evidence
        manifest.update(status="inconclusive", error=str(error))
        outcome = 2
    finally:
        try:
            if not args.dry_run and not (directory / "compose.jsonl").exists():
                (directory / "compose.jsonl").write_text(
                    runner.logs(), encoding="utf-8"
                )
            runner.compose("down", "--volumes", "--remove-orphans", check=False)
        except Exception as cleanup_error:  # noqa: BLE001 - cleanup must not hide evidence
            manifest.update(status="inconclusive", cleanup_error=str(cleanup_error))
            outcome = 2
        manifest["completed_at"] = datetime.now(UTC).isoformat()
        manifest_path.write_text(json.dumps(manifest, indent=2, sort_keys=True) + "\n")
    print(f"{manifest['status'].upper()}: {directory}")
    return outcome


def entry(run: str) -> int:
    return execute(SPECS[run])
