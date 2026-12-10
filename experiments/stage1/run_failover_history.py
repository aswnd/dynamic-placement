#!/usr/bin/env python3
import json
import secrets
import subprocess
import sys
import time
from collections import Counter
from datetime import UTC, datetime
from pathlib import Path

from local_correctness import HEADER, IMAGE, ROOT, CorrectnessFailure, Inconclusive
from run_linearizability import IsolatedRun


def main() -> int:
    run_id = "S1-31-" + datetime.now(UTC).strftime("%Y%m%dT%H%M%SZ") + "-" + secrets.token_hex(3)
    directory = ROOT / "results/stage1/S1-31" / run_id
    directory.mkdir(parents=True, exist_ok=False)
    (directory / "samples.csv").write_text(HEADER)
    project = "failover-history-" + secrets.token_hex(4)
    runner = IsolatedRun(directory, int(datetime.now(UTC).timestamp()), project)
    probe = ROOT / "experiments/stage2/relocation_history_probe.py"
    manifest = {"schema_version": 1, "run": "S1-31", "run_id": run_id, "project": project,
                "object_id": runner.object_id, "status": "running", "started_at": datetime.now(UTC).isoformat(),
                "protocol": {"initial_state_bytes": 16777216, "mutation_bytes": 4096,
                             "clock": "one client process, time.monotonic_ns", "rpc_timeout_s": 20,
                             "source": "RT-EU-1", "target": "RT-EU-2", "fault": "compose stop node-eu-1",
                             "placement_policy": "static"}}
    (directory / "manifest.json").write_text(json.dumps(manifest, indent=2) + "\n")
    outcome = 2
    client = None
    try:
        runner.compose("down", "--volumes", "--remove-orphans", check=False)
        runner.command(["docker", "build", "-f", str(ROOT / "prototype/loadgen/Dockerfile"),
                        "-t", IMAGE, str(ROOT / "prototype")])
        runner.compose("up", "--build", "-d", "--wait")
        # Remove EU-2's lease before creating the object; placement must select EU-1.
        runner.compose("stop", "node-eu-2")
        time.sleep(18)
        runner.probe("configure", "configure")
        runner.probe("baseline-write", "write")
        runner.wait_event("durability_upload", 60, object_id=runner.object_id, phase="end", outcome="ok")
        previous = runner.incarnation_ids("RT-EU-2")
        runner.compose("start", "node-eu-2")
        runner.wait_new_incarnation("RT-EU-2", previous, 30)
        runner.probe("baseline-read", "read", target="node-eu-2:9090")
        command = ["docker", "run", "--rm", "--network", runner.network,
                   "-v", f"{probe}:/probe.py:ro", "-v", f"{directory}:/results",
                   "--entrypoint", "python", IMAGE, "/probe.py", "--object-id", str(runner.object_id),
                   "--directory", "/results", "--source", "node-eu-1", "--target", "node-eu-2",
                   "--finished-marker", "failover-finished", "--workload", "failover-history",
                   "--during-target-only"]
        with (directory / "client-output.txt").open("w") as output:
            client = subprocess.Popen(command, env=runner.env, cwd=ROOT, text=True, stdout=output,
                                      stderr=subprocess.STDOUT)
            deadline = time.monotonic() + 60
            while not (directory / "client-ready").exists() and time.monotonic() < deadline:
                if client.poll() is not None:
                    raise Inconclusive("client exited before baseline history")
                time.sleep(0.1)
            if not (directory / "client-ready").exists():
                raise Inconclusive("client did not establish baseline history")
            runner.compose("stop", "node-eu-1")
            # EU-2 receives live requests during lease expiry and lazy recovery.
            runner.wait_event("activation_ready", 105, object_id=runner.object_id,
                              startup_mode="recovery", outcome="ok", target_runtime_id="RT-EU-2")
            time.sleep(1)
            (directory / "failover-finished").touch()
            client.wait(timeout=90)
        if client.returncode:
            raise Inconclusive(f"history client exited {client.returncode}")
        history = [json.loads(line) for line in (directory / "history.jsonl").read_text().splitlines()]
        manifest["observations"] = {"total": len(history),
                                    "methods": dict(Counter(row["method"] for row in history)),
                                    "statuses": dict(Counter(row["status"] for row in history)),
                                    "phases": dict(Counter(row["phase"] for row in history))}
        runner.verify()
        checker = runner.command([sys.executable, str(ROOT / "experiments/analysis/failover_history_check.py"),
                                  str(directory)], capture=True, check=False)
        (directory / "linearizability.txt").write_text(checker.stdout or "")
        outcome = checker.returncode
        manifest["status"] = "complete" if outcome == 0 else "failed" if outcome == 1 else "inconclusive"
    except CorrectnessFailure as error:
        outcome = 1
        manifest.update(status="failed", error=str(error))
    except Exception as error:  # noqa: BLE001 - preserve artifacts and tear down after interrupted runs
        manifest.update(status="inconclusive", error=str(error))
    finally:
        (directory / "failover-finished").touch()
        if client is not None and client.poll() is None:
            try:
                client.wait(timeout=30)
            except subprocess.TimeoutExpired:
                client.terminate()
                client.wait(timeout=5)
        if not (directory / "compose.jsonl").exists():
            (directory / "compose.jsonl").write_text(
                runner.compose("logs", "--no-color", "--no-log-prefix", capture=True, check=False).stdout or "")
        cleanup = runner.compose("down", "--volumes", "--remove-orphans", check=False)
        if cleanup.returncode:
            manifest.update(status="inconclusive", cleanup_error="Compose cleanup failed")
            outcome = 2
        manifest["completed_at"] = datetime.now(UTC).isoformat()
        (directory / "manifest.json").write_text(json.dumps(manifest, indent=2) + "\n")
        for path in directory.iterdir():
            if path.is_file():
                path.chmod(0o444)
    print(f"{manifest['status'].upper()}: {directory}")
    return outcome


if __name__ == "__main__":
    raise SystemExit(main())
