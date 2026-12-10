#!/usr/bin/env python3
import argparse
import json
import secrets
import subprocess
import sys
import time
from collections import Counter
from datetime import UTC, datetime
from pathlib import Path

from local_correctness import (
    HEADER,
    IMAGE,
    ROOT,
    CorrectnessFailure,
    Inconclusive,
    Run,
    Spec,
)


class IsolatedRun(Run):
    def __init__(self, spec: Spec, directory: Path, object_id: int, project: str):
        super().__init__(spec, directory, object_id, False)
        self.env["COMPOSE_PROJECT_NAME"] = project
        self.network = f"{project}_default"

    def command(self, command, **kwargs):
        return super().command([self.network if arg == "prototype_default" else arg for arg in command], **kwargs)


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("mechanism", choices=("release-then-assign", "precopy"))
    args = parser.parse_args()
    label = "S2-44" if args.mechanism == "release-then-assign" else "S2-45"
    run_id = label + "-" + datetime.now(UTC).strftime("%Y%m%dT%H%M%SZ") + "-" + secrets.token_hex(3)
    directory = ROOT / "results/stage2" / label / run_id
    directory.mkdir(parents=True, exist_ok=False)
    (directory / "samples.csv").write_text(HEADER, encoding="utf-8")
    project = "relocation-history-" + secrets.token_hex(4)
    runner = IsolatedRun(Spec(label, args.mechanism), directory, int(datetime.now(UTC).timestamp()), project)
    manifest = {"schema_version": 1, "run": label, "run_id": run_id,
                "project": project, "object_id": runner.object_id, "mechanism": args.mechanism,
                "status": "running", "started_at": datetime.now(UTC).isoformat(),
                "clock": "one client process, time.monotonic_ns",
                "initial_state_bytes": 16777216, "mutation_bytes": 4096}
    (directory / "manifest.json").write_text(json.dumps(manifest, indent=2) + "\n")
    outcome = 2
    client = None
    try:
        runner.setup()
        command = ["docker", "run", "--rm", "--network", runner.network,
                   "-v", f"{Path(__file__).with_name('relocation_history_probe.py')}:/probe.py:ro",
                   "-v", f"{directory}:/results", "--entrypoint", "python", IMAGE,
                   "/probe.py", "--object-id", str(runner.object_id), "--directory", "/results"]
        with (directory / "client-output.txt").open("w") as output:
            client = subprocess.Popen(command, env=runner.env, cwd=ROOT, text=True, stdout=output,
                                      stderr=subprocess.STDOUT)
            deadline = time.monotonic() + 60
            while not (directory / "client-ready").exists() and time.monotonic() < deadline:
                if client.poll() is not None:
                    raise Inconclusive("client exited before baseline history was established")
                time.sleep(0.1)
            if not (directory / "client-ready").exists():
                raise Inconclusive("client did not establish baseline history")
            result = runner.relocate()
            # Keep the client issuing calls through the target's first service,
            # rather than ending the handover window at command completion.
            time.sleep(1)
            (directory / "relocation-finished").touch()
            client.wait(timeout=90)
        if client.returncode:
            raise Inconclusive(f"history client exited {client.returncode}")
        if result.returncode:
            raise Inconclusive(f"relocation command exited {result.returncode}: {result.stdout}")
        history = [json.loads(line) for line in (directory / "history.jsonl").read_text().splitlines()]
        manifest["observations"] = {"total": len(history),
                                    "methods": dict(Counter(row["method"] for row in history)),
                                    "statuses": dict(Counter(row["status"] for row in history)),
                                    "phases": dict(Counter(row["phase"] for row in history))}
        runner.verify()
        checker = runner.command([sys.executable, str(ROOT / "experiments/analysis/relocation_history_check.py"),
                                  str(directory)], capture=True, check=False)
        (directory / "linearizability.txt").write_text(checker.stdout or "")
        outcome = checker.returncode
        manifest["status"] = "complete" if outcome == 0 else "failed" if outcome == 1 else "inconclusive"
    except CorrectnessFailure as error:
        outcome = 1
        manifest.update(status="failed", error=str(error))
    except Exception as error:  # noqa: BLE001 - preserve artifacts and clean up on any interrupted run
        manifest.update(status="inconclusive", error=str(error))
    finally:
        (directory / "relocation-finished").touch()
        if client is not None and client.poll() is None:
            try:
                client.wait(timeout=30)
            except subprocess.TimeoutExpired:
                client.terminate()
                client.wait(timeout=5)
        if not (directory / "compose.jsonl").exists():
            (directory / "compose.jsonl").write_text(runner.logs())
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
