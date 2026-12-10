#!/usr/bin/env python3
import argparse
import json
import secrets
import sys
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
    def __init__(self, directory: Path, object_id: int, project: str):
        super().__init__(Spec("linearizability"), directory, object_id, False)
        self.env["COMPOSE_PROJECT_NAME"] = project
        self.network = f"{project}_default"

    def command(self, cmd, **kwargs):
        return super().command([self.network if arg == "prototype_default" else arg for arg in cmd], **kwargs)


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--results-root", type=Path, default=ROOT / "results/stage1/S1-30")
    args = parser.parse_args()
    run_id = "S1-30-" + datetime.now(UTC).strftime("%Y%m%dT%H%M%SZ") + "-" + secrets.token_hex(3)
    directory = (args.results_root / run_id).resolve()
    directory.mkdir(parents=True, exist_ok=False)
    (directory / "samples.csv").write_text(HEADER, encoding="utf-8")
    project = "linearizability-" + secrets.token_hex(4)
    run = IsolatedRun(directory, int(datetime.now(UTC).timestamp()), project)
    manifest = {"schema_version": 1, "run": "S1-30", "run_id": run_id, "project": project,
                "object_id": run.object_id, "status": "running", "started_at": datetime.now(UTC).isoformat(),
                "protocol": {"initial_state_bytes": 16777216, "mutation_bytes": 4096,
                             "rounds": 8, "requests_per_burst": 8, "rpc_timeout_s": 20,
                             "clock": "one client process, time.monotonic_ns",
                             "placement_policy": "static", "fault": None}}
    (directory / "manifest.json").write_text(json.dumps(manifest, indent=2) + "\n", encoding="utf-8")
    outcome = 2
    try:
        run.setup()
        command = ["docker", "run", "--rm", "--network", run.network,
                   "-v", f"{Path(__file__).with_name('linearizability_probe.py')}:/probe.py:ro",
                   "-v", f"{directory}:/results", "--entrypoint", "python", IMAGE,
                   "/probe.py", "--object-id", str(run.object_id), "--directory", "/results"]
        run.command(command)
        history = [json.loads(line) for line in (directory / "history.jsonl").read_text(encoding="utf-8").splitlines()]
        manifest["observations"] = {"total": len(history), "methods": dict(Counter(row["method"] for row in history)),
                                    "statuses": dict(Counter(row["status"] for row in history)),
                                    "baseline_sequence": history[0]["state_sequence"],
                                    "final_sequence": history[-1]["state_sequence"],
                                    "overlapping_read_write_pairs": sum(
                                        left["method"] != right["method"] and
                                        left["start_ns"] < right["end_ns"] and
                                        right["start_ns"] < left["end_ns"]
                                        for i, left in enumerate(history) for right in history[i + 1:])}
        checker = run.command([sys.executable, str(ROOT / "experiments/analysis/linearizability_check.py"),
                               str(directory / "history.jsonl")], capture=True, check=False)
        (directory / "linearizability.txt").write_text(checker.stdout or "", encoding="utf-8")
        run.verify()  # Independent final-state audit and single-active check.
        outcome = checker.returncode
        manifest["status"] = "complete" if outcome == 0 else "failed" if outcome == 1 else "inconclusive"
    except CorrectnessFailure as error:
        outcome = 1
        manifest.update(status="failed", error=str(error))
    except Inconclusive as error:
        manifest.update(status="inconclusive", error=str(error))
    except Exception as error:  # noqa: BLE001 - retain artifacts and tear down on any setup/probe failure
        manifest.update(status="inconclusive", error=str(error))
    finally:
        if not (directory / "compose.jsonl").exists():
            logs = run.compose("logs", "--no-color", "--no-log-prefix", capture=True, check=False)
            (directory / "compose.jsonl").write_text(logs.stdout or "", encoding="utf-8")
        cleanup = run.compose("down", "--volumes", "--remove-orphans", check=False)
        if cleanup.returncode:
            manifest.update(status="inconclusive", cleanup_error="Compose cleanup failed")
            outcome = 2
        manifest["completed_at"] = datetime.now(UTC).isoformat()
        (directory / "manifest.json").write_text(json.dumps(manifest, indent=2) + "\n", encoding="utf-8")
        for path in directory.iterdir():
            if path.is_file():
                path.chmod(0o444)
    print(f"{manifest['status'].upper()}: {directory}")
    return outcome


if __name__ == "__main__":
    raise SystemExit(main())
