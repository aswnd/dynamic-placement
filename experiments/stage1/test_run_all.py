import threading
import pytest
from argparse import Namespace
from pathlib import Path

from experiments.stage1 import run_all, run_local_repetitions


def test_command_uses_unique_namespaces_for_each_run_family():
    batch = {"batch_id": "batch", "object_namespace": 1_700_000_000}
    performance, performance_id, performance_object = run_all.command_for(2, batch, 1)
    local, local_id, local_object = run_all.command_for(19, batch, 1)
    high_capacity, high_capacity_id, high_capacity_object = run_all.command_for(29, batch, 1)

    assert performance[1].endswith("s1_02.py")
    assert performance[-2] == "--object-id-offset"
    assert local[-2] == "--object-id"
    assert high_capacity[1].endswith("s1_29.py")
    assert high_capacity[-2] == "--object-id-offset"
    assert len({performance_id, local_id, high_capacity_id}) == 3
    assert len({performance_object, local_object, high_capacity_object}) == 3
    for number in (16, 17, 18):
        with pytest.raises(ValueError):
            run_all.command_for(number, batch, 1)


def test_local_repetition_command_cannot_select_hetzner_runs():
    command = run_local_repetitions.repetition_command("local-batch", 2)

    assert command[1].endswith("run_all.py")
    assert command[command.index("--from-run") + 1] == "S1-19"
    assert command[command.index("--through-run") + 1] == "S1-28"
    assert command[command.index("--batch-id") + 1] == "local-batch-r02"


def test_new_batch_contains_requested_contiguous_range(tmp_path: Path, monkeypatch):
    monkeypatch.setattr(run_all.subprocess, "run", lambda *args, **kwargs: Namespace(stdout="revision\n"))
    args = Namespace(
        batch_id="test-batch",
        batch_root=tmp_path,
        from_run="S1-03",
        through_run="S1-05",
        stop_on_failure=False,
        known_hosts_file=None,
    )
    directory, batch = run_all.new_batch(args)

    assert directory == tmp_path / "test-batch"
    assert [record["run"] for record in batch["runs"]] == ["S1-03", "S1-04", "S1-05"]
    assert batch["implementation_cohort"] == "after-placement-cache-updates"
    assert all(record["status"] == "pending" for record in batch["runs"])
    assert (directory / "manifest.json").exists()


def test_new_batch_records_existing_known_hosts_file(tmp_path: Path, monkeypatch):
    monkeypatch.setattr(run_all.subprocess, "run", lambda *args, **kwargs: Namespace(stdout="revision\n"))
    known_hosts = tmp_path / "known_hosts"
    known_hosts.write_text("host key\n")
    args = Namespace(
        batch_id="known-hosts-batch",
        batch_root=tmp_path,
        from_run="S1-01",
        through_run="S1-01",
        stop_on_failure=False,
        known_hosts_file=known_hosts,
    )
    _, batch = run_all.new_batch(args)

    assert batch["known_hosts_file"] == str(known_hosts.resolve())


def test_resume_marks_in_flight_attempt_interrupted(tmp_path: Path):
    directory = tmp_path / "batch"
    directory.mkdir()
    run_all.atomic_json(directory / "manifest.json", {
        "schema_version": 1,
        "status": "running",
        "runs": [{"run": "S1-01", "status": "running", "attempts": [{"status": "running"}]}],
    })
    _, batch = run_all.resumed_batch(Namespace(resume=directory, known_hosts_file=None))

    assert batch["runs"][0]["status"] == "interrupted"
    assert batch["runs"][0]["attempts"][0]["status"] == "interrupted"


def test_execute_runs_parallelizes_environments_but_sequences_each_group(
    tmp_path: Path, monkeypatch,
):
    directory = tmp_path / "batch"
    (directory / "logs").mkdir(parents=True)
    batch = {
        "batch_id": "batch",
        "object_namespace": 1_700_000_000,
        "continue_on_failure": True,
        "runs": [
            {"run": name, "status": "pending", "attempts": []}
            for name in ("S1-01", "S1-02", "S1-19", "S1-20")
        ],
    }
    run_all.atomic_json(directory / "manifest.json", batch)
    first_runs_started = threading.Barrier(2)
    events: list[tuple[str, str]] = []
    events_lock = threading.Lock()

    def fake_stream(command, log_path, environment):
        run = Path(command[1]).stem.replace("s1_", "S1-")
        with events_lock:
            events.append((run, "start"))
        if run in {"S1-01", "S1-19"}:
            first_runs_started.wait(timeout=2)
        with events_lock:
            events.append((run, "end"))
        return 0

    monkeypatch.setattr(run_all, "stream_process", fake_stream)
    run_all.execute_runs(batch, directory, {}, False, threading.Event())

    for first, second in (("S1-01", "S1-02"), ("S1-19", "S1-20")):
        assert events.index((first, "end")) < events.index((second, "start"))
    assert all(record["status"] == "complete" for record in batch["runs"])


def test_exit_status_two_is_recorded_as_inconclusive(tmp_path: Path, monkeypatch):
    directory = tmp_path / "batch"
    (directory / "logs").mkdir(parents=True)
    batch = {
        "batch_id": "batch",
        "object_namespace": 1_700_000_000,
        "continue_on_failure": True,
        "runs": [{"run": "S1-01", "status": "pending", "attempts": []}],
    }
    run_all.atomic_json(directory / "manifest.json", batch)
    monkeypatch.setattr(run_all, "stream_process", lambda *args: 2)

    run_all.execute_runs(batch, directory, {}, False, threading.Event())

    assert batch["runs"][0]["status"] == "inconclusive"


def test_closed_run_is_not_retried(tmp_path: Path, monkeypatch):
    directory = tmp_path / "batch"
    (directory / "logs").mkdir(parents=True)
    batch = {
        "batch_id": "batch",
        "object_namespace": 1_700_000_000,
        "continue_on_failure": True,
        "runs": [{
            "run": "S1-08",
            "status": "accepted_resource_exhaustion",
            "closed": True,
            "attempts": [{"status": "inconclusive", "returncode": 2}],
        }],
    }
    run_all.atomic_json(directory / "manifest.json", batch)

    def unexpected_run(*args):
        raise AssertionError("closed run was retried")

    monkeypatch.setattr(run_all, "stream_process", unexpected_run)
    run_all.execute_runs(batch, directory, {}, True, threading.Event())

    assert len(batch["runs"][0]["attempts"]) == 1
