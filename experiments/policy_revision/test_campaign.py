import io
import json
import tarfile
from pathlib import Path
from types import SimpleNamespace

import pytest
import yaml

from deploy.containernet import emulate
from experiments.policy_revision import campaign, run_repeated


def test_archive_fingerprint_ignores_tar_metadata_but_detects_changed_content():
    def snapshot(content, mtime):
        buffer = io.BytesIO()
        with tarfile.open(fileobj=buffer, mode="w:gz") as bundle:
            member = tarfile.TarInfo("prototype/runtime.go")
            member.size = len(content)
            member.mtime = mtime
            bundle.addfile(member, io.BytesIO(content))
        return buffer.getvalue()

    assert campaign.archive_contents(snapshot(b"same", 1)) == campaign.archive_contents(snapshot(b"same", 2))
    assert campaign.archive_contents(snapshot(b"same", 1)) != campaign.archive_contents(snapshot(b"changed", 1))


def test_batch_switches_policy_and_forecast_between_runs():
    args = SimpleNamespace(
        relocation_mode="precopy", setup_scenario=None,
        policy_run=True, start_at="2030-01-01T00:00:00Z",
    )
    base = {
        "scenario": "scenario.yaml", "run_id": "run", "object_id_offset": 100,
        "trace_seed": "same-seed", "amplitude_noise": 0, "phase_noise": 0, "error_seed": 1,
    }
    emulate.configure_policy_entry(
        args, {**base, "placement_policy": "proactive", "movement_pricing": "demand-weighted"},
    )
    assert args.movement_pricing == "demand-weighted"
    emulate.configure_policy_entry(
        args, {**base, "placement_policy": "static", "amplitude_noise": 0.4, "error_seed": 2},
    )
    static = emulate.service_commands(emulate.addresses(), args, "YQ==")
    assert "--placement-policy=static" in static["node-fsn"]
    assert "--amplitude-noise=0.4" in static["forecast"]
    assert "--skip-prepare" in static["loadgen-fsn"]


def test_preparation_keeps_original_trace_and_distinct_ids_for_multi_object_runs(monkeypatch, tmp_path):
    transfers = []
    monkeypatch.setattr(
        run_repeated, "remote",
        lambda host, known, command, *, data=None: transfers.append((command, data)),
    )
    monkeypatch.setattr(run_repeated, "dynamic_plan", lambda path, resolution: {"paths": []})
    selected = [
        run for run in campaign.runs_for(9, 1)
        if run["variant"] in {"static", "fixed-oracle", "oracle"}
    ]
    job = run_repeated.prepare_vm("vm", 0, selected, tmp_path, None, 1_000_000)
    entries = job["entries"]
    assert len({entry["object_id_offset"] + obj for entry in entries for obj in (9, 10, 11)}) == 9
    assert len({entry["trace_seed"] for entry in entries}) == 1
    scenarios = [
        yaml.safe_load((job["directory"] / entry["run_id"] / "scenario.yaml").read_text())
        for entry in entries
    ]
    assert scenarios[0]["workloads"][1]["object"]["placement_hint"] == "eu"
    assert scenarios[1]["workloads"][1]["object"]["placement_hint"] == "us"
    assert all(
        [workload["regions"] for workload in scenario["workloads"]]
        == [workload["regions"] for workload in scenarios[0]["workloads"]]
        for scenario in scenarios
    )
    assert entries[2]["oracle_plan"] is not None
    manifest = json.loads((job["directory"] / entries[2]["run_id"] / "manifest.json").read_text())
    assert manifest["setup_policy"] == "relocate_after_configuration"
    assert json.loads(transfers[-1][1])["runs"] == entries


def test_fixed_oracle_requires_execution_at_chosen_cluster(tmp_path: Path):
    logs = tmp_path / "node-logs"
    logs.mkdir()
    entry = {
        "event": "object_execution", "phase": "start", "object_kind": "benchmark",
        "object_id": 101, "serving_cluster_id": "us",
    }
    logfile = logs / "node-fsn.jsonl"
    logfile.write_text(json.dumps(entry) + "\n")
    definition = {"workloads": [{"object": {"kind": "benchmark", "id": 1, "placement_hint": "us"}}]}
    campaign.check_fixed_placement(tmp_path, definition, 100)
    logfile.write_text(json.dumps({**entry, "serving_cluster_id": "eu"}) + "\n")
    with pytest.raises(ValueError, match="outside its fixed cluster"):
        campaign.check_fixed_placement(tmp_path, definition, 100)
    logfile.write_text(json.dumps(entry) + "\n" + json.dumps({"event": "relocation_stage"}) + "\n")
    with pytest.raises(ValueError, match="unexpectedly relocated"):
        campaign.check_fixed_placement(tmp_path, definition, 100)


def test_request_latency_charges_failures_and_reports_thresholds(tmp_path: Path):
    for region, rows in {
        "eu": [("OK", "100"), ("OK", "101")],
        "us": [("OK", "1001")],
        "ap": [("DEADLINE_EXCEEDED", "")],
    }.items():
        directory = tmp_path / "results" / "scenario" / region / "run"
        directory.mkdir(parents=True)
        (directory / "samples.csv").write_text(
            "status,latency_ms\n" + "".join(f"{status},{latency}\n" for status, latency in rows)
        )
    campaign.write_request_latency(tmp_path, "scenario", "run")
    result = json.loads((tmp_path / "request-latency.json").read_text())
    assert result["offered_requests"] == 4
    assert result["above_250ms"] == result["above_1s"] == 2
    assert result["cumulative_request_seconds"] == pytest.approx(0.1 + 0.101 + 1.001 + 30)


def test_oracle_batch_entry_executes_plan_without_restarting_storage(monkeypatch, tmp_path):
    scenario = tmp_path / "scenario.yaml"
    scenario.write_text("name: sample\n")
    plan = tmp_path / "oracle.json"
    plan.write_text("{}")
    events = []
    monkeypatch.setattr(
        emulate.oracle_run, "load_plan",
        lambda path, source: events.append((path, source)) or {"paths": []},
    )
    monkeypatch.setattr(emulate, "policy_prepare", lambda *args: events.append("prepare"))
    monkeypatch.setattr(
        emulate, "service_commands",
        lambda *args: {f"loadgen-{region}": ["true"] for region in emulate.REGIONS},
    )
    monkeypatch.setattr(emulate.subprocess, "run", lambda *args, **kwargs: events.append("loadgen"))

    def execute(args, ips, data, oracle, source):
        events.append("oracle")
        (data / "runs" / args.run_id).mkdir(parents=True)
        (data / "oracle-evaluation.json").write_text("{}")

    monkeypatch.setattr(emulate, "oracle_experiment", execute)
    for region in emulate.REGIONS:
        target = tmp_path / f"loadgen-{region}"
        target.mkdir()
        (target / "service.log").write_text("done")
    args = SimpleNamespace(start_at="2030-01-01T00:00:00Z")
    emulate.policy_batch(args, {}, tmp_path, [{
        "scenario": str(scenario), "run_id": "oracle-run", "object_id_offset": 100,
        "trace_seed": "seed", "amplitude_noise": 0, "phase_noise": 0, "error_seed": 1,
        "placement_policy": "static", "oracle_plan": str(plan),
    }])
    assert events[0] == (plan, scenario.read_bytes())
    assert events.index("prepare") < events.index("oracle")
    assert (tmp_path / "runs/oracle-run/oracle-evaluation.json").is_file()
