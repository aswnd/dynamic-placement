import csv
import json
from pathlib import Path
from types import SimpleNamespace

import pytest

from deploy.containernet import oracle_run
from oracle.plan import plan

ROOT = Path(__file__).resolve().parents[2]
SCENARIO = ROOT / "deploy/containernet/smoke-scenario.yaml"


def test_plan_and_validation_match_scenario_and_reject_wrong_move(tmp_path):
    document = plan(SCENARIO, 10)
    path = tmp_path / "plan.json"
    path.write_text(json.dumps(document))
    assert oracle_run.load_plan(path, SCENARIO.read_bytes()) == document
    assert oracle_run.load_plan(path, SCENARIO.read_bytes() + b"\n") == document
    document["scenario"] = "another-scenario"
    path.write_text(json.dumps(document))
    with pytest.raises(ValueError, match="does not match"):
        oracle_run.load_plan(path, SCENARIO.read_bytes())
    document["scenario"] = plan(SCENARIO, 10)["scenario"]
    document["rpc_timeout_seconds"] = 5
    path.write_text(json.dumps(document))
    with pytest.raises(ValueError, match="30-second"):
        oracle_run.load_plan(path, SCENARIO.read_bytes())
    document["rpc_timeout_seconds"] = 30

    document["paths"][0]["moves"] = [
        {"time_seconds": 3, "source": "eu", "destination": "us"},
        {"time_seconds": 8, "source": "eu", "destination": "ap"},
    ]
    path.write_text(json.dumps(document))
    with pytest.raises(ValueError, match="invalid move"):
        oracle_run.load_plan(path, SCENARIO.read_bytes())


def test_execution_uses_current_owner_and_stops_after_failure(monkeypatch):
    commands = []
    monkeypatch.setattr(oracle_run.time, "sleep", lambda _: None)
    monkeypatch.setattr(oracle_run.time, "time", lambda: 100)

    def invoke(command, **kwargs):
        commands.append(command)
        return SimpleNamespace(
            returncode=1 if len(commands) == 2 else 0, stdout="", stderr="failed"
        )

    monkeypatch.setattr(oracle_run.subprocess, "run", invoke)
    entry = {
        "object_kind": "benchmark",
        "object_id": 17,
        "initial_cluster": "eu",
        "moves": [
            {"time_seconds": 10, "source": "eu", "destination": "us"},
            {"time_seconds": 20, "source": "us", "destination": "ap"},
            {"time_seconds": 30, "source": "ap", "destination": "eu"},
        ],
    }
    ips = {"node-fsn": "10.0.0.1", "node-ash": "10.0.0.2"}
    records = oracle_run.execute_path(entry, ips, 100, 1000)
    assert len(records) == len(commands) == 2
    assert "mn.node-fsn" in commands[0]
    assert "mn.node-ash" in commands[1]
    assert "--object-id=1017" in commands[1]
    assert records[1]["returncode"] == 1


def test_preparation_requires_successful_configure_for_each_offset_object(
    tmp_path, monkeypatch
):
    document = plan(SCENARIO, 10)
    log = tmp_path / "node-fsn/service.log"
    log.parent.mkdir()
    monkeypatch.setattr(oracle_run.time, "time", lambda: 100)
    with pytest.raises(RuntimeError, match="not prepared"):
        oracle_run.await_preparation(tmp_path, document, 1000, 99)

    log.write_text(
        json.dumps(
            {
                "event": "object_execution",
                "phase": "end",
                "outcome": "ok",
                "method": "configure",
                "object_kind": "benchmark",
                "object_id": 1101,
            }
        )
        + "\n"
    )
    oracle_run.await_preparation(tmp_path, document, 1000, 101)


def test_summary_reports_real_samples_and_failures(tmp_path):
    document = plan(SCENARIO, 10)
    paths = []
    for region, rows in {
        "eu": [("OK", "10"), ("FAIL", "")],
        "us": [("OK", "110")],
        "ap": [],
    }.items():
        path = tmp_path / "results" / document["scenario"] / region / "run"
        path.mkdir(parents=True)
        with (path / "samples.csv").open("w", newline="") as handle:
            writer = csv.writer(handle)
            writer.writerow(["workload", "status", "latency_ms"])
            writer.writerows(("smoke", *row) for row in rows)
        paths.append(path)

    result = oracle_run.summarize(tmp_path, document, "run", paths, [])
    measured = result["workloads"][0]
    assert measured["statuses"] == {"OK": 2, "FAIL": 1}
    assert measured["latency_mean_ms"] == 60
    assert measured["latency_p99_ms"] == 110
    assert json.loads((tmp_path / "oracle-evaluation.json").read_text()) == result


def test_setup_relocates_before_traffic_and_uses_new_owner(monkeypatch):
    commands = []
    now = [80.0]
    monkeypatch.setattr(oracle_run.time, 'time', lambda: now[0])
    monkeypatch.setattr(oracle_run.time, 'sleep', lambda delay: now.__setitem__(0, now[0] + delay))

    def invoke(command, **kwargs):
        commands.append(command)
        now[0] += 2
        return SimpleNamespace(returncode=0, stdout='', stderr='')

    monkeypatch.setattr(oracle_run.subprocess, 'run', invoke)
    entry = dict(object_kind='benchmark', object_id=17, initial_cluster='eu',
                 setup_moves=[dict(source='eu', destination='us')],
                 moves=[dict(time_seconds=10, source='us', destination='ap')])
    records = oracle_run.execute_path(entry, {'node-fsn': 'a', 'node-ash': 'b'}, 100, 0)
    assert records[0]['phase'] == 'setup'
    assert 'mn.node-fsn' in commands[0]
    assert 'mn.node-ash' in commands[1]
    assert now[0] == 112
    now[0] = 99
    with pytest.raises(RuntimeError, match='insufficient setup time'):
        oracle_run.execute_path(entry, {}, 100, 0)
    assert len(commands) == 2
    now[0] = 92

    def slow(*args, **kwargs):
        now[0] = 101
        return SimpleNamespace(returncode=0, stdout='', stderr='')

    monkeypatch.setattr(oracle_run.subprocess, 'run', slow)
    with pytest.raises(RuntimeError, match='did not finish'):
        oracle_run.execute_path(entry, {'node-fsn': 'a'}, 100, 0)
