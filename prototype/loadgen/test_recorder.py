import base64
import csv
import json
from pathlib import Path

import recorder as recorder_module
from recorder import Recorder
from scenario import load_scenario_base64


def test_recorder_writes_raw_samples_intervals_and_metadata(tmp_path: Path, monkeypatch) -> None:
    path = Path(__file__).resolve().parents[2] / "experiments/scenarios/01-steady-local.yaml"
    scenario = load_scenario_base64(base64.b64encode(path.read_bytes()).decode())
    workload = scenario.workloads[0]
    recorder = Recorder(
        str(tmp_path),
        "run-1",
        scenario,
        "eu",
        "gateway:9090",
        None,
        100,
        5,
    )
    monkeypatch.setattr(recorder_module.time, "perf_counter", lambda: 123.5)
    monotonic_start = recorder.mark_started()
    recorder.offer(0.1)
    recorder.started(0.11, 10)
    recorder.completed(workload, "get", "request-1", "", 0.1, 0.11, 0.13, 20, "OK", 1)
    recorder.offer(0.2)
    recorder.dropped(workload, "increment", "request-2", "operation-1", 0.2)
    recorder.close()
    recorder.close()

    directory = tmp_path / scenario.name / "eu" / "run-1"
    with (directory / "samples.csv").open(encoding="utf-8", newline="") as handle:
        samples = list(csv.DictReader(handle))
    assert [sample["status"] for sample in samples] == ["OK", "DROPPED_MAX_IN_FLIGHT"]
    assert samples[1]["operation_id"] == "operation-1"
    assert [sample["request_id"] for sample in samples] == ["request-1", "request-2"]

    with (directory / "intervals.csv").open(encoding="utf-8", newline="") as handle:
        first = next(csv.DictReader(handle))
    assert first["offered"] == "2"
    assert first["started"] == "1"
    assert first["succeeded"] == "1"
    assert first["dropped"] == "1"
    assert first["max_in_flight"] == "1"
    assert first["latency_p99_ms"] == "20.000"

    metadata = json.loads((directory / "metadata.json").read_text(encoding="utf-8"))
    assert metadata["scenario"] == "steady-local"
    assert metadata["region"] == "eu"
    assert metadata["actual_start_utc"] is not None
    assert monotonic_start == 123.5
