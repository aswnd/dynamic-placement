import json
from pathlib import Path

from experiments.stage1.local_correctness import Run, SPECS, events, expected_failpoint


def test_specs_cover_matrix_and_exact_normal_hit_counts():
    assert set(SPECS) == {f"S1-{n}" for n in range(19, 29)}
    assert expected_failpoint(SPECS["S1-19"]) == ("normal.after_execution", 4)
    assert expected_failpoint(SPECS["S1-20"]) == ("normal.after_persistence", 4)


def test_only_second_eu_runtime_is_armed_for_recovery_boundaries():
    assert all(SPECS[f"S1-{n}"].failpoint for n in range(24, 29))
    assert all(expected_failpoint(SPECS[f"S1-{n}"])[1] == 1 for n in range(24, 29))


def test_event_parser_ignores_non_json_and_preserves_fields():
    assert events('noise\n{"event":"failpoint_triggered","hit":4}\n') == [
        {"event": "failpoint_triggered", "hit": 4}
    ]


def test_recovery_readiness_is_not_tied_to_crashed_runtime(tmp_path: Path):
    runner = Run(SPECS["S1-24"], tmp_path, 42, False)
    record = {
        "event": "activation_ready",
        "object_id": 42,
        "target_runtime_id": "RT-US-2",
        "startup_mode": "recovery",
        "outcome": "ok",
    }
    runner.compose = lambda *args, **kwargs: type("Result", (), {"stdout": json.dumps(record)})()
    runner.wait_event("activation_ready", 0.1, object_id=42, startup_mode="recovery", outcome="ok")


def test_wait_new_incarnation_does_not_accept_the_initial_start(tmp_path: Path, monkeypatch):
    runner = Run(SPECS["S1-24"], tmp_path, 42, False)
    observed = iter([{"old"}, {"old", "new"}])
    runner.incarnation_ids = lambda runtime_id: next(observed)
    monkeypatch.setattr("local_correctness.time.sleep", lambda seconds: None)

    runner.wait_new_incarnation("RT-EU-2", {"old"}, 0.1)
