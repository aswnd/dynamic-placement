import json
from pathlib import Path

import hetzner_performance
from experiments.stage2 import local_correctness
import pytest
import run_hetzner


def test_performance_specs_match_the_plan() -> None:
    assert set(hetzner_performance.SPECS) == {
        f"S2-{number:02d}" for number in range(1, 27) if number != 23
    }
    assert sum(spec.repetitions for spec in hetzner_performance.SPECS.values()) == 125
    assert hetzner_performance.SPECS["S2-11"].target_region == "ap"
    assert hetzner_performance.SPECS["S2-22"].target_region == "ap"
    assert hetzner_performance.SPECS["S2-26"].mutation_size == 1 << 20


def test_paired_specs_have_identical_workloads_except_mechanism() -> None:
    for release_number in range(1, 12):
        release = hetzner_performance.SPECS[f"S2-{release_number:02d}"]
        precopy = hetzner_performance.SPECS[f"S2-{release_number + 11:02d}"]
        assert release.pair == precopy.pair
        assert hetzner_performance.scenario(
            release, 42
        ) == hetzner_performance.scenario(precopy, 42)


def test_hetzner_schedule_has_125_sequential_executions_and_alternates_pairs() -> None:
    schedule = run_hetzner.schedule()
    assert len(schedule) == 125
    assert schedule[:4] == [(1, 1), (12, 1), (2, 1), (13, 1)]
    second_repetition = schedule[22:26]
    assert second_repetition == [(12, 2), (1, 2), (13, 2), (2, 2)]
    assert schedule[110] == (24, 1)
    assert all(run != 23 for run, _ in schedule)
    assert schedule[-1] == (26, 5)


def test_paired_commands_share_object_and_trace_seed() -> None:
    release = run_hetzner.command_for(3, 4, "batch", 100)
    precopy = run_hetzner.command_for(14, 4, "batch", 100)
    assert release[2:] == precopy[2:]
    assert Path(release[0][1]).name == "s2_03.py"
    assert Path(precopy[0][1]).name == "s2_14.py"


def test_local_specs_cover_every_failure_row_and_arm_only_the_selected_node(
    tmp_path: Path,
) -> None:
    assert set(local_correctness.SPECS) == {f"S2-{number}" for number in range(27, 44)}
    target = local_correctness.Run(local_correctness.SPECS["S2-37"], tmp_path, 42, True)
    assert target.env["FAILPOINTS_US_1"] == "precopy.target_after_passive_prepare"
    assert "FAILPOINTS_EU_1" not in target.env
    eager = local_correctness.Run(local_correctness.SPECS["S2-38"], tmp_path, 42, True)
    assert eager.env["RELOCATION_MODE"] == "release-then-assign-eager"
    assert eager.env["FAILPOINTS_EU_1"] == "relocation.notification_failure"
    suffix = local_correctness.Run(local_correctness.SPECS["S2-41"], tmp_path, 42, True)
    assert suffix.env["RELOCATION_MODE"] == "precopy"
    assert suffix.env["FAILPOINTS_EU_1"] == "precopy.stop_before_final_frame"
    assert local_correctness.SPECS["S2-42"].suffix_frames == 2
    assert (
        local_correctness.SPECS["S2-42"].failpoint
        == "precopy.stop_before_two_final_frames"
    )
    assert local_correctness.SPECS["S2-43"].extra_prefix_writes == 2


def test_event_parser_accepts_compose_and_swarm_prefixes() -> None:
    assert local_correctness.events(
        'node | {"event":"failpoint_triggered","name":"x"}\nnoise'
    ) == [{"event": "failpoint_triggered", "name": "x"}]
    assert hetzner_performance.records(
        'timestamp {"event":"activation_ready","object_id":7}', 7
    ) == [{"event": "activation_ready", "object_id": 7}]


def test_precopy_suffix_requires_one_downloaded_and_applied_frame() -> None:
    records = [
        {"event": "precopy_stream_stop_armed", "object_id": 7, "after_sequence": 2},
        {"event": "precopy_stream_stopped", "object_id": 7, "sequence": 3},
        {
            "event": "relocation_stage",
            "object_id": 7,
            "stage": "seal",
            "phase": "end",
            "outcome": "ok",
            "final_sequence": 3,
        },
        {
            "event": "precopy_target_stage",
            "object_id": 7,
            "stage": "accept_handover",
            "phase": "end",
            "outcome": "error",
        },
        {
            "event": "recovery_garage",
            "object_id": 7,
            "stage": "download_completed_source",
            "phase": "end",
            "outcome": "ok",
            "checkpoint_sequence": 2,
            "checkpoint_bytes": 0,
            "downloaded_frames": 1,
            "frame_bytes": 120,
        },
        {
            "event": "replay",
            "object_id": 7,
            "stage": "materialize_completed_source",
            "phase": "end",
            "outcome": "ok",
            "final_sequence": 3,
            "applied_frames": 1,
        },
    ]
    assert (
        local_correctness.verify_precopy_suffix(records, 7, 1, 2)["download"][
            "downloaded_frames"
        ]
        == 1
    )
    records[4]["downloaded_frames"] = 2
    with pytest.raises(local_correctness.CorrectnessFailure):
        local_correctness.verify_precopy_suffix(records, 7, 1, 2)
    records[4]["downloaded_frames"] = 1
    records[4]["checkpoint_bytes"] = 120
    with pytest.raises(local_correctness.CorrectnessFailure):
        local_correctness.verify_precopy_suffix(records, 7, 1, 2)


def test_precopy_suffix_evidence_distinguishes_two_frames_and_longer_prefix() -> None:
    records = [
        {"event": "precopy_stream_stop_armed", "object_id": 7, "after_sequence": 4},
        {"event": "precopy_stream_stopped", "object_id": 7, "sequence": 6},
        {
            "event": "relocation_stage",
            "object_id": 7,
            "stage": "seal",
            "phase": "end",
            "outcome": "ok",
            "final_sequence": 6,
        },
        {
            "event": "precopy_target_stage",
            "object_id": 7,
            "stage": "accept_handover",
            "phase": "end",
            "outcome": "error",
        },
        {
            "event": "recovery_garage",
            "object_id": 7,
            "stage": "download_completed_source",
            "phase": "end",
            "outcome": "ok",
            "checkpoint_sequence": 4,
            "checkpoint_bytes": 0,
            "downloaded_frames": 2,
            "frame_bytes": 120,
        },
        {
            "event": "replay",
            "object_id": 7,
            "stage": "materialize_completed_source",
            "phase": "end",
            "outcome": "ok",
            "final_sequence": 6,
            "applied_frames": 2,
        },
    ]
    local_correctness.verify_precopy_suffix(records, 7, 2, 4)
    with pytest.raises(local_correctness.CorrectnessFailure):
        local_correctness.verify_precopy_suffix(records, 7, 1, 4)
    with pytest.raises(local_correctness.CorrectnessFailure):
        local_correctness.verify_precopy_suffix(records, 7, 2, 2)


def test_traffic_generator_uses_graceful_stop_file() -> None:
    arguments = (
        "image",
        "scenario",
        "us",
        "gateway",
        "/root/results/run",
        "traffic",
        "2026-09-23T00:00:00Z",
        "seed",
    )
    traffic = hetzner_performance.generator_command(
        *arguments, container="stage2-traffic"
    )
    setup = hetzner_performance.generator_command(*arguments)

    assert "--stop-file /results/traffic.stop" in traffic
    assert "--stop-file" not in setup
    assert "docker stop --signal INT" not in traffic


def test_traffic_process_status_distinguishes_request_failures_from_crashes() -> None:
    assert not hetzner_performance.traffic_process_failed("0")
    assert not hetzner_performance.traffic_process_failed("1")
    assert hetzner_performance.traffic_process_failed("137")


def test_audit_redirects_shell_output_to_the_host_mount(
    tmp_path: Path,
    monkeypatch,
) -> None:
    directory = tmp_path / "run"
    directory.mkdir()
    samples = tmp_path / "samples.csv"
    samples.write_text("sample\n", encoding="utf-8")
    samples.with_name("metadata.json").write_text("{}\n", encoding="utf-8")
    commands: list[str] = []

    def remote(_host: str, command: str, **_kwargs) -> str:
        commands.append(command)
        if command.startswith("cat ") and command.endswith("/audit.json"):
            return json.dumps({"passed": True})
        if command.startswith("cat ") and command.endswith("/audit.status"):
            return "0"
        return ""

    monkeypatch.setattr(hetzner_performance, "remote", remote)
    monkeypatch.setattr(hetzner_performance, "upload_file", lambda *_args: None)

    hetzner_performance.run_audit(
        directory, "loadgen-image", 42, "loadgen-host", [samples]
    )

    docker = next(command for command in commands if command.startswith("docker run"))
    assert ">/root/s2-audit/run/audit.stdout" in docker
    assert ">/audit/audit.stdout" not in docker
    assert json.loads((directory / "audit.json").read_text()) == {"passed": True}
