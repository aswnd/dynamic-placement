import base64
from pathlib import Path

import pytest

from scenario import (
    RatePoint,
    RateSchedule,
    load_scenario_base64,
    parse_duration,
)

SCENARIOS = Path(__file__).resolve().parents[2] / "experiments" / "scenarios"


def load_test_scenario(path: Path, object_id_offset: int = 0):
    encoded = base64.b64encode(path.read_bytes()).decode()
    return load_scenario_base64(encoded, object_id_offset)


def test_parse_duration() -> None:
    assert parse_duration("250ms", "value") == 0.25
    assert parse_duration("1.5m", "value") == 90
    with pytest.raises(ValueError, match="duration"):
        parse_duration("10", "value")


def test_constant_arrivals_follow_integrated_rate() -> None:
    schedule = RateSchedule((RatePoint(0, 10),), "step")
    assert list(schedule.arrivals(1)) == pytest.approx([index / 10 for index in range(1, 11)])


def test_step_arrivals_change_rate_without_closed_loop_feedback() -> None:
    schedule = RateSchedule((RatePoint(0, 10), RatePoint(1, 20)), "step")
    arrivals = list(schedule.arrivals(2))
    assert len(arrivals) == 30
    assert sum(value <= 1 for value in arrivals) == 10
    assert arrivals[-1] == pytest.approx(2)


def test_linear_arrivals_integrate_ramp() -> None:
    schedule = RateSchedule((RatePoint(0, 0), RatePoint(2, 10)), "linear")
    arrivals = list(schedule.arrivals(2))
    assert len(arrivals) == 10
    assert arrivals[0] == pytest.approx((0.4) ** 0.5)
    assert arrivals[-1] == pytest.approx(2)


def test_rate_at_interpolates_and_holds_last_point() -> None:
    schedule = RateSchedule((RatePoint(0, 10), RatePoint(30, 0)), "linear")
    assert schedule.rate_at(0) == 10
    assert schedule.rate_at(15) == 5
    assert schedule.rate_at(45) == 0


def test_load_all_shipped_scenarios() -> None:
    paths = sorted(SCENARIOS.glob("*.yaml"))
    assert paths
    for path in paths:
        scenario = load_test_scenario(path)
        assert scenario.regions
        assert scenario.workloads
        for workload in scenario.workloads:
            assert workload.target.kind == "benchmark"
            assert {method for method, _ in workload.methods} <= {"read", "write"}
            assert workload.initial_state_size > 0
            assert workload.mutation_size > 0


def test_correct_normal_execution_scenario_mixes_local_and_remote_traffic() -> None:
    path = SCENARIOS / "00-correct-normal-execution.yaml"

    scenario = load_test_scenario(path)
    workload = scenario.workloads[0]

    assert scenario.duration == 600
    assert workload.target.placement_hint == "eu"
    assert dict(workload.methods) == {"read": 0.5, "write": 0.5}
    assert workload.initial_state_size == 16 * 1024 * 1024
    assert workload.mutation_size == 4096
    assert {region: schedule.rate_at(0) for region, schedule in workload.rates.items()} == {
        "eu": 25,
        "us": 25,
        "ap": 0,
    }


def test_load_scenario_from_base64_string() -> None:
    encoded = base64.b64encode(
        (SCENARIOS / "00-correct-normal-execution.yaml").read_bytes()
    ).decode()

    scenario = load_scenario_base64(encoded, object_id_offset=1000)

    assert scenario.name == "correct-normal-execution"
    assert scenario.workloads[0].target.object_id == 1101


def test_rejects_invalid_base64_scenario() -> None:
    with pytest.raises(ValueError, match="base64-encoded UTF-8 YAML"):
        load_scenario_base64("not base64")


def test_load_benchmark_workload_sizes(tmp_path: Path) -> None:
    path = tmp_path / "benchmark.yaml"
    path.write_text(
        """
version: 1
name: benchmark
description: Benchmark workload.
duration: 1m
workloads:
  - name: object
    object: {kind: benchmark, id: 1, placement_hint: eu}
    methods: {read: 0.5, write: 0.5}
    initial_state_size: 1048576
    mutation_size: 4096
    regions:
      eu: [{at: 0s, rps: 10}]
""",
        encoding="utf-8",
    )
    workload = load_test_scenario(path).workloads[0]
    assert workload.initial_state_size == 1048576
    assert workload.mutation_size == 4096


def test_object_id_offset_gives_every_workload_a_fresh_distinct_id() -> None:
    path = SCENARIOS / "09-independent-objects.yaml"

    scenario = load_test_scenario(path, object_id_offset=1000)

    assert [workload.target.object_id for workload in scenario.workloads] == [1009, 1010, 1011]
    assert [workload["object"]["id"] for workload in scenario.raw["workloads"]] == [1009, 1010, 1011]


@pytest.mark.parametrize("offset", [-1, True, 1.5])
def test_object_id_offset_must_be_a_non_negative_integer(offset) -> None:
    path = SCENARIOS / "01-steady-local.yaml"

    with pytest.raises(ValueError, match="object ID offset"):
        load_test_scenario(path, object_id_offset=offset)


def test_object_id_offset_cannot_overflow_the_request_uint64() -> None:
    path = SCENARIOS / "01-steady-local.yaml"

    with pytest.raises(ValueError, match="exceeds uint64"):
        load_test_scenario(path, object_id_offset=2**64 - 1)
