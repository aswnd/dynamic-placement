from pathlib import Path

import pytest

from oracle.model import (
    Move,
    Oracle,
    Step,
    load_measurements,
    load_scenario,
    measured_steps,
    scenario_steps,
)

ROOT = Path(__file__).resolve().parents[1]
MEASUREMENTS = ROOT / "oracle" / "measurements.yaml"


def test_replays_linear_stage3_scenario_at_policy_cadence() -> None:
    scenario = load_scenario(
        ROOT / "experiments/scenarios/04-gradual-region-shift.yaml"
    )
    steps = scenario_steps(scenario.workloads[0], scenario.duration, 10)

    assert len(steps) == 60
    assert steps[12].rates["eu"] == 60
    assert steps[27].rates == pytest.approx({"eu": 30, "us": 30, "ap": 0})
    assert steps[42].rates["us"] == 60


def test_movement_cost_integrates_demand_across_the_pause() -> None:
    scenario = load_scenario(ROOT / "experiments/scenarios/03-abrupt-region-shift.yaml")
    oracle = Oracle(
        load_measurements(MEASUREMENTS), scenario.workloads[0],
        [Step(0, {"us": 2}), Step(10, {"us": 8})], 10,
    )

    # Splitting the same pause at a forecast boundary must not change its exact
    # wait integral (rates differ on either side).
    whole = oracle.movement_cost("us", 9, 11)
    first = Oracle(
        load_measurements(MEASUREMENTS), scenario.workloads[0],
        [Step(0, {"us": 0}), Step(10, {"us": 8})], 10,
    ).movement_cost("us", 9, 11)
    second = Oracle(
        load_measurements(MEASUREMENTS), scenario.workloads[0],
        [Step(0, {"us": 2}), Step(10, {"us": 0})], 10,
    ).movement_cost("us", 9, 11)
    assert whole == pytest.approx(first + second)


def test_movement_cost_is_triangular_wait_area() -> None:
    scenario = load_scenario(ROOT / "experiments/scenarios/03-abrupt-region-shift.yaml")
    oracle = Oracle(
        load_measurements(MEASUREMENTS), scenario.workloads[0],
        [Step(0, {"eu": 2, "us": 3})], 10,
    )
    # A one-second pause has 0.5 s mean wait regardless of the origin RTT.
    expected = (2 + 3) / 2
    assert oracle.movement_cost("us", 0, 1) == pytest.approx(expected)


def test_movement_cost_charges_deadline_for_timed_out_requests() -> None:
    scenario = load_scenario(ROOT / "experiments/scenarios/03-abrupt-region-shift.yaml")
    measurements = load_measurements(MEASUREMENTS)
    oracle = Oracle(
        measurements, scenario.workloads[0],
        [Step(0, {"eu": 2, "us": 1})], 10, timeout_seconds=0.5,
    )
    # Integrate a capped rectangle followed by the remaining triangular ramp
    # for each origin's independent RTT-to-timeout headroom.
    eu_cap = 0.5 - 0.106497
    us_cap = 0.5 - 0.000374
    expected = 2 * (eu_cap - eu_cap**2 / 2) + (us_cap - us_cap**2 / 2)
    assert oracle.movement_cost("us", 0, 1) == pytest.approx(expected)


def test_scoring_a_real_move_uses_the_same_wait_cost_as_optimization() -> None:
    scenario = load_scenario(ROOT / "experiments/scenarios/03-abrupt-region-shift.yaml")
    oracle = Oracle(
        load_measurements(MEASUREMENTS), scenario.workloads[0],
        [Step(0, {"us": 20})], 10,
    )
    result = oracle.evaluate_moves([Move(0, "eu", "us")])
    estimate = oracle.estimate(20, "eu", "us")
    assert result.moves == 1
    assert result.movement_cost == pytest.approx(
        oracle.movement_cost("us", estimate.total_seconds - estimate.downtime_seconds,
                             estimate.total_seconds)
    )


def test_access_cost_matches_go_policy_fixture() -> None:
    scenario = load_scenario(ROOT / "experiments/scenarios/03-abrupt-region-shift.yaml")
    oracle = Oracle(
        load_measurements(MEASUREMENTS),
        scenario.workloads[0],
        [Step(0, {"eu": 10, "us": 20, "ap": 30})],
        10,
    )

    expected_eu = 10 * sum(
        rate * Oracle.latency_cost(measurements)
        for rate, measurements in zip(
            (10, 20, 30),
            (oracle.measurements.rtt_ms[o]["eu"] for o in ("eu", "us", "ap")),
            strict=True,
        )
    )
    assert oracle.access_cost("eu", oracle.steps[0]) == pytest.approx(expected_eu)


def test_relocation_estimator_is_fixed_cohort_mean() -> None:
    scenario = load_scenario(ROOT / "experiments/scenarios/03-abrupt-region-shift.yaml")
    oracle = Oracle(
        load_measurements(MEASUREMENTS),
        scenario.workloads[0],
        [Step(0, {"eu": 0})],
        10,
    )

    without_writes = oracle.estimate(0)
    assert without_writes.total_seconds == pytest.approx(7.206946191648148)
    assert without_writes.downtime_seconds == pytest.approx(2.912493664388889)

    # Scenario 03 writes 20%; 10,240 requests/s at 4 KiB/write is 8 MiB/s.
    with_writes = oracle.estimate(10_240)
    assert with_writes == without_writes


def test_short_remote_burst_does_not_justify_disruptive_moves() -> None:
    scenario = load_scenario(ROOT / "experiments/scenarios/12-short-remote-burst.yaml")
    workload = scenario.workloads[0]
    oracle = Oracle(
        load_measurements(MEASUREMENTS),
        workload,
        scenario_steps(workload, scenario.duration, 10),
        10,
    )
    result = oracle.solve()
    assert result.moves == 0
    assert result.total_cost == pytest.approx(oracle.evaluate_moves([]).total_cost)
    assert result.total_cost < oracle.evaluate_moves(
        [Move(120, "eu", "us"), Move(140, "us", "eu")]
    ).total_cost


@pytest.mark.parametrize(
    "scenario_path",
    sorted((ROOT / "experiments/scenarios").glob("*.yaml")),
    ids=lambda path: path.stem,
)
def test_actual_scenario_optimum_replays_and_beats_staying(scenario_path: Path) -> None:
    scenario = load_scenario(scenario_path)
    measurements = load_measurements(MEASUREMENTS)
    for workload in scenario.workloads:
        oracle = Oracle(
            measurements, workload,
            scenario_steps(workload, scenario.duration, 10), 10,
        )
        result = oracle.solve()
        source = workload.target.placement_hint
        moves = []
        for step in result.path:
            if step.moved:
                moves.append(Move(step.time_seconds, source, step.cluster))
                source = step.cluster
        replay = oracle.evaluate_moves(moves)

        assert result.total_cost <= oracle.evaluate_moves([]).total_cost + 1e-9
        assert replay.total_cost == pytest.approx(result.total_cost)
        assert replay.access_cost == pytest.approx(result.access_cost)
        assert replay.movement_cost == pytest.approx(result.movement_cost)
        assert replay.moves == result.moves


def test_latency_cost_is_linear_request_seconds() -> None:
    assert Oracle.latency_cost(50) == pytest.approx(0.05)
    assert Oracle.latency_cost(100) == pytest.approx(0.1)
    assert Oracle.latency_cost(200) == pytest.approx(0.2)
    assert Oracle.latency_cost(1000) == pytest.approx(1)


def test_transition_serves_source_during_preparation_and_destination_after() -> None:
    scenario = load_scenario(ROOT / "experiments/scenarios/03-abrupt-region-shift.yaml")
    measurements = load_measurements(MEASUREMENTS)
    step = Step(0, {"us": 1})
    oracle = Oracle(measurements, scenario.workloads[0], [step], 10)

    access, _, estimate = oracle.transition_cost(step, "eu", "us")
    preparation = estimate.total_seconds - estimate.downtime_seconds
    expected = (
        preparation * Oracle.latency_cost(measurements.rtt_ms["us"]["eu"])
        + (10 - preparation)
        * Oracle.latency_cost(measurements.rtt_ms["us"]["us"])
    )

    assert access == pytest.approx(expected)


def test_latency_area_uses_triangular_wait_without_an_arbitrary_move_charge() -> None:
    scenario = load_scenario(ROOT / "experiments/scenarios/03-abrupt-region-shift.yaml")
    workload = scenario.workloads[0]
    step = Step(0, {"eu": 60, "us": 0, "ap": 0})
    area = Oracle(load_measurements(MEASUREMENTS), workload, [step], 10)
    estimate = area.estimate(step.total_rate)

    cost = area.movement_cost("us", 2, 2 + estimate.downtime_seconds)
    assert cost > 0


def test_reconstructs_rates_from_stage3_samples(tmp_path: Path) -> None:
    scenario = load_scenario(ROOT / "experiments/scenarios/01-steady-local.yaml")
    workload = scenario.workloads[0]
    samples = tmp_path / "loadgen/eu/samples.csv"
    samples.parent.mkdir(parents=True)
    samples.write_text(
        "workload,scheduled_at_s\n"
        f"{workload.name},1\n"
        f"{workload.name},9.9\n"
        f"{workload.name},10\n",
        encoding="utf-8",
    )

    steps = measured_steps(tmp_path, workload, 20, 10)

    assert steps[0].rates["eu"] == pytest.approx(0.2)
    assert steps[1].rates["eu"] == pytest.approx(0.1)


def test_flash_crowd_oracle_uses_one_latency_objective() -> None:
    scenario = load_scenario(ROOT / "experiments/scenarios/07-remote-flash-crowd.yaml")
    workload = scenario.workloads[0]
    steps = scenario_steps(workload, scenario.duration, 10)
    oracle = Oracle(load_measurements(MEASUREMENTS), workload, steps, 10)

    result = oracle.solve()
    assert result.total_cost <= oracle.evaluate_moves([]).total_cost
    assert result.total_cost == pytest.approx(result.access_cost + result.movement_cost)


def test_oracle_cannot_preposition_before_trace_start() -> None:
    scenario = load_scenario(ROOT / "experiments/scenarios/02-steady-remote.yaml")
    workload = scenario.workloads[0]
    oracle = Oracle(
        load_measurements(MEASUREMENTS),
        workload,
        scenario_steps(workload, scenario.duration, 10),
        10,
    )

    result = oracle.solve()
    assert result.moves > 0
    assert all(step.time_seconds >= 0 for step in result.path)


def test_comparison_can_condition_optimum_on_prepositioned_start() -> None:
    scenario = load_scenario(ROOT / "experiments/scenarios/02-steady-remote.yaml")
    workload = scenario.workloads[0]
    oracle = Oracle(
        load_measurements(MEASUREMENTS), workload,
        scenario_steps(workload, scenario.duration, 10), 10,
    )

    prepositioned = oracle.solve("us")
    assert prepositioned.moves == 0
    assert prepositioned.total_cost == pytest.approx(
        oracle.evaluate_moves([], "us").total_cost
    )
    assert prepositioned.total_cost < oracle.solve().total_cost
