import json
import subprocess

from experiments.policy_revision.probe import ROOT, load_scenario_text, snapshots


def decisions(filename):
    path = ROOT / "experiments/scenarios" / filename
    scenario = load_scenario_text(path.read_text(), source=path)
    data = snapshots(scenario, scenario.workloads[0])
    result = subprocess.run(
        ["go", "run", "./cmd/policyprobe"],
        input=json.dumps(data),
        text=True,
        capture_output=True,
        cwd=ROOT / "prototype",
        check=True,
    )
    return {entry["variant"]: entry["moves"] for entry in json.loads(result.stdout)}


def test_short_burst_has_a_real_decision_flip():
    result = decisions("12-short-remote-burst.yaml")
    assert [(move["from"], move["to"]) for move in result["proactive-free"]] == [
        ("eu", "us"),
        ("us", "eu"),
    ]
    assert result["proactive-demand-weighted"] == []
    assert len(result["reactive-free"]) == 2
    assert result["reactive-demand-weighted"] == []


def test_aware_moves_earlier_during_lull_and_later_after_peak():
    early = decisions("15-lull-before-remote-peak.yaml")
    late = decisions("16-peak-before-remote-trough.yaml")
    for result in (early, late):
        assert len(result["proactive-free"]) == 1
        assert len(result["proactive-demand-weighted"]) == 1
        assert result["proactive-free"][0]["to"] == "us"
        assert result["proactive-demand-weighted"][0]["to"] == "us"
    assert (
        early["proactive-demand-weighted"][0]["starts_at"]
        < early["proactive-free"][0]["starts_at"]
    )
    assert (
        late["proactive-demand-weighted"][0]["starts_at"]
        > late["proactive-free"][0]["starts_at"]
    )


def test_gradual_three_region_journey_keeps_load_constant_and_changes_twice():
    path = ROOT / "experiments/scenarios/17-gradual-ap-eu-us-journey.yaml"
    scenario = load_scenario_text(path.read_text(), source=path)
    workload = scenario.workloads[0]
    assert workload.target.placement_hint == "ap"
    for at, expected in (
        (0, {"ap": 50, "eu": 0, "us": 0}),
        (210, {"ap": 25, "eu": 25, "us": 0}),
        (390, {"ap": 0, "eu": 50, "us": 0}),
        (570, {"ap": 0, "eu": 25, "us": 25}),
        (720, {"ap": 0, "eu": 0, "us": 50}),
    ):
        assert {
            region: rate.rate_at(at) for region, rate in workload.rates.items()
        } == expected
    result = decisions(path.name)
    for variant in result:
        assert [(move["from"], move["to"]) for move in result[variant]] == [
            ("ap", "eu"),
            ("eu", "us"),
        ]
    assert (
        result["proactive-free"][0]["starts_at"]
        < result["reactive-free"][0]["starts_at"]
    )


def test_steady_near_balanced_load_is_not_worth_a_disruptive_move():
    result = decisions("18-steady-near-balanced.yaml")
    for mode in ("reactive", "proactive"):
        assert [(move["from"], move["to"]) for move in result[f"{mode}-free"]] == [
            ("eu", "us")
        ]
        assert result[f"{mode}-demand-weighted"] == []


def test_longer_burst_changes_aware_decision_without_changing_other_load():
    short = ROOT / "experiments/scenarios/12-short-remote-burst.yaml"
    long = ROOT / "experiments/scenarios/19-worthwhile-remote-burst.yaml"
    first = load_scenario_text(short.read_text(), source=short)
    second = load_scenario_text(long.read_text(), source=long)
    a, b = first.workloads[0], second.workloads[0]
    assert first.duration == second.duration
    assert (
        a.target.placement_hint,
        a.methods,
        a.initial_state_size,
        a.mutation_size,
    ) == (
        b.target.placement_hint,
        b.methods,
        b.initial_state_size,
        b.mutation_size,
    )
    assert a.rates["eu"] == b.rates["eu"]
    assert a.rates["ap"] == b.rates["ap"]
    assert [(point.at, point.rps) for point in a.rates["us"].points] == [
        (0, 0),
        (120, 100),
        (140, 0),
    ]
    assert [(point.at, point.rps) for point in b.rates["us"].points] == [
        (0, 0),
        (120, 100),
        (150, 0),
    ]
    assert decisions(short.name)["proactive-demand-weighted"] == []
    result = decisions(long.name)
    for variant, moves in result.items():
        assert [(move["from"], move["to"]) for move in moves] == [
            ("eu", "us"),
            ("us", "eu"),
        ], variant


def test_policy_scenarios_stay_within_normalized_single_object_load():
    for path in sorted((ROOT / "experiments/scenarios").glob("*.yaml")):
        if path.name.startswith("10-"):
            continue  # The capacity ramp intentionally reaches 300 rps.
        scenario = load_scenario_text(path.read_text(), source=path)
        for workload in scenario.workloads:
            boundaries = {
                point.at for rate in workload.rates.values() for point in rate.points
            }
            for at in boundaries:
                assert (
                    sum(rate.rate_at(at) for rate in workload.rates.values()) <= 120
                ), (path, at)
