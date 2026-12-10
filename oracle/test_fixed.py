from pathlib import Path

import pytest
import yaml

from oracle.fixed import fixed_plan
from prototype.loadgen.scenario import load_scenario_text


ROOT = Path(__file__).resolve().parents[1]


def test_fixed_oracle_selects_each_objects_full_trace_optimum() -> None:
    source = ROOT / "experiments/scenarios/09-independent-objects.yaml"

    scenario, plan = fixed_plan(source)

    assert [path["initial_cluster"] for path in plan["paths"]] == ["eu", "us", "eu"]
    assert [entry["object"]["placement_hint"] for entry in scenario["workloads"]] == [
        "eu",
        "us",
        "eu",
    ]
    assert all(path["moves"] == [] for path in plan["paths"])
    # Independent expected request count × RTT in seconds.
    expected = [
        720 * 30 * 0.000432,
        180 * 30 * 0.106497 + 540 * 30 * 0.000374,
        360 * 30 * 0.000432 + 360 * 30 * 0.172734,
    ]
    assert [path["modeled_cost_units"] for path in plan["paths"]] == pytest.approx(
        expected
    )
    assert plan["paths"][1]["cluster_costs"]["eu"] > expected[1]

    original = load_scenario_text(source.read_text())
    effective = load_scenario_text(yaml.safe_dump(scenario))
    assert [w.rates for w in original.workloads] == [
        w.rates for w in effective.workloads
    ]
    assert [w.target.placement_hint for w in effective.workloads] == ["eu", "us", "eu"]
