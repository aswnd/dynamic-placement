from pathlib import Path
import importlib, sys

import pytest

HERE = Path(__file__).parent
sys.path.insert(0, str(HERE))
from hetzner_performance_common import PLATEAUS, _is_sustainable, parser, scenario
from run_helpers import wait_processes
from s1_29 import HIGH_CAPACITY_PLATEAUS, SPEC as HIGH_CAPACITY_SPEC

def specs():
    return [importlib.import_module(f"s1_{number:02d}").SPEC for number in range(2, 16)]

def test_all_definitions_have_expected_duration_and_valid_unique_objects():
    for spec in specs():
        raw = scenario(spec)
        assert raw["duration"] == ("900s" if spec.capacity else "600s")
        ids = [w["object"]["id"] for w in raw["workloads"]]
        assert len(ids) == len(set(ids))

def test_capacity_has_exact_plateaus():
    for spec in specs()[:2]:
        raw = scenario(spec); ingress = spec.objects[0][2]
        points = raw["workloads"][0]["regions"][ingress]
        assert [p["rps"] for p in points] == list(PLATEAUS)
        assert [p["at"] for p in points] == [f"{i*90}s" for i in range(10)]

def test_high_capacity_follow_up_starts_at_1000_rps():
    raw = scenario(HIGH_CAPACITY_SPEC)
    points = raw["workloads"][0]["regions"]["eu"]
    assert raw["duration"] == "900s"
    assert [point["rps"] for point in points] == list(HIGH_CAPACITY_PLATEAUS)
    assert HIGH_CAPACITY_PLATEAUS[0] == 1000
    assert [point["at"] for point in points] == [f"{i * 90}s" for i in range(10)]

def test_multi_object_aggregate_rates_and_placements():
    expected = {"S1-12": (1,10), "S1-13": (10,100), "S1-14": (3,30), "S1-15": (30,300)}
    for spec in specs()[10:]:
        assert (len(spec.objects), sum(o[3] for o in spec.objects)) == expected[spec.run]
        if spec.run in {"S1-14", "S1-15"}: assert all(owner == ingress for _,owner,ingress,_ in spec.objects)

def test_many_object_run_has_longer_preparation_window():
    by_run = {spec.run: spec for spec in specs()}
    assert parser(by_run["S1-14"]).parse_args([]).start_delay_seconds == 180
    assert parser(by_run["S1-15"]).parse_args([]).start_delay_seconds == 360

def test_capacity_runner_can_allow_load_generator_saturation():
    class Process:
        def __init__(self, status): self.status = status
        def wait(self): return self.status

    class Output:
        def close(self): pass

    failed_loadgen = {"loadgen-us": (Process(1), Output())}
    assert wait_processes(failed_loadgen, {"loadgen-us"}) == {"loadgen-us": 1}
    with pytest.raises(RuntimeError, match="loadgen-us exited with status 1"):
        wait_processes(failed_loadgen)

def test_capacity_rejects_fast_failures_even_when_success_latency_is_low():
    steady = {
        "dropped": 0,
        "scheduling_delay_p95_ms": 1,
        "offered_rps": 100,
        "achieved_rps": 99,
        "offered_over_250_ms_fraction": .01,
    }
    assert not _is_sustainable(steady)
    steady["offered_over_250_ms_fraction"] = .009
    assert _is_sustainable(steady)
