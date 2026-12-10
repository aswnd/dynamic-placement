import pytest

from experiments.analysis.stage3_oracle_validation import ROOT, replay
from oracle.model import Measurements, Oracle, Step, load_scenario


def test_replay_charges_source_destination_and_triangular_wait():
    workload = load_scenario(
        ROOT / "experiments/scenarios/03-abrupt-region-shift.yaml"
    ).workloads[0]
    model = Oracle(
        Measurements(
            {
                "eu": {"eu": 100.0, "us": 200.0},
                "us": {"eu": 200.0, "us": 100.0},
                "ap": {"ap": 0.0},
            }
        ),
        workload,
        [Step(0, {"eu": 10.0})],
        10,
    )
    # Four seconds at 0.1 s RTT, six at 0.2 s, plus a two-second
    # interruption at 10 requests/s: 4 + 12 + 10*2^2/2 = 36 request-s.
    assert replay(model, "eu", [("eu", "us", 4.0, 6.0)], 10.0) == pytest.approx(36.0)


def test_replay_rejects_overlapping_cutovers():
    workload = load_scenario(
        ROOT / "experiments/scenarios/03-abrupt-region-shift.yaml"
    ).workloads[0]
    model = Oracle(
        Measurements(
            {
                "eu": {"eu": 0.0, "us": 0.0},
                "us": {"eu": 0.0, "us": 0.0},
                "ap": {"ap": 0.0},
            }
        ),
        workload,
        [Step(0, {"eu": 10.0})],
        10,
    )
    with pytest.raises(AssertionError):
        replay(model, "eu", [("eu", "us", 4.0, 6.0), ("us", "eu", 5.0, 7.0)], 10.0)
