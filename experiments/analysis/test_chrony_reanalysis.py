import pytest
from chrony_reanalysis import gap_interval, tracking_bound


def test_saved_s1_01_snapshot_bound():
    # Saved loadgen-ap snapshot: Last offset is deliberately not System time.
    tracking = """System time     : 0.000736003 seconds slow of NTP time
Last offset     : -0.000186876 seconds
Root delay      : 0.155678287 seconds
Root dispersion : 0.004430235 seconds
Leap status     : Normal
"""
    assert tracking_bound(tracking)["corrected_bound_ms"] == pytest.approx(83.0053815)
    assert tracking_bound(tracking.replace("0.000736003", "-0.000736003")) == tracking_bound(tracking)
    with pytest.raises(ValueError):
        tracking_bound(tracking.replace("Normal", "Not synchronised"))
    with pytest.raises(ValueError):
        tracking_bound(tracking.replace("Root delay", "Missing delay"))


def test_cutover_uncertainty_changes_selected_completion_not_client_durations():
    result = gap_interval([1.0, 1.99, 2.01, 4.0], 2.0, 4.0, 0.1)
    assert result["nominal_ms"] == pytest.approx(2010)
    assert result["minimum_ms"] == pytest.approx(1990)
    assert result["maximum_ms"] == pytest.approx(3000)
    assert result["last_completion_selection_changes"]
    # A quiet interval around commit leaves the same completion selected.
    stable = gap_interval([1.0, 4.0], 2.0, 4.0, 0.1)
    assert stable["minimum_ms"] == stable["maximum_ms"] == 3000
    # Missing a definitely-before completion must not manufacture a bound.
    assert gap_interval([1.99, 4.0], 2.0, 4.0, 0.1)["maximum_ms"] is None
