import importlib

import pytest

from clock_bounds import manifest_bound_ms, tracking_bound

SNAPSHOT = """System time     : 0.000736003 seconds slow of NTP time
Last offset     : -0.000186876 seconds
Root delay      : 0.155678287 seconds
Root dispersion : 0.004430235 seconds
Leap status     : Normal
"""


def test_manifest_uses_snapshots_instead_of_cached_scalar_bounds():
    manifest = {
        "clock_error_bound_ms": 4.617111,
        "clock_measurements": {
            "first": {"tracking": SNAPSHOT, "error_bound_ms": 4.617111},
            "second": {"tracking": SNAPSHOT.replace("0.155678287", "0.175678287")},
        },
    }
    assert manifest_bound_ms(manifest) == pytest.approx(93.0053815)
    assert tracking_bound(SNAPSHOT)["error_bound_ms"] == pytest.approx(83.0053815)


@pytest.mark.parametrize("snapshot", [
    SNAPSHOT.replace("Normal", "Not synchronised"),
    SNAPSHOT.replace("Root delay", "Missing delay"),
    SNAPSHOT.replace("0.155678287", "1e999"),
    SNAPSHOT.replace("0.004430235", "-0.004430235"),
])
def test_invalid_snapshots_cannot_supply_a_bound(snapshot):
    with pytest.raises(ValueError):
        tracking_bound(snapshot)


@pytest.mark.parametrize("module_name,function_name", [
    ("experiments.stage1.s1_01", "clock_measurements"),
    ("experiments.stage1.hetzner_performance_common", "_clock"),
    ("experiments.stage2.hetzner_performance", "clock_bounds"),
])
def test_acquisition_records_documented_bound_and_rejects_unsynchronised_hosts(
    monkeypatch, module_name, function_name,
):
    module = importlib.import_module(module_name)
    monkeypatch.setattr(module, "remote", lambda *args, **kwargs: SNAPSHOT)
    measurements, bound = getattr(module, function_name)()
    assert len(measurements) == 6
    assert bound == pytest.approx(83.0053815)
    assert all(host["error_bound_ms"] == bound and host["tracking"] == SNAPSHOT
               for host in measurements.values())
    monkeypatch.setattr(
        module, "remote",
        lambda *args, **kwargs: SNAPSHOT.replace("Normal", "Not synchronised"),
    )
    with pytest.raises(module.Inconclusive, match="not synchronised"):
        getattr(module, function_name)()
