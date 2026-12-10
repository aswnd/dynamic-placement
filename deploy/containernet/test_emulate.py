from pathlib import Path
from types import SimpleNamespace

import pytest
import yaml

from deploy.containernet import emulate


def test_wan_delays_reproduce_measured_pair_means():
    rtt = yaml.safe_load((emulate.ROOT / "oracle/measurements.yaml").read_text())[
        "rtt_ms"
    ]
    arms = emulate.wan_delays({"rtt_ms": rtt})
    for left, right in (("fsn", "ash"), ("fsn", "sin"), ("ash", "sin")):
        a, b = emulate.REGIONS[left][0], emulate.REGIONS[right][0]
        expected = (rtt[a][b] + rtt[b][a]) / 2
        actual = 4 * emulate.ACCESS_DELAY_MS + 2 * (arms[left] + arms[right])
        assert actual == pytest.approx(expected)
    assert 4 * emulate.ACCESS_DELAY_MS == pytest.approx(0.4)


def test_commands_use_hetzner_regions_and_isolated_lan_addresses():
    ips = emulate.addresses()
    args = SimpleNamespace(
        relocation_mode="precopy",
        placement_policy="proactive",
        movement_pricing="free",
        object_id_offset=987,
        run_id="example",
        start_at="2030-01-01T00:00:00Z",
        forecast_amplitude_noise=0,
        forecast_phase_noise=0,
        forecast_error_seed=1,
        setup_scenario=None,
        policy_run=False,
        trace_seed="",
    )
    commands = emulate.service_commands(ips, args, "c2NlbmFyaW8=")
    assert len(ips) == 19
    assert len(set(ips.values())) == len(ips)
    assert (
        sum(len(emulate.services_in_region(region, ips)) for region in emulate.REGIONS)
        == 19
    )
    assert {
        name
        for region in emulate.REGIONS
        for name in emulate.services_in_region(region, ips)
    } == set(ips)
    assert "forecast" in emulate.services_in_region("fsn", ips)
    assert "forecast" not in emulate.services_in_region("ash", ips)
    assert "forecast" not in emulate.services_in_region("sin", ips)
    for region, (logical, subnet) in emulate.REGIONS.items():
        assert ips[f"loadgen-{region}"].startswith(f"10.10.{subnet}.")
        assert f"--cluster-id={logical}" in commands[f"node-{region}"]
        assert "--movement-pricing=free" in commands[f"node-{region}"]
        assert "--target" in commands[f"loadgen-{region}"]
        assert f"{ips[f'gateway-{region}']}:9090" in commands[f"loadgen-{region}"]
        assert "--load-region" in commands[f"loadgen-{region}"]
        assert logical in commands[f"loadgen-{region}"]
        assert (
            f"--node-address={ips[f'node-{region}']}:9090" in commands[f"node-{region}"]
        )
        for peer in emulate.REGIONS:
            assert f"etcd-{peer}=http://{ips[f'etcd-{peer}']}:2380" in " ".join(
                commands[f"etcd-{region}"]
            )
            assert ips[f"postgres-{peer}"] in " ".join(commands[f"node-{region}"])

    assert "--skip-prepare" not in commands["loadgen-fsn"]
    args.trace_seed = "shared-trace"
    paired = emulate.service_commands(ips, args, "c2NlbmFyaW8=")
    assert paired["loadgen-fsn"][-2:] == ["--trace-seed", "shared-trace"]
    args.setup_scenario = Path("setup.yaml")
    args.trace_seed = "s2-pair-02-r05"
    stage2 = emulate.service_commands(ips, args, "c2NlbmFyaW8=")
    assert stage2["loadgen-ash"][-5:] == [
        "--trace-seed",
        "s2-pair-02-r05",
        "--skip-prepare",
        "--stop-file",
        "/results/traffic.stop",
    ]
