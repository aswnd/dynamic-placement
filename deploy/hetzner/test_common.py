import base64

import pytest

from common import ssh_options, validate_config


def valid_config() -> dict[str, str]:
    return {
        "START_AT": "2026-09-21T12:00:00Z",
        "SCENARIO_YAML_BASE64": base64.b64encode(b"duration: 10\n").decode(),
        "OBJECT_ID_OFFSET": "0",
        "PLACEMENT_POLICY": "reactive",
    }


def test_optional_experiment_controls_default_to_perfect_precopy() -> None:
    validate_config(valid_config())


@pytest.mark.parametrize(
    ("name", "value"),
    [
        ("RELOCATION_MODE", "copy-after-release"),
        ("FORECAST_AMPLITUDE_NOISE", "-0.1"),
        ("FORECAST_AMPLITUDE_NOISE", "nan"),
        ("FORECAST_PHASE_NOISE", "1"),
        ("FORECAST_PHASE_NOISE", "inf"),
        ("FORECAST_ERROR_SEED", "1.5"),
    ],
)
def test_rejects_invalid_experiment_control(name: str, value: str) -> None:
    config = valid_config()
    config[name] = value

    with pytest.raises(SystemExit):
        validate_config(config)


def test_accepts_release_then_assign_and_forecast_noise() -> None:
    config = valid_config()
    config.update(
        {
            "RELOCATION_MODE": "release-then-assign",
            "FORECAST_AMPLITUDE_NOISE": "0.8",
            "FORECAST_PHASE_NOISE": "0.4",
            "FORECAST_ERROR_SEED": "-3",
        }
    )

    validate_config(config)


def test_known_hosts_file_enables_strict_host_verification() -> None:
    options = ssh_options("/tmp/experiment-known-hosts")

    assert "StrictHostKeyChecking=yes" in options
    assert "UserKnownHostsFile=/tmp/experiment-known-hosts" in options
    assert "UserKnownHostsFile=/dev/null" not in options
