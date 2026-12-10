import io
import tarfile
from importlib.util import module_from_spec, spec_from_file_location
from pathlib import Path

import pytest

spec = spec_from_file_location("install", Path(__file__).with_name("install.py"))
install = module_from_spec(spec)
spec.loader.exec_module(install)


def test_inventory_rejects_duplicate_and_invalid_hosts(tmp_path):
    inventory = tmp_path / "vms.yaml"
    inventory.write_text("vms: [192.0.2.1, 192.0.2.1]\n")
    with pytest.raises(ValueError, match="duplicate"):
        install.hosts(inventory)
    inventory.write_text("vms: [192.0.2.1, not-an-ip]\n")
    with pytest.raises(ValueError, match="invalid"):
        install.hosts(inventory)


def test_install_bundle_contains_runtime_inputs_and_excludes_caches():
    with tarfile.open(fileobj=io.BytesIO(install.archive()), mode="r:gz") as bundle:
        names = set(bundle.getnames())
    assert {
        "prototype/Dockerfile",
        "prototype/forecast/service.py",
        "prototype/loadgen/locustfile.py",
        "deploy/containernet/emulate.py",
        "deploy/containernet/oracle_run.py",
        "deploy/hetzner/config/garage-fsn.toml",
        "oracle/measurements.yaml",
        "experiments/scenarios/03-abrupt-region-shift.yaml",
    } <= names
    assert not any("__pycache__" in name or name.endswith(".pyc") for name in names)


def test_plain_inventory(tmp_path):
    inventory = tmp_path / ".vms"
    inventory.write_text("192.0.2.1\n\n192.0.2.2\n")
    assert install.hosts(inventory) == ["192.0.2.1", "192.0.2.2"]


def test_empty_inventory_is_rejected(tmp_path):
    inventory = tmp_path / "vms.yaml"
    inventory.write_text("vms: []\n")
    with pytest.raises(ValueError, match="nonempty"):
        install.hosts(inventory)


def test_ssh_requires_verified_host_key():
    command = install.ssh_command("192.0.2.1", Path("/tmp/verified_hosts"), "true")
    assert "StrictHostKeyChecking=yes" in command
    assert "UserKnownHostsFile=/tmp/verified_hosts" in command
    assert "root@192.0.2.1" in command
