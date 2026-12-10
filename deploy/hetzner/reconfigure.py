#!/usr/bin/env python3
import os

from common import read_config, show_stack, validate_config, wait_for_replicas, write_config_and_deploy

runtime_names = (
    "START_AT",
    "SCENARIO_YAML_BASE64",
    "OBJECT_ID_OFFSET",
    "PLACEMENT_POLICY",
    "RELOCATION_MODE",
    "FORECAST_AMPLITUDE_NOISE",
    "FORECAST_PHASE_NOISE",
    "FORECAST_ERROR_SEED",
)
changes = {name: os.environ[name] for name in runtime_names if name in os.environ}
if not changes:
    raise SystemExit(
        f"Set one or more of {', '.join(runtime_names)}, then run reconfigure.py."
    )

config = read_config()
if not config:
    raise SystemExit("No deployed configuration found. Run deploy.py first.")
config.update(changes)
validate_config(config)
if not config.get("NODE_IMAGE") or not config.get("FORECAST_IMAGE"):
    raise SystemExit("The deployed configuration is incomplete. Deploy the images again.")

print("Applying configuration without pulling images or resetting state...")
write_config_and_deploy(config)
if not wait_for_replicas(16):
    show_stack(tasks=True)
    raise SystemExit("Timed out waiting for all 16 Swarm services to become ready.")
show_stack()

print(f"""
Reconfiguration complete. Images and persistent state were preserved.
Shared UTC start: {config['START_AT']}
Scenario YAML: supplied inline
Object ID offset: {config['OBJECT_ID_OFFSET']}
Placement policy: {config['PLACEMENT_POLICY']}
Relocation mode: {config.get('RELOCATION_MODE', 'precopy')}
Forecast amplitude noise: {config.get('FORECAST_AMPLITUDE_NOISE', '0')}
Forecast phase noise: {config.get('FORECAST_PHASE_NOISE', '0')}
Forecast error seed: {config.get('FORECAST_ERROR_SEED', '1')}
""")
