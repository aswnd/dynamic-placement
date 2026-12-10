#!/usr/bin/env python3
from concurrent.futures import ThreadPoolExecutor
import os
import re
import shlex

from common import (
    FSN,
    LOADGEN_HOSTS,
    SYSTEM_HOSTS,
    initialize_garage,
    read_config,
    remote,
    show_stack,
    upload_deploy_directory,
    validate_config,
    wait_for_replicas,
    write_config_and_deploy,
)

image_tag = os.environ.get("IMAGE_TAG", "")
registry = os.environ.get("REGISTRY", "").rstrip("/")
if not image_tag or not registry:
    raise SystemExit("Usage: REGISTRY=ghcr.io/<owner> IMAGE_TAG=<published-tag> deploy.py\nThe first deployment also requires START_AT.")
if not re.fullmatch(r"[A-Za-z0-9_.-]+", image_tag):
    raise SystemExit(f"IMAGE_TAG contains characters that are not valid in a container tag: {image_tag}")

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
config = read_config()
if config:
    if any(name in os.environ for name in runtime_names):
        raise SystemExit("Experiment configuration is already active. Use reconfigure.py to change it.")
else:
    if not os.environ.get("START_AT"):
        raise SystemExit("The first deployment requires START_AT (for example 2026-09-20T12:00:00Z).")
    if not os.environ.get("SCENARIO_YAML_BASE64"):
        raise SystemExit("The first deployment requires SCENARIO_YAML_BASE64.")
    config = {
        "START_AT": os.environ["START_AT"],
        "SCENARIO_YAML_BASE64": os.environ["SCENARIO_YAML_BASE64"],
        "OBJECT_ID_OFFSET": os.environ.get("OBJECT_ID_OFFSET", "0"),
        "PLACEMENT_POLICY": os.environ.get("PLACEMENT_POLICY", "reactive"),
        "RELOCATION_MODE": os.environ.get("RELOCATION_MODE", "precopy"),
        "FORECAST_AMPLITUDE_NOISE": os.environ.get("FORECAST_AMPLITUDE_NOISE", "0"),
        "FORECAST_PHASE_NOISE": os.environ.get("FORECAST_PHASE_NOISE", "0"),
        "FORECAST_ERROR_SEED": os.environ.get("FORECAST_ERROR_SEED", "1"),
    }
validate_config(config)

config["NODE_IMAGE"] = f"{registry}/master-thesis-node:{image_tag}"
config["FORECAST_IMAGE"] = f"{registry}/master-thesis-forecast:{image_tag}"
loadgen_image = f"{registry}/master-thesis-loadgen:{image_tag}"

pulls = [(host, config["NODE_IMAGE"]) for host in SYSTEM_HOSTS]
pulls.append((FSN, config["FORECAST_IMAGE"]))
pulls.extend((host, loadgen_image) for host in LOADGEN_HOSTS)
print("Pulling container images...")
try:
    with ThreadPoolExecutor(max_workers=len(pulls)) as pool:
        futures = [pool.submit(remote, host, f"docker pull --quiet {shlex.quote(image)}") for host, image in pulls]
        for future in futures:
            future.result()
except Exception as error:
    raise SystemExit("Failed to pull one or more images. Confirm the packages and tag are accessible to the deployment hosts.") from error

upload_deploy_directory()
print("Deploying the new images without resetting state or changing configuration...")
write_config_and_deploy(config)

if not wait_for_replicas(16):
    show_stack(tasks=True)
    raise SystemExit("Timed out waiting for all 16 Swarm services to become ready.")
show_stack()

bucket_check = (
    "c=$(docker ps -q --filter label=com.docker.swarm.service.name=prototype_garage-fsn); "
    'docker exec "$c" /garage bucket info object-frames >/dev/null 2>&1'
)
try:
    remote(FSN, bucket_check)
except Exception:
    print("Initializing Garage for this new deployment...")
    initialize_garage()

print(f"""
Image deployment complete. Existing configuration and all persistent state were preserved.
Image tag: {image_tag}
Shared UTC start: {config['START_AT']}
Scenario YAML: supplied inline
Object ID offset: {config['OBJECT_ID_OFFSET']}
Placement policy: {config['PLACEMENT_POLICY']}
Relocation mode: {config.get('RELOCATION_MODE', 'precopy')}
Forecast amplitude noise: {config.get('FORECAST_AMPLITUDE_NOISE', '0')}
Forecast phase noise: {config.get('FORECAST_PHASE_NOISE', '0')}
Forecast error seed: {config.get('FORECAST_ERROR_SEED', '1')}
Load-generator image: {loadgen_image}
""")
