#!/usr/bin/env python3
from datetime import datetime, timezone
import os
import re
import shlex
import subprocess
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
PROTOTYPE_DIR = ROOT / "prototype"

registry = os.environ.get("REGISTRY", "").rstrip("/")
source = os.environ.get("SOURCE_URL", "")
if not registry or not source:
    raise SystemExit(
        "Usage: REGISTRY=ghcr.io/<owner> SOURCE_URL=https://github.com/<owner>/<repo> "
        "./deploy/hetzner/publish_images.py"
    )
platform = os.environ.get("PLATFORM", "linux/amd64")
revision = subprocess.run(["git", "-C", ROOT, "rev-parse", "HEAD"], check=True, text=True, stdout=subprocess.PIPE).stdout.strip()
image_tag = os.environ.get("IMAGE_TAG")
if not image_tag:
    image_tag = revision[:12]
    dirty = subprocess.run(
        ["git", "-C", ROOT, "status", "--porcelain", "--untracked-files=normal"],
        check=True,
        text=True,
        stdout=subprocess.PIPE,
    ).stdout
    if dirty:
        image_tag += "-dirty-" + datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
if not re.fullmatch(r"[A-Za-z0-9_.-]+", image_tag):
    raise SystemExit(f"IMAGE_TAG contains characters that are not valid in a container tag: {image_tag}")

for name, dockerfile in (("node", "Dockerfile"), ("forecast", "forecast/Dockerfile"), ("loadgen", "loadgen/Dockerfile")):
    image = f"{registry}/master-thesis-{name}:{image_tag}"
    print(f"Building and pushing {image}")
    subprocess.run(
        [
            "docker", "buildx", "build", "--platform", platform, "--file", str(PROTOTYPE_DIR / dockerfile),
            "--label", f"org.opencontainers.image.source={source}",
            "--label", f"org.opencontainers.image.revision={revision}",
            "--tag", image, "--push", str(PROTOTYPE_DIR),
        ],
        check=True,
    )

print(f"""
Published tag: {image_tag}

For the first push, make each package accessible to the deployment hosts
in your registry's package settings.

Then deploy without resetting existing state:
  REGISTRY={shlex.quote(registry)} IMAGE_TAG={image_tag} ./deploy/hetzner/deploy.py

For a first deployment, also set START_AT and any non-default experiment configuration.
""")
