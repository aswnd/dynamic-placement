import os
from pathlib import Path


os.environ.setdefault(
    "VM_CONFIG",
    str(Path(__file__).resolve().parent / "deploy/hetzner/vms.example.yaml"),
)
