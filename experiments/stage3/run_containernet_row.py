from __future__ import annotations

import io
import shlex
import tarfile
from pathlib import Path

from experiments.policy_revision.containernet import remote


def collect(
    host: str,
    known_hosts: Path | None,
    location: str,
    directory: Path,
    run_id: str,
    definition: dict,
    offset: int,
    variant: str,
) -> None:
    # Transfer only experiment evidence, never PostgreSQL or object-store data.
    paths = [f"runs/{run_id}"]
    paths += [
        f"results/audit-{workload['object']['id'] + offset}.json"
        for workload in definition["workloads"]
    ]
    paths += [
        f"results/{definition['name']}/{region}/{run_id}"
        for region in ("eu", "us", "ap")
    ]
    if variant == "oracle":
        paths.append("oracle-evaluation.json")
    payload = remote(
        host,
        known_hosts,
        f"tar -cz -C {shlex.quote(location)} {shlex.join(paths)}",
    )
    with tarfile.open(fileobj=io.BytesIO(payload), mode="r:gz") as bundle:
        bundle.extractall(directory, filter="data")
