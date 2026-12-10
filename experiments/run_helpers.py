from __future__ import annotations

import re
import shlex
import subprocess
from pathlib import Path
from typing import IO, Collection


SAFE_NAME = re.compile(r"[A-Za-z0-9_.-]+")


def require_safe_name(value: str, description: str) -> str:
    if not SAFE_NAME.fullmatch(value):
        raise ValueError(f"{description} may contain only letters, digits, '.', '_' and '-'")
    return value


def start_ssh(
    host: str,
    command: str,
    log_path: Path,
    ssh_command: str,
    ssh_options: tuple[str, ...],
) -> tuple[subprocess.Popen[str], IO[str]]:
    log_path.parent.mkdir(parents=True, exist_ok=True)
    output = log_path.open("x", encoding="utf-8")
    process = subprocess.Popen(
        [*shlex.split(ssh_command), *ssh_options, f"root@{host}", command],
        stdout=output,
        stderr=subprocess.STDOUT,
        text=True,
    )
    return process, output


def wait_processes(
    processes: dict[str, tuple[subprocess.Popen[str], IO[str]]],
    allowed_nonzero: Collection[str] = (),
) -> dict[str, int]:
    failures: list[str] = []
    statuses: dict[str, int] = {}
    for name, (process, output) in processes.items():
        status = process.wait()
        output.close()
        statuses[name] = status
        if status != 0 and name not in allowed_nonzero:
            failures.append(f"{name} exited with status {status}")
    if failures:
        raise RuntimeError("; ".join(failures))
    return statuses


def copy_remote_directory(
    host: str,
    remote_path: str,
    destination: Path,
    ssh_command: str,
    ssh_options: tuple[str, ...],
) -> None:
    destination.mkdir(parents=True, exist_ok=False)
    ssh = shlex.split(ssh_command)
    scp = [str(Path(ssh[0]).with_name("scp")), *ssh[1:]]
    subprocess.run(
        [
            *scp, *ssh_options, "-r",
            f"root@{host}:{remote_path.rstrip('/')}/.",
            str(destination),
        ],
        check=True,
    )


def upload_file(
    host: str,
    source: Path,
    destination: str,
    ssh_command: str,
    ssh_options: tuple[str, ...],
) -> None:
    with source.open("rb") as handle:
        subprocess.run(
            [*shlex.split(ssh_command), *ssh_options, f"root@{host}", f"cat > {shlex.quote(destination)}"],
            stdin=handle,
            check=True,
        )
