#!/usr/bin/env python3
from __future__ import annotations

import argparse
import subprocess
import sys
from datetime import UTC, datetime
from pathlib import Path

STAGE1 = Path(__file__).resolve().parent
RUN_ALL = STAGE1 / "run_all.py"


def repetition_command(batch_prefix: str, repetition: int) -> list[str]:
    return [
        sys.executable,
        str(RUN_ALL),
        "--batch-id",
        f"{batch_prefix}-r{repetition:02d}",
        "--from-run",
        "S1-19",
        "--through-run",
        "S1-28",
    ]


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--repetitions", type=int, default=2)
    parser.add_argument(
        "--first-repetition",
        type=int,
        default=2,
        help="number assigned to the first new repetition (default: 2)",
    )
    parser.add_argument(
        "--batch-prefix",
        default=f"stage1-local-repetitions-{datetime.now(UTC):%Y%m%dT%H%M%SZ}",
    )
    args = parser.parse_args(argv)
    if args.repetitions <= 0:
        parser.error("--repetitions must be positive")
    if args.first_repetition <= 0:
        parser.error("--first-repetition must be positive")
    return args


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)
    failures: list[int] = []
    for repetition in range(
        args.first_repetition,
        args.first_repetition + args.repetitions,
    ):
        command = repetition_command(args.batch_prefix, repetition)
        print(f"\n=== Local Stage 1 repetition {repetition} ===", flush=True)
        result = subprocess.run(command, check=False)
        if result.returncode != 0:
            failures.append(repetition)

    if failures:
        print(
            "Local repetitions with non-complete batches: "
            + ", ".join(map(str, failures)),
            file=sys.stderr,
        )
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
