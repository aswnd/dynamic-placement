import csv
import math
from datetime import datetime

from experiments.analysis.helpers import read_json


def samples(path):
    manifest = read_json(path / "manifest.json")
    for file in (path / "results").glob("*/*/*/samples.csv"):
        region = file.parent.parent.name
        metadata = read_json(file.with_name("metadata.json"))
        shift = (
            datetime.fromisoformat(metadata["actual_start_utc"])
            - datetime.fromisoformat(manifest["start_at"])
        ).total_seconds()
        with file.open(newline="", encoding="utf-8") as handle:
            for row in csv.DictReader(handle):
                yield (
                    region,
                    int(row["object_id"]) - manifest["object_id_offset"],
                    shift + float(row["scheduled_at_s"]),
                    row["status"],
                    float(row["latency_ms"]) if row["latency_ms"] else 30000.0,
                )


def summary(rows):
    values = [r[4] for r in rows]
    ordered = sorted(r[4] for r in rows if r[3] == "OK")
    n = len(values)
    assert n
    return {
        "offers": n,
        "failures": sum(r[3] != "OK" for r in rows),
        "mean_ms": round(sum(values) / n, 3),
        "p50_ms": ordered[math.ceil(0.50 * len(ordered)) - 1],
        "p90_ms": ordered[math.ceil(0.90 * len(ordered)) - 1],
        "p95_ms": ordered[math.ceil(0.95 * len(ordered)) - 1],
        "p99_ms": ordered[math.ceil(0.99 * len(ordered)) - 1],
        "over_250": sum(v > 250 for v in values),
        "over_1s": sum(v > 1000 for v in values),
        "excess_ms": round(sum(max(0, v - 250) for v in values), 3),
    }
