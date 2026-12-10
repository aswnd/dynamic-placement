import csv
import json
import statistics
import subprocess
import time
from datetime import UTC, datetime

import yaml

REGIONS = {"eu": "fsn", "us": "ash", "ap": "sin"}


def load_plan(path, scenario_bytes):
    plan = json.loads(path.read_text(encoding="utf-8"))
    scenario = yaml.safe_load(scenario_bytes)
    if (
        plan.get("schema_version") not in (2, 3)
        or plan.get("scenario") != scenario["name"]
        or plan.get("objective") != "cumulative_request_latency"
        or plan.get("cost_unit") != "request_seconds"
        or plan.get("rpc_timeout_seconds") != 30
        or not isinstance(plan.get("duration_seconds"), (int, float))
        or plan["duration_seconds"] <= 0
        or plan.get("latency_cost") != "L_ms/1000"
        or plan.get("relocation_total_seconds") != 7.206946191648148
        or plan.get("relocation_downtime_seconds") != 2.912493664388889
    ):
        raise ValueError(
            "oracle plan does not match the scenario, 30-second RPC deadline, "
            "or latency model"
        )
    expected = {
        (entry["object"]["kind"], entry["object"]["id"]): entry
        for entry in scenario["workloads"]
    }
    if len(expected) != len(scenario["workloads"]) or len(plan["paths"]) != len(
        expected
    ):
        raise ValueError("oracle requires one path per distinct object")
    seen = set()
    for entry in plan["paths"]:
        key = (entry["object_kind"], entry["object_id"])
        if key not in expected or key in seen:
            raise ValueError("oracle plan contains a missing or duplicate object")
        seen.add(key)
        if (
            entry["workload"] != expected[key]["name"]
            or entry["initial_cluster"] != expected[key]["object"]["placement_hint"]
        ):
            raise ValueError("oracle path does not match workload or initial placement")
        source = entry["initial_cluster"]
        setup = entry.get("setup_moves", [])
        if setup:
            if (plan["schema_version"] != 3
                or plan.get("setup_policy") != "relocate_after_configuration"
                or len(setup) != 1
                or setup[0].get("source") != source
                or setup[0].get("destination") not in REGIONS.keys() - {source}):
                raise ValueError("oracle plan contains an invalid setup move")
            source = setup[0]["destination"]
        if entry.get("traffic_initial_cluster", source) != source:
            raise ValueError("oracle traffic placement does not follow setup")
        previous = -1
        for move in entry["moves"]:
            at = move["time_seconds"]
            if (
                not 0 <= at < plan["duration_seconds"]
                or at <= previous
                or move["source"] != source
                or move["destination"] not in REGIONS.keys() - {source}
            ):
                raise ValueError("oracle plan contains an invalid move")
            source, previous = move["destination"], at
    return plan


def await_preparation(data, plan, object_id_offset, start):
    pending = {
        (entry["object_kind"], entry["object_id"] + object_id_offset)
        for entry in plan["paths"]
    }
    while pending and time.time() < start:
        for region in REGIONS.values():
            log = data / f"node-{region}" / "service.log"
            if not log.exists():
                continue
            with log.open(encoding="utf-8") as handle:
                for line in handle:
                    if not line.startswith("{"):
                        continue
                    try:
                        event = json.loads(line)
                    except json.JSONDecodeError:
                        continue
                    if (
                        event.get("event") == "object_execution"
                        and event.get("method") == "configure"
                        and event.get("phase") == "end"
                        and event.get("outcome") == "ok"
                    ):
                        pending.discard(
                            (event.get("object_kind"), event.get("object_id"))
                        )
        if pending:
            time.sleep(0.5)
    if pending:
        raise RuntimeError(
            "oracle objects were not prepared before start; choose a later --start-at"
        )


def execute_path(entry, ips, start, object_id_offset):
    source = entry["initial_cluster"]
    records = []
    setup = [{**move, "phase": "setup", "time_seconds": None}
             for move in entry.get("setup_moves", [])]
    for move in setup + entry["moves"]:
        is_setup = move.get("phase") == "setup"
        scheduled = time.time() if is_setup else start + move["time_seconds"]
        if is_setup and scheduled + 7.206946191648148 >= start:
            raise RuntimeError("insufficient setup time for oracle pre-positioning")
        time.sleep(max(0, scheduled - time.time()))
        invoked = datetime.now(UTC)
        region = REGIONS[source]
        result = subprocess.run(
            [
                "docker",
                "exec",
                f"mn.node-{region}",
                "/bin/stale-invoke",
                "relocate",
                f"--target={ips[f'node-{region}']}:9090",
                f"--target-identity=RT-{region.upper()}-1",
                f"--object-kind={entry['object_kind']}",
                f"--object-id={entry['object_id'] + object_id_offset}",
                f"--target-cluster={move['destination']}",
                "--timeout=150s",
            ],
            capture_output=True,
            text=True,
            check=False,
        )
        records.append(
            {
                **move,
                "object_kind": entry["object_kind"],
                "object_id": entry["object_id"] + object_id_offset,
                "scheduled_at": datetime.fromtimestamp(scheduled, UTC).isoformat(),
                "invoked_at": invoked.isoformat(),
                "completed_at": datetime.now(UTC).isoformat(),
                "returncode": result.returncode,
                "output": result.stdout + result.stderr,
            }
        )
        if is_setup and time.time() >= start:
            raise RuntimeError("oracle setup relocation did not finish before traffic")
        if result.returncode:
            break  # A failed relocation may have changed ownership; never guess its source.
        source = move["destination"]
    return records


def await_results(data, plan, run_id, deadline):
    paths = [
        data / "results" / plan["scenario"] / region / run_id for region in REGIONS
    ]
    while time.time() < deadline:
        if all((path / "metadata.json").exists() for path in paths):
            return paths
        time.sleep(1)
    raise RuntimeError("load generators did not finish; inspect their service logs")


def summarize(data, plan, run_id, paths, relocations):
    result = {"plan": plan, "relocations": relocations, "workloads": []}
    for entry in plan["paths"]:
        latencies = []
        statuses = {}
        for path in paths:
            with (path / "samples.csv").open(newline="", encoding="utf-8") as handle:
                for row in csv.DictReader(handle):
                    if row["workload"] != entry["workload"]:
                        continue
                    statuses[row["status"]] = statuses.get(row["status"], 0) + 1
                    if row["status"] == "OK":
                        latencies.append(float(row["latency_ms"]))
        latencies.sort()
        result["workloads"].append(
            {
                "workload": entry["workload"],
                "statuses": statuses,
                "latency_mean_ms": statistics.fmean(latencies) if latencies else None,
                "latency_p95_ms": latencies[round(0.95 * (len(latencies) - 1))]
                if latencies
                else None,
                "latency_p99_ms": latencies[round(0.99 * (len(latencies) - 1))]
                if latencies
                else None,
            }
        )
    (data / "oracle-evaluation.json").write_text(json.dumps(result, indent=2) + "\n")
    return result
