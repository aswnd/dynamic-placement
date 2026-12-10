#!/usr/bin/env python3
import argparse
import base64
import csv
import json
import shlex
import shutil
import subprocess
import time
from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, datetime
from pathlib import Path
from threading import Event

import yaml

if __package__:
    from . import oracle_run
else:
    import oracle_run

ROOT = Path(__file__).resolve().parents[2]
REGIONS = {"fsn": ("eu", 1), "ash": ("us", 2), "sin": ("ap", 3)}
IMAGES = {
    "etcd": "prototype-emulation-etcd",
    "postgres": "prototype-emulation-postgres",
    "garage": "prototype-emulation-garage",
    "node": "prototype-emulation-node",
    "gateway": "prototype-emulation-gateway",
    "forecast": "prototype-emulation-forecast",
    "loadgen": "prototype-emulation-loadgen",
}
ACCESS_DELAY_MS = 0.1  # loadgen link only; regional services share one VM
# Public, format-valid dummy credentials, shared with the deployment examples.
GARAGE_ACCESS_KEY = "GK" + "0" * 32
GARAGE_SECRET_KEY = "0" * 64


def addresses():
    hosts = {}
    for region, (_, subnet) in REGIONS.items():
        for service, suffix in (
            ("etcd", 10),
            ("postgres", 11),
            ("garage", 12),
            ("node", 13),
            ("gateway", 14),
            ("loadgen", 15),
        ):
            hosts[f"{service}-{region}"] = f"10.10.{subnet}.{suffix}"
    hosts["forecast"] = "10.10.1.16"
    return hosts


def services_in_region(region, ips):
    return {
        name: ip
        for name, ip in ips.items()
        if name.endswith(f"-{region}") or (name == "forecast" and region == "fsn")
    }


def wan_delays(measurements):
    rtt = measurements["rtt_ms"]
    eu_us = (rtt["eu"]["us"] + rtt["us"]["eu"]) / 2
    eu_ap = (rtt["eu"]["ap"] + rtt["ap"]["eu"]) / 2
    us_ap = (rtt["us"]["ap"] + rtt["ap"]["us"]) / 2
    # Only the source loadgen link is shaped (two endpoints, round trip).
    a, b, c = (value - 4 * ACCESS_DELAY_MS for value in (eu_us, eu_ap, us_ap))
    arms = {"fsn": (a + b - c) / 4, "ash": (a + c - b) / 4, "sin": (b + c - a) / 4}
    if any(delay < 0 for delay in arms.values()):
        raise ValueError("measured RTTs cannot be represented by a nonnegative star")
    return arms


def service_commands(ips, args, scenario):
    cluster = ",".join(f"etcd-{r}=http://{ips[f'etcd-{r}']}:2380" for r in REGIONS)
    endpoints = ",".join(f"{ips[f'etcd-{r}']}:2379" for r in REGIONS)
    databases = ",".join(
        f"{logical}=postgres://prototype:REPLACE_WITH_POSTGRES_PASSWORD@{ips[f'postgres-{region}']}:5432/prototype?sslmode=disable"
        for region, (logical, _) in REGIONS.items()
    )
    commands = {}
    for region, (logical, _) in REGIONS.items():
        etcd = f"etcd-{region}"
        commands[etcd] = [
            "/usr/local/bin/etcd",
            f"--name={etcd}",
            "--data-dir=/etcd-data",
            "--listen-client-urls=http://0.0.0.0:2379",
            f"--advertise-client-urls=http://{ips[etcd]}:2379",
            "--listen-peer-urls=http://0.0.0.0:2380",
            f"--initial-advertise-peer-urls=http://{ips[etcd]}:2380",
            f"--initial-cluster={cluster}",
            "--initial-cluster-state=new",
            "--initial-cluster-token=prototype-hetzner",
            "--heartbeat-interval=500",
            "--election-timeout=5000",
        ]
        commands[f"garage-{region}"] = ["/garage", "server"]
        commands[f"gateway-{region}"] = [
            "/usr/local/bin/traefik",
            "--entrypoints.grpc.address=:9090",
            "--providers.file.filename=/etc/traefik/dynamic.yaml",
        ]
        commands[f"node-{region}"] = [
            "/bin/node",
            f"--etcd-endpoints={endpoints}",
            f"--cluster-database-urls={databases}",
            f"--object-store-access-key={GARAGE_ACCESS_KEY}",
            f"--object-store-secret-key={GARAGE_SECRET_KEY}",
            f"--relocation-mode={args.relocation_mode}",
            f"--placement-policy={args.placement_policy}",
            f"--movement-pricing={args.movement_pricing}",
            f"--forecast-url=http://{ips['forecast']}:8080",
            f"--runtime-id=RT-{region.upper()}-1",
            f"--node-address={ips[f'node-{region}']}:9090",
            f"--cluster-id={logical}",
            f"--object-store-endpoint=http://{ips[f'garage-{region}']}:3900",
        ]
        commands[f"loadgen-{region}"] = [
            "locust",
            "-f",
            "/app/locustfile.py",
            "--headless",
            "-u",
            "1",
            "-r",
            "1",
            "--scenario-yaml-base64",
            scenario,
            "--load-region",
            logical,
            "--object-id-offset",
            str(args.object_id_offset),
            "--target",
            f"{ips[f'gateway-{region}']}:9090",
            "--results-dir",
            "/results",
            "--run-id",
            args.run_id,
            "--start-at",
            args.start_at,
        ]
        if getattr(args, "recovery_pause_seconds", 0):
            commands[f"node-{region}"].insert(0, "RECOVERY_TRACE=1")
            commands[f"node-{region}"].insert(0, "env")
            commands[f"loadgen-{region}"].insert(0, "RECOVERY_TRACE=1")
            commands[f"loadgen-{region}"].insert(0, "env")
            commands[f"gateway-{region}"] += ["--accesslog=true", "--accesslog.format=json", "--accesslog.fields.headers.names.X-Request-Id=keep"]
        if args.trace_seed:
            commands[f"loadgen-{region}"] += ["--trace-seed", args.trace_seed]
        if args.setup_scenario or args.policy_run:
            commands[f"loadgen-{region}"] += [
                "--skip-prepare",
            ]
        if args.setup_scenario:
            commands[f"loadgen-{region}"] += ["--stop-file", "/results/traffic.stop"]
    commands["forecast"] = [
        "python",
        "/app/service.py",
        f"--scenario-yaml-base64={scenario}",
        f"--object-id-offset={args.object_id_offset}",
        f"--start-at={args.start_at}",
        f"--amplitude-noise={args.forecast_amplitude_noise}",
        f"--phase-noise={args.forecast_phase_noise}",
        f"--error-seed={args.forecast_error_seed}",
    ]
    return commands


def initialize_garage():
    def execute(*command):
        return subprocess.run(
            ["docker", "exec", "mn.garage-fsn", "/garage", *command],
            check=True,
            text=True,
            capture_output=True,
        ).stdout.strip()

    ids = {}
    for _ in range(60):
        try:
            ids = {
                r: subprocess.run(
                    ["docker", "exec", f"mn.garage-{r}", "/garage", "node", "id"],
                    check=True,
                    text=True,
                    capture_output=True,
                ).stdout.splitlines()[0]
                for r in REGIONS
            }
            break
        except (subprocess.CalledProcessError, IndexError):
            time.sleep(1)
    if not ids:
        raise RuntimeError(
            "Garage did not become ready; inspect garage service.log files"
        )
    if (
        subprocess.run(
            [
                "docker",
                "exec",
                "mn.garage-fsn",
                "/garage",
                "bucket",
                "info",
                "object-frames",
            ],
            check=False,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
        ).returncode
        == 0
    ):
        return
    execute("node", "connect", ids["ash"])
    execute("node", "connect", ids["sin"])
    time.sleep(3)
    for region, node_id in ids.items():
        execute(
            "layout", "assign", "-z", region, "-c", "20GB", node_id.split("@", 1)[0]
        )
    execute("layout", "apply", "--version", "1")
    execute(
        "key",
        "import",
        "--yes",
        "-n",
        "prototype",
        GARAGE_ACCESS_KEY,
        GARAGE_SECRET_KEY,
    )
    execute("bucket", "create", "object-frames")
    execute(
        "bucket",
        "allow",
        "--read",
        "--write",
        "--owner",
        "object-frames",
        "--key",
        "prototype",
    )


def stage2_setup(args, ips, data, object_id):
    setup = base64.b64encode(args.setup_scenario.read_bytes()).decode("ascii")
    start = datetime.now(UTC).timestamp() + 30
    command = [
        "docker",
        "exec",
        "mn.loadgen-fsn",
        "locust",
        "-f",
        "/app/locustfile.py",
        "--headless",
        "-u",
        "1",
        "-r",
        "1",
        "--scenario-yaml-base64",
        setup,
        "--load-region",
        "eu",
        "--target",
        f"{ips['gateway-fsn']}:9090",
        "--results-dir",
        "/results",
        "--run-id",
        "setup",
        "--object-id-offset",
        str(args.object_id_offset),
        "--trace-seed",
        args.trace_seed + "-setup",
        "--start-at",
        datetime.fromtimestamp(start, UTC).strftime("%Y-%m-%dT%H:%M:%SZ"),
    ]
    with (data / "setup.log").open("w") as output:
        subprocess.run(command, check=True, stdout=output, stderr=subprocess.STDOUT)
    setup_results = (
        data
        / "results"
        / yaml.safe_load(args.setup_scenario.read_text())["name"]
        / "eu"
        / "setup"
    )
    with (setup_results / "samples.csv").open(newline="") as samples:
        rows = list(csv.DictReader(samples))
    if len(rows) != 1 or rows[0]["status"] != "OK":
        raise RuntimeError(
            f"Stage 2 baseline write failed; inspect {data / 'setup.log'}"
        )
    # Require the baseline write to have reached Garage, as in Stage 2 on Hetzner.
    deadline = time.monotonic() + 240
    while time.monotonic() < deadline:
        with (data / "node-fsn/service.log").open() as log:
            if any(
                (record := json.loads(line)).get("event") == "durability_upload"
                and record.get("phase") == "end"
                and record.get("outcome") == "ok"
                and record.get("object_id") == object_id
                and int(record.get("garage_through", 0)) >= 1
                for line in log
                if line.startswith("{")
            ):
                return
        time.sleep(2)
    raise RuntimeError("baseline write did not reach Garage")


def policy_prepare(args, ips, scenario, data):
    command = [
        "docker",
        "exec",
        "mn.loadgen-fsn",
        "locust",
        "-f",
        "/app/locustfile.py",
        "--headless",
        "-u",
        "1",
        "-r",
        "1",
        "--scenario-yaml-base64",
        scenario,
        "--load-region",
        "eu",
        "--target",
        f"{ips['gateway-fsn']}:9090",
        "--results-dir",
        "/results",
        "--run-id",
        args.run_id + "-prepare",
        "--object-id-offset",
        str(args.object_id_offset),
        "--start-at",
        args.start_at,
        "--prepare-only",
        "--rpc-timeout",
        "30s",
    ]
    with (data / "prepare.log").open("w") as output:
        subprocess.run(command, check=True, stdout=output, stderr=subprocess.STDOUT)
    if datetime.now(UTC) >= datetime.fromisoformat(args.start_at):
        raise RuntimeError("shared start passed during benchmark preparation")


def policy_finish(args, ips, data, definition):
    name = definition["name"]
    duration_text = str(definition["duration"])
    duration = (
        float(duration_text[:-1]) * {"s": 1, "m": 60, "h": 3600}[duration_text[-1]]
    )
    deadline = datetime.fromisoformat(args.start_at).timestamp() + duration + 90
    samples = [
        f"/results/{name}/{logical}/{args.run_id}/samples.csv"
        for logical, _ in REGIONS.values()
    ]
    while time.time() < deadline:
        if all(
            (data / path.lstrip("/")).with_name("metadata.json").is_file()
            for path in samples
        ):
            break
        time.sleep(2)
    else:
        raise RuntimeError(
            "regional generators did not finish; inspect loadgen service logs"
        )
    for workload in definition["workloads"]:
        object_id = workload["object"]["id"] + args.object_id_offset
        report = f"/results/audit-{object_id}.json"
        command = [
            "docker",
            "exec",
            "mn.loadgen-fsn",
            "python",
            "/app/benchmark_audit.py",
            "--target",
            f"{ips['gateway-fsn']}:9090",
            "--object-id",
            str(object_id),
            "--placement-hint",
            workload["object"]["placement_hint"],
            "--samples",
            *samples,
            "--output",
            report,
        ]
        with (data / f"audit-{object_id}.log").open("w") as output:
            subprocess.run(command, check=True, stdout=output, stderr=subprocess.STDOUT)


def policy_resources(path, stop):
    import docker

    client = docker.from_env()
    names = [
        f"{kind}-{region}"
        for region in REGIONS
        for kind in ("node", "postgres", "garage")
    ]
    containers = {name: client.containers.get(f"mn.{name}") for name in names}
    try:
        with path.open("x", buffering=1) as output:
            while not stop.is_set():
                collected = datetime.now(UTC).isoformat()
                tick = time.monotonic_ns()
                for name, container in containers.items():
                    record = {
                        "event": "container_stats",
                        "collected_at": collected,
                        "collected_monotonic_ns": tick,
                        "region": REGIONS[name.split("-")[1]][0],
                        "service": name,
                        "container_id": container.id,
                        "container_name": f"mn.{name}",
                        "stats": container.stats(stream=False, one_shot=True),
                    }
                    output.write(json.dumps(record, separators=(",", ":")) + "\n")
                stop.wait(max(0, 1 - (time.monotonic_ns() - tick) / 1e9))
    finally:
        client.close()


def configure_policy_entry(args, entry):
    args.scenario = Path(entry["scenario"])
    args.run_id = entry["run_id"]
    args.object_id_offset = entry["object_id_offset"]
    args.trace_seed = entry["trace_seed"]
    args.forecast_amplitude_noise = entry["amplitude_noise"]
    args.forecast_phase_noise = entry["phase_noise"]
    args.forecast_error_seed = entry["error_seed"]
    args.placement_policy = entry.get("placement_policy", "proactive")
    args.movement_pricing = entry.get("movement_pricing", "demand-weighted")


def policy_batch(args, ips, data, plan):
    for index, entry in enumerate(plan):
        if index:
            for name in ("forecast", *(f"node-{region}" for region in REGIONS)):
                subprocess.run(
                    [
                        "docker",
                        "exec",
                        f"mn.{name}",
                        "/bin/bash",
                        "-c",
                        "kill $(cat /logs/service.pid)",
                    ],
                    check=True,
                )
            # Wait for the previous node leases before reusing the runtime IDs.
            time.sleep(10)
            args.start_at = datetime.fromtimestamp(time.time() + 30, UTC).strftime(
                "%Y-%m-%dT%H:%M:%SZ"
            )
        configure_policy_entry(args, entry)
        scenario_text = args.scenario.read_bytes()
        encoded = base64.b64encode(scenario_text).decode("ascii")
        commands = service_commands(ips, args, encoded)
        if index:
            for name in ("forecast", *(f"node-{region}" for region in REGIONS)):
                subprocess.run(
                    [
                        "docker",
                        "exec",
                        "-d",
                        f"mn.{name}",
                        "/bin/bash",
                        "-c",
                        f"echo $$ > /logs/service.pid; exec {shlex.join(commands[name])} > /logs/service.log 2>&1",
                    ],
                    check=True,
                )
        per_run = data / "runs" / args.run_id
        if entry.get("oracle_plan"):
            oracle_plan = oracle_run.load_plan(
                Path(entry["oracle_plan"]), scenario_text
            )
            policy_prepare(args, ips, encoded, data)
            for region in REGIONS:
                name = f"loadgen-{region}"
                subprocess.run(
                    [
                        "docker",
                        "exec",
                        "-d",
                        f"mn.{name}",
                        "/bin/bash",
                        "-c",
                        f"exec {shlex.join(commands[name])} > /logs/service.log 2>&1",
                    ],
                    check=True,
                )
            oracle_experiment(args, ips, data, oracle_plan, scenario_text)
            shutil.copyfile(
                data / "oracle-evaluation.json", per_run / "oracle-evaluation.json"
            )
            for region in REGIONS:
                shutil.copyfile(
                    data / f"loadgen-{region}" / "service.log",
                    per_run / f"loadgen-{region}.log",
                )
            print(f"Completed oracle run {args.run_id}", flush=True)
            continue
        per_run.mkdir(parents=True, exist_ok=False)
        (per_run / "scenario.yaml").write_bytes(scenario_text)
        (per_run / "start-at.txt").write_text(args.start_at + "\n")
        stop = Event()
        with ThreadPoolExecutor(max_workers=1) as pool:
            resource = pool.submit(
                policy_resources, per_run / "container-stats.jsonl", stop
            )
            try:
                policy_prepare(args, ips, encoded, data)
                for region in REGIONS:
                    name = f"loadgen-{region}"
                    subprocess.run(
                        [
                            "docker",
                            "exec",
                            "-d",
                            f"mn.{name}",
                            "/bin/bash",
                            "-c",
                            f"exec {shlex.join(commands[name])} > /logs/service.log 2>&1",
                        ],
                        check=True,
                    )
                policy_finish(args, ips, data, yaml.safe_load(scenario_text))
            finally:
                stop.set()
                resource.result()
                for region in REGIONS:
                    shutil.copyfile(
                        data / f"node-{region}" / "service.log",
                        per_run / f"node-{region}.jsonl",
                    )
                    shutil.copyfile(
                        data / f"loadgen-{region}" / "service.log",
                        per_run / f"loadgen-{region}.log",
                    )
        print(f"Completed policy run {args.run_id}", flush=True)


def oracle_experiment(args, ips, data, plan, scenario_text):
    per_run = data / "runs" / args.run_id
    per_run.mkdir(parents=True, exist_ok=False)
    (per_run / "scenario.yaml").write_bytes(scenario_text)
    (per_run / "start-at.txt").write_text(args.start_at + "\n")
    stop = Event()
    with ThreadPoolExecutor(max_workers=1) as pool:
        resource = pool.submit(
            policy_resources, per_run / "container-stats.jsonl", stop
        )
        try:
            oracle_run.await_preparation(
                data,
                plan,
                args.object_id_offset,
                datetime.fromisoformat(args.start_at).timestamp(),
            )
            with ThreadPoolExecutor(max_workers=len(plan["paths"])) as moves:
                futures = [
                    moves.submit(
                        oracle_run.execute_path,
                        entry,
                        ips,
                        datetime.fromisoformat(args.start_at).timestamp(),
                        args.object_id_offset,
                    )
                    for entry in plan["paths"]
                ]
                relocations = [
                    record for future in futures for record in future.result()
                ]
            paths = oracle_run.await_results(
                data,
                plan,
                args.run_id,
                datetime.fromisoformat(args.start_at).timestamp()
                + plan["duration_seconds"]
                + 60,
            )
            oracle_run.summarize(data, plan, args.run_id, paths, relocations)
            if any(record["returncode"] for record in relocations):
                raise RuntimeError(
                    "oracle relocation failed; see oracle-evaluation.json"
                )
            policy_finish(args, ips, data, yaml.safe_load(scenario_text))
            print(f"Measured oracle evaluation: {data / 'oracle-evaluation.json'}")
        finally:
            stop.set()
            resource.result()
            for region in REGIONS:
                log = data / f"node-{region}" / "service.log"
                if log.exists():
                    shutil.copyfile(log, per_run / f"node-{region}.jsonl")


def stage2_relocate(args, ips, data, object_id):
    start = datetime.fromisoformat(args.start_at).timestamp()
    time.sleep(max(0, start + 10 - time.time()))
    started_at = datetime.now(UTC).isoformat()
    relocation = subprocess.run(
        [
            "docker",
            "exec",
            "mn.node-fsn",
            "/bin/stale-invoke",
            "relocate",
            f"--target={ips['node-fsn']}:9090",
            "--target-identity=RT-FSN-1",
            "--object-kind=benchmark",
            f"--object-id={object_id}",
            f"--target-cluster={args.relocate_to}",
            "--timeout=150s",
        ],
        capture_output=True,
        text=True,
        check=False,
    )
    record = {
        "started_at": started_at,
        "completed_at": datetime.now(UTC).isoformat(),
        "returncode": relocation.returncode,
        "output": relocation.stdout + relocation.stderr,
    }
    (data / "relocation.json").write_text(json.dumps(record, indent=2) + "\n")
    if relocation.returncode:
        raise RuntimeError(f"relocation failed: {record['output']}")
    target = {logical: region for region, (logical, _) in REGIONS.items()}[
        args.relocate_to
    ]
    first = None
    deadline = time.monotonic() + 180
    while time.monotonic() < deadline:
        with (data / f"node-{target}/service.log").open() as log:
            for line in log:
                if not line.startswith("{"):
                    continue
                event = json.loads(line)
                if (
                    event.get("event") != "object_execution"
                    or event.get("phase") != "end"
                    or event.get("outcome") != "ok"
                    or event.get("object_id") != object_id
                    or event.get("serving_runtime_id") != f"RT-{target.upper()}-1"
                ):
                    continue
                observed = datetime.fromisoformat(event["time"])
                if first is None:
                    first = observed
                if (observed - first).total_seconds() >= 10:
                    record.update(
                        first_target_success=first.isoformat(),
                        ten_seconds_target_success=observed.isoformat(),
                    )
                    (data / "relocation.json").write_text(
                        json.dumps(record, indent=2) + "\n"
                    )
                    (data / "results/traffic.stop").touch()
                    return
        time.sleep(2)
    raise RuntimeError("target did not prove ten seconds of successful service")


def run(args):
    # Import net first: Containernet's link and node modules import each other.
    # isort: off
    from mininet.net import Containernet
    from mininet.link import TCLink
    from mininet.node import Host, OVSBridge
    # isort: on

    plan = (
        json.loads(args.policy_plan.read_text())["runs"] if args.policy_plan else None
    )
    if plan:
        configure_policy_entry(args, plan[0])
    ips = addresses()
    measurements = yaml.safe_load((ROOT / "oracle/measurements.yaml").read_text())
    delays = wan_delays(measurements)
    scenario_text = args.scenario.read_bytes()
    oracle_plan = (
        oracle_run.load_plan(args.oracle_plan, scenario_text)
        if args.oracle_plan
        else None
    )
    scenario = base64.b64encode(scenario_text).decode("ascii")
    object_id = (
        (
            yaml.safe_load(scenario_text)["workloads"][0]["object"]["id"]
            + args.object_id_offset
        )
        if args.setup_scenario
        else None
    )
    commands = service_commands(ips, args, scenario)
    data = args.data_dir.resolve()
    data.mkdir(parents=True, exist_ok=True)
    net = Containernet(controller=None, link=TCLink)
    nodes = {}
    try:
        core = net.addHost("wan", cls=Host, ip="10.20.0.1/30")
        for region, (_, subnet) in REGIONS.items():
            switch = net.addSwitch(f"s{subnet}", cls=OVSBridge)
            router = net.addHost(
                f"router-{region}", cls=Host, ip=f"10.10.{subnet}.1/24"
            )
            net.addLink(
                router,
                switch,
                intfName1=f"{router.name}-lan",
                params1={"ip": f"10.10.{subnet}.1/24"},
            )
            net.addLink(
                router,
                core,
                intfName1=f"{router.name}-wan",
                intfName2=f"wan-{region}",
                params1={"ip": f"10.20.0.{4 * (subnet - 1) + 2}/30"},
                params2={"ip": f"10.20.0.{4 * (subnet - 1) + 1}/30"},
                delay=f"{delays[region]:.6f}ms",
            )
            for name, ip in services_in_region(region, ips).items():
                kind = name.split("-", 1)[0]
                directory = data / name
                directory.mkdir(parents=True, exist_ok=True)
                volumes = [f"{directory}:/logs:rw"]
                if kind == "etcd":
                    volumes.append(f"{directory}/data:/etcd-data:rw")
                if kind == "postgres":
                    volumes.append(f"{directory}/data:/var/lib/postgresql/data:rw")
                if kind == "garage":
                    source = (
                        ROOT / f"deploy/hetzner/config/garage-{region}.toml"
                    ).read_text()
                    for peer in REGIONS:
                        source = source.replace(
                            f"garage-{peer}:3901", f"{ips[f'garage-{peer}']}:3901"
                        )
                    config = directory / "garage.toml"
                    config.write_text(source)
                    volumes += [
                        f"{directory}/meta:/var/lib/garage/meta:rw",
                        f"{directory}/store:/var/lib/garage/data:rw",
                        f"{config}:/etc/garage.toml:ro",
                    ]
                if kind == "gateway":
                    source = (
                        ROOT / f"deploy/hetzner/config/traefik-{region}.yaml"
                    ).read_text()
                    config = directory / "dynamic.yaml"
                    config.write_text(
                        source.replace(
                            f"node-{region}:9090", f"{ips[f'node-{region}']}:9090"
                        )
                    )
                    volumes.append(f"{config}:/etc/traefik/dynamic.yaml:ro")
                if kind == "loadgen":
                    output = data / "results"
                    output.mkdir(exist_ok=True)
                    volumes.append(f"{output}:/results:rw")
                env = (
                    {
                        "POSTGRES_DB": "prototype",
                        "POSTGRES_USER": "prototype",
                        "POSTGRES_PASSWORD": "REPLACE_WITH_POSTGRES_PASSWORD",
                    }
                    if kind == "postgres"
                    else {}
                )
                node = net.addDocker(
                    name,
                    ip=f"{ip}/24",
                    dimage=IMAGES[kind],
                    dcmd="/bin/bash",
                    environment=env,
                    volumes=volumes,
                )
                nodes[name] = node
                net.addLink(
                    node,
                    switch,
                    intfName1=f"cn-{subnet}-{ip.rsplit('.', 1)[1]}",
                    params1={"ip": f"{ip}/24"},
                    **({"delay": f"{ACCESS_DELAY_MS}ms"} if kind == "loadgen" else {}),
                )
        net.start()
        for region, (_, subnet) in REGIONS.items():
            router = net.get(f"router-{region}")
            router.cmd("sysctl -w net.ipv4.ip_forward=1")
            router.cmd(f"ip route add 10.10.0.0/16 via 10.20.0.{4 * (subnet - 1) + 1}")
            core.cmd(
                f"ip route add 10.10.{subnet}.0/24 via 10.20.0.{4 * (subnet - 1) + 2}"
            )
        core.cmd("sysctl -w net.ipv4.ip_forward=1")
        for name, node in nodes.items():
            subnet = 1 if name == "forecast" else REGIONS[name.rsplit("-", 1)[1]][1]
            # Several upstream images have no `ip` binary. Configure their netns from the host.
            pid = subprocess.check_output(
                ["docker", "inspect", "-f", "{{.State.Pid}}", f"mn.{name}"], text=True
            ).strip()
            interface = f"cn-{subnet}-{ips[name].rsplit('.', 1)[1]}"
            subprocess.run(
                ["nsenter", "-t", pid, "-n", "ip", "link", "set", interface, "up"],
                check=True,
            )
            subprocess.run(
                [
                    "nsenter",
                    "-t",
                    pid,
                    "-n",
                    "ip",
                    "route",
                    "replace",
                    "default",
                    "via",
                    f"10.10.{subnet}.1",
                ],
                check=True,
            )
        # Check the isolated LANs and WAN routes before launching any workload.
        for region in REGIONS:
            source = nodes[f"loadgen-{region}"]
            peer = ips["node-ash" if region == "fsn" else "node-fsn"]
            pid = subprocess.check_output(
                ["docker", "inspect", "-f", "{{.State.Pid}}", f"mn.{source.name}"],
                text=True,
            ).strip()
            subprocess.run(
                ["nsenter", "-t", pid, "-n", "ping", "-c", "1", "-W", "3", peer],
                check=True,
                stdout=subprocess.DEVNULL,
            )
        for name in [
            *(f"etcd-{r}" for r in REGIONS),
            *(f"garage-{r}" for r in REGIONS),
            *(f"postgres-{r}" for r in REGIONS),
            "forecast",
        ]:
            if name.startswith("postgres"):
                command = ["/usr/local/bin/docker-entrypoint.sh", "postgres"]
            else:
                command = commands[name]
            # Exec in background only after routes exist. Persist each service's stdout/stderr.
            subprocess.run(
                [
                    "docker",
                    "exec",
                    "-d",
                    f"mn.{name}",
                    "/bin/bash",
                    "-c",
                    (
                        f"echo $$ > /logs/service.pid; exec {shlex.join(command)} > /logs/service.log 2>&1"
                        if plan and name == "forecast"
                        else f"exec {shlex.join(command)} > /logs/service.log 2>&1"
                    ),
                ],
                check=True,
            )
        initialize_garage()
        for region in REGIONS:
            for _ in range(60):
                ready = subprocess.run(
                    [
                        "docker",
                        "exec",
                        f"mn.postgres-{region}",
                        "pg_isready",
                        "-U",
                        "prototype",
                        "-d",
                        "prototype",
                    ],
                    check=False,
                    stdout=subprocess.DEVNULL,
                    stderr=subprocess.DEVNULL,
                )
                if ready.returncode == 0:
                    break
                time.sleep(1)
            else:
                raise RuntimeError(f"postgres-{region} did not become ready")
        for name in [
            *(f"node-{r}" for r in REGIONS),
            *(f"gateway-{r}" for r in REGIONS),
        ]:
            subprocess.run(
                [
                    "docker",
                    "exec",
                    "-d",
                    f"mn.{name}",
                    "/bin/bash",
                    "-c",
                    (
                        f"echo $$ > /logs/service.pid; exec {shlex.join(commands[name])} > /logs/service.log 2>&1"
                        if plan and name.startswith("node-")
                        else f"exec {shlex.join(commands[name])} > /logs/service.log 2>&1"
                    ),
                ],
                check=True,
            )
        for region in REGIONS:
            pid = subprocess.check_output(
                ["docker", "inspect", "-f", "{{.State.Pid}}", f"mn.loadgen-{region}"],
                text=True,
            ).strip()
            for kind in ("node", "gateway"):
                for _ in range(60):
                    probe = subprocess.run(
                        [
                            "nsenter",
                            "-t",
                            pid,
                            "-n",
                            "python3",
                            "-c",
                            "import socket; socket.create_connection(("
                            + repr(ips[f"{kind}-{region}"])
                            + ", 9090), 1).close()",
                        ],
                        check=False,
                        stdout=subprocess.DEVNULL,
                        stderr=subprocess.DEVNULL,
                    )
                    if probe.returncode == 0:
                        break
                    time.sleep(1)
                else:
                    raise RuntimeError(f"{kind}-{region} did not become reachable")
        print(
            "Hetzner topology ready; regional LANs: 10.10.1/24 (eu), .2/24 (us), .3/24 (ap)"
        )
        print("WAN one-way delays (ms):", delays)
        if plan:
            policy_batch(args, ips, data, plan)
            return
        if args.setup_scenario:
            stage2_setup(args, ips, data, object_id)
            if (
                datetime.now(UTC).timestamp()
                >= datetime.fromisoformat(args.start_at).timestamp()
            ):
                raise RuntimeError(
                    "shared start passed during Stage 2 setup; choose a later --start-at"
                )
        if args.policy_run:
            policy_prepare(args, ips, scenario, data)
        for region in REGIONS:
            if args.setup_scenario and REGIONS[region][0] != args.relocate_to:
                continue
            name = f"loadgen-{region}"
            subprocess.run(
                [
                    "docker",
                    "exec",
                    "-d",
                    f"mn.{name}",
                    "/bin/bash",
                    "-c",
                    f"exec {shlex.join(commands[name])} > /logs/service.log 2>&1",
                ],
                check=True,
            )
        print(
            f"Results: {data / 'results'}; service logs: {data}/<service>/service.log"
        )
        if args.recovery_pause_seconds:
            if __package__:
                from .recovery_diagnostic import run as recovery_diagnostic
            else:
                from recovery_diagnostic import run as recovery_diagnostic
            recovery_diagnostic(args, ips, data)
        elif oracle_plan:
            oracle_experiment(args, ips, data, oracle_plan, scenario_text)
        elif args.setup_scenario:
            stage2_relocate(args, ips, data, object_id)
            target = {logical: region for region, (logical, _) in REGIONS.items()}[
                args.relocate_to
            ]
            result = (
                data
                / f"results/{yaml.safe_load(scenario_text)['name']}/{args.relocate_to}/{args.run_id}/metadata.json"
            )
            for _ in range(60):
                if result.exists():
                    break
                time.sleep(1)
            else:
                raise RuntimeError(f"loadgen-{target} did not finalize its results")
        elif args.policy_run:
            policy_finish(args, ips, data, yaml.safe_load(scenario_text))
        elif args.stop_after:
            time.sleep(args.stop_after)
        else:
            input(
                "Press Enter to stop and remove emulated containers (persistent data remains)...\n"
            )
    finally:
        net.stop()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--scenario", required=True, type=Path)
    parser.add_argument(
        "--start-at",
        required=True,
        help="Future UTC start, shared by forecast and loadgens",
    )
    parser.add_argument("--run-id", required=True)
    parser.add_argument("--data-dir", type=Path, default=ROOT / "results/emulation")
    parser.add_argument(
        "--stop-after",
        type=int,
        default=0,
        help="Stop after N seconds instead of waiting for Enter",
    )
    parser.add_argument("--recovery-pause-seconds", type=int, choices=(30, 45, 60), default=0)
    parser.add_argument("--object-id-offset", type=int, default=0)
    parser.add_argument(
        "--setup-scenario",
        type=Path,
        help="Stage 2 baseline write scenario before traffic",
    )
    parser.add_argument(
        "--relocate-to", choices=("us", "ap"), help="Explicit Stage 2 relocation target"
    )
    parser.add_argument(
        "--trace-seed", default="", help="Shared loadgen trace seed for paired runs"
    )
    parser.add_argument(
        "--oracle-plan",
        type=Path,
        help="Offline oracle plan; runs static nodes and real relocations",
    )
    parser.add_argument(
        "--placement-policy",
        choices=("static", "reactive", "proactive"),
        default="reactive",
    )
    parser.add_argument(
        "--movement-pricing",
        choices=("free", "demand-weighted"),
        default="demand-weighted",
        help="Cutover pricing for the reactive and proactive node policies",
    )
    parser.add_argument(
        "--relocation-mode",
        choices=("precopy", "release-then-assign", "release-then-assign-eager"),
        default="precopy",
    )
    parser.add_argument("--forecast-amplitude-noise", type=float, default=0)
    parser.add_argument("--forecast-phase-noise", type=float, default=0)
    parser.add_argument("--forecast-error-seed", type=int, default=1)
    parser.add_argument(
        "--policy-run",
        action="store_true",
        help="Prepare, finish, and audit a Stage 3/4 policy run",
    )
    parser.add_argument(
        "--policy-plan", type=Path, help="Run several policy scenarios in one topology"
    )
    args = parser.parse_args()
    if bool(args.setup_scenario) != bool(args.relocate_to) or (
        args.setup_scenario and not args.trace_seed
    ):
        parser.error(
            "Stage 2 requires --setup-scenario, --relocate-to, and --trace-seed together"
        )
    if args.recovery_pause_seconds and (
        args.placement_policy != "static" or args.setup_scenario or args.policy_run
        or args.policy_plan or args.oracle_plan or args.stop_after
    ):
        parser.error("recovery diagnostic requires static placement and no other experiment mode")
    if args.stop_after < 0:
        parser.error("--stop-after must be nonnegative")
    if args.policy_run and (args.setup_scenario or args.oracle_plan or args.stop_after):
        parser.error(
            "--policy-run cannot be combined with Stage 2, oracle, or --stop-after"
        )
    if args.policy_plan and not args.policy_run:
        parser.error("--policy-plan requires --policy-run")
    if args.oracle_plan and (
        args.placement_policy != "static" or args.setup_scenario or args.stop_after
    ):
        parser.error(
            "--oracle-plan requires static placement, no Stage 2 setup or --stop-after"
        )
    start = datetime.fromisoformat(args.start_at)
    if (
        start.tzinfo is None
        or start.utcoffset().total_seconds() != 0
        or start <= datetime.now(UTC)
    ):
        parser.error("--start-at must be a future UTC instant")
    run(args)


if __name__ == "__main__":
    main()
