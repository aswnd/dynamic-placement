#!/usr/bin/env python3
from __future__ import annotations

import argparse, base64, csv, json, os, shlex, shutil, subprocess, sys
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

ROOT = Path(__file__).resolve().parents[2]
sys.path[:0] = [str(ROOT / "deploy/hetzner"), str(ROOT / "experiments"), str(ROOT / "experiments/analysis")]
from common import ASH, ASH_LOADGEN, FSN, FSN_LOADGEN, SIN, SIN_LOADGEN, SSH_OPTIONS, read_config, remote, show_stack, validate_config, wait_for_replicas, write_config_and_deploy
from helpers import write_json
from clock_bounds import tracking_bound
from performance import combine_intervals, summarize, summarize_resources, write_latency_breakdown
from run_helpers import copy_remote_directory, require_safe_name, start_ssh, upload_file, wait_processes

REGIONS = {"eu": (FSN_LOADGEN, FSN), "us": (ASH_LOADGEN, ASH), "ap": (SIN_LOADGEN, SIN)}
SYSTEMS = {"fsn": FSN, "ash": ASH, "sin": SIN}
PLATEAUS = (10, 25, 50, 75, 100, 150, 200, 300, 450, 600)

class Inconclusive(RuntimeError): pass
class CorrectnessFailure(RuntimeError): pass

def _is_sustainable(steady: dict[str, Any]) -> bool:
    scheduling_delay = steady["scheduling_delay_p95_ms"]
    return (
        steady["dropped"] == 0
        and scheduling_delay is not None
        and scheduling_delay < 10
        and steady["achieved_rps"] >= steady["offered_rps"] * .99
        and steady["offered_over_250_ms_fraction"] is not None
        and steady["offered_over_250_ms_fraction"] < .01
    )

@dataclass(frozen=True)
class Spec:
    run: str; description: str; objects: tuple[tuple[int, str, str, float], ...]
    write_fraction: float = .5; mutation_size: int = 4096; capacity: bool = False
    capacity_plateaus: tuple[int, ...] = PLATEAUS
    start_delay_seconds: int = 180
    # object tuple: base ID, placement, ingress, per-object RPS

def scenario(spec: Spec) -> dict[str, Any]:
    duration = len(spec.capacity_plateaus) * 90 if spec.capacity else 600
    by_object: dict[int, dict[str, Any]] = {}
    for oid, placement, ingress, rate in spec.objects:
        workload = by_object.get(oid)
        if workload is None:
            workload = {"name": f"benchmark-{oid}", "object": {"kind": "benchmark", "id": oid, "placement_hint": placement},
                "methods": {"read": 1-spec.write_fraction, "write": spec.write_fraction},
                "initial_state_size": 16777216, "mutation_size": spec.mutation_size,
                "regions": {region: [{"at": "0s", "rps": 0}] for region in REGIONS}}
            by_object[oid] = workload
        elif workload["object"]["placement_hint"] != placement:
            raise ValueError(f"object {oid} has conflicting placement hints")
        for region in REGIONS:
            if spec.capacity and region == ingress:
                workload["regions"][region] = [{"at": f"{i * 90}s", "rps": value} for i, value in enumerate(spec.capacity_plateaus)]
            elif region == ingress:
                workload["regions"][region] = [{"at": "0s", "rps": rate}]
    return {"version": 1, "name": spec.run.lower().replace("-", "_"), "description": spec.description,
            "duration": f"{duration}s", "workloads": list(by_object.values())}

def parser(spec: Spec) -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(description=f"Execute {spec.run}: {spec.description}")
    p.add_argument("--run-id"); p.add_argument("--object-id-offset", type=int)
    p.add_argument("--start-delay-seconds", type=int, default=spec.start_delay_seconds)
    p.add_argument("--results-root", type=Path, default=ROOT / "results/stage1" / spec.run)
    p.add_argument("--network-baseline", type=Path, default=_latest_baseline())
    return p

def _latest_baseline():
    organized = ROOT / "results/network/wan"
    if all((organized / name).is_file() for name in ("collection.json", "metadata.json", "samples.csv", "summary.csv")):
        return organized
    return None

def _utc(d): return d.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
def _write(path, value): path.write_text(json.dumps(value, indent=2, sort_keys=True)+"\n", encoding="utf-8")
def _image(config):
    marker = "/master-thesis-node:"
    if marker not in config.get("NODE_IMAGE", ""): raise RuntimeError("cannot infer load-generator image")
    return config["NODE_IMAGE"].replace(marker, "/master-thesis-loadgen:", 1)

def _clock():
    data, maximum = {}, 0.0
    hosts = {**{f"system-{k}": v for k,v in SYSTEMS.items()}, **{f"loadgen-{k}": v[0] for k,v in REGIONS.items()}}
    for name, host in hosts.items():
        out = remote(host, "chronyc tracking", capture=True)
        try:
            bound = tracking_bound(out)["error_bound_ms"]
        except ValueError as error:
            raise Inconclusive(f"cannot bound clock error on {name}: {error}") from error
        maximum=max(maximum,bound); data[name]={"host":host,"error_bound_ms":bound,"tracking":out}
    return data, maximum

def _generator(image, encoded, name, region, target, run_id, offset, start):
    destination=f"/root/results/{name}/{region}/{run_id}"
    return " ".join(["set -eu;",f"test ! -e {shlex.quote(destination)}; mkdir -p /root/results; docker run --rm --network host",
        f"--name {shlex.quote(run_id+'-'+region)} -v /root/results:/results",shlex.quote(image),"--headless -u 1 -r 1",
        "--scenario-yaml-base64",shlex.quote(encoded),"--load-region",region,"--object-id-offset",str(offset),
        "--target",shlex.quote(target+":9090"),"--results-dir /results --run-id",shlex.quote(run_id),"--start-at",shlex.quote(start),
        "--max-in-flight 1000 --rpc-timeout 30s"])

def _audit(run_dir, samples, image, objects, offset):
    reports=[]; remote_dir=f"/root/s1-audit/{run_dir.name}"
    remote(FSN_LOADGEN, f"rm -rf {shlex.quote(remote_dir)}; mkdir -p {shlex.quote(remote_dir)}")
    try:
        for path in samples:
            region=path.parent.name; remote(FSN_LOADGEN,f"mkdir -p {remote_dir}/{region}")
            for filename in ("samples.csv","metadata.json"):
                upload_file(FSN_LOADGEN,path.with_name(filename),f"{remote_dir}/{region}/{filename}",os.environ.get("SSH","ssh"),SSH_OPTIONS)
        args=" ".join(shlex.quote(f"/audit/{p.parent.name}/samples.csv") for p in samples)
        for oid, placement in dict.fromkeys((item[0], item[1]) for item in objects):
            output=f"{remote_dir}/audit-{oid}.json"
            status=f"{remote_dir}/audit-{oid}.status"
            command=(f"docker run --rm --network host --entrypoint python -v {remote_dir}:/audit {shlex.quote(image)} /app/benchmark_audit.py "
                     f"--target {FSN}:9090 --object-id {oid+offset} --placement-hint {placement} --samples {args} "
                     f"--output /audit/audit-{oid}.json >{remote_dir}/audit-{oid}.stdout 2>&1; "
                     f"echo $? >{status}; true")
            remote(FSN_LOADGEN, command); report=json.loads(remote(FSN_LOADGEN,f"cat {output}",capture=True))
            audit_status=int(remote(FSN_LOADGEN,f"cat {status}",capture=True))
            if audit_status or not report.get("passed"): raise CorrectnessFailure(f"audit failed for object {oid+offset}")
            reports.append(report)
    finally: remote(FSN_LOADGEN,f"rm -rf {shlex.quote(remote_dir)}")
    _write(run_dir/"audit.json", {"passed":True,"objects":reports})

def _validate_sample_counts(spec: Spec, samples: list[Path]) -> None:
    duration = len(spec.capacity_plateaus) * 90 if spec.capacity else 600
    expected = {region: 0 for region in REGIONS}
    if spec.capacity:
        ingress = spec.objects[0][2]
        expected[ingress] = sum(rate * 90 for rate in spec.capacity_plateaus)
    else:
        for _, _, ingress, rate in spec.objects:
            expected[ingress] += rate * duration
    for path in samples:
        for required in (path, path.with_name("intervals.csv"), path.with_name("metadata.json")):
            if not required.is_file():
                raise Inconclusive(f"load-generator artifact is missing: {required}")
        with path.open(encoding="utf-8", newline="") as handle:
            observed = sum(1 for _ in csv.DictReader(handle))
        region = path.parent.name
        if observed != round(expected[region]):
            raise Inconclusive(
                f"{region} generator recorded {observed} of {round(expected[region])} offered requests"
            )

def _analyse(spec, run_dir, samples, logs, skew, start_at):
    intervals=[p.with_name("intervals.csv") for p in samples]; combine_intervals(intervals,run_dir/"timeseries.csv")
    rates=sorted(run_dir.glob("resources/*/container-rates.csv"))
    if spec.capacity:
        plateaus=[]
        for i, offered in enumerate(spec.capacity_plateaus):
            start=i*90+30; result=summarize(
                samples, logs, start, (i+1)*90, skew, require_breakdown=True,
            )
            steady=result["steady_window"]
            sustainable = _is_sustainable(steady)
            plateaus.append({"offered_rps":offered,"sustainable":sustainable,"performance":result,
                             "resources":summarize_resources(rates,start_at,start,(i+1)*90)})
        highest=max((p["offered_rps"] for p in plateaus if p["sustainable"]),default=None)
        maximum = spec.capacity_plateaus[-1]
        write_json(run_dir/"capacity.json",{"plateaus":plateaus,"highest_sustainable_rps":highest,
            "reported_capacity":f">={maximum} requests/s" if highest==maximum else highest})
    else:
        result=summarize(samples,logs,60,600,skew,require_breakdown=True); write_json(run_dir/"performance.json",result)
        write_json(run_dir/"resources.json",summarize_resources(rates,start_at,60,600))
        saturated = bool(result["whole_run_outcomes"]["dropped"])
        if spec.run in {"S1-12", "S1-13", "S1-14", "S1-15"}:
            per_object = {}
            for oid in dict.fromkeys(item[0] for item in spec.objects):
                filtered = []
                for source in samples:
                    destination = run_dir/"per-object"/str(oid)/source.parent.name/"samples.csv"
                    destination.parent.mkdir(parents=True, exist_ok=True)
                    with source.open(encoding="utf-8", newline="") as inp, destination.open("w", encoding="utf-8", newline="") as out:
                        reader=csv.DictReader(inp); writer=csv.DictWriter(out,fieldnames=reader.fieldnames); writer.writeheader()
                        writer.writerows(row for row in reader if int(row["object_id"]) == oid + int(json.loads((run_dir/"manifest.json").read_text())["object_id_offset"]))
                    shutil.copy2(source.with_name("metadata.json"),destination.with_name("metadata.json")); filtered.append(destination)
                per_object[str(oid)] = summarize(
                    filtered, logs, 60, 600, skew, require_breakdown=True,
                )
            write_json(run_dir/"per-object.json",per_object)
    write_latency_breakdown(
        run_dir/"latency-breakdown.csv", samples, logs, 0,
        len(spec.capacity_plateaus) * 90 if spec.capacity else 600,
        skew, require_breakdown=True,
    )
    inv=subprocess.run([sys.executable,str(ROOT/"experiments/analysis/invariant_check.py"),*map(str,logs),"--samples",*map(str,samples),"--clock-skew-ms",str(skew)],text=True,stdout=subprocess.PIPE,stderr=subprocess.STDOUT)
    (run_dir/"invariant.txt").write_text(inv.stdout,encoding="utf-8")
    if inv.returncode == 1: raise CorrectnessFailure("single-active invariant failed")
    if inv.returncode: raise Inconclusive(f"invariant checker exited {inv.returncode}")
    if not spec.capacity and saturated:
        raise Inconclusive("generator saturated in a non-capacity run")

def run(spec: Spec, argv: list[str] | None = None) -> int:
    p=parser(spec); args=p.parse_args(argv)
    if args.object_id_offset is not None and args.object_id_offset<0: p.error("--object-id-offset must be non-negative")
    if args.start_delay_seconds<60: p.error("--start-delay-seconds must be at least 60")
    now=datetime.now(timezone.utc); stamp=now.strftime("%Y%m%dT%H%M%SZ")
    run_id=require_safe_name(args.run_id or f"{spec.run}-{stamp}","run ID"); offset=args.object_id_offset if args.object_id_offset is not None else int(now.strftime("%Y%m%d%H%M%S"))*100
    run_dir=args.results_root.expanduser().resolve()/run_id; run_dir.mkdir(parents=True,exist_ok=False)
    definition=scenario(spec); import yaml
    text=yaml.safe_dump(definition,sort_keys=False); (run_dir/"scenario.yaml").write_text(text,encoding="utf-8")
    manifest={"schema_version":1,"run":spec.run,"run_id":run_id,"implementation_cohort":"after-placement-cache-updates","status":"running","orchestrator_started_at":_utc(now),"environment":"hetzner","placement_policy":"static","fault":None,"object_id_offset":offset,"effective_object_ids":[oid+offset for oid in dict.fromkeys(o[0] for o in spec.objects)],"scientific_spec":definition,"generator":{"users":1,"max_in_flight":1000,"rpc_timeout_seconds":30},"command":[str(Path(sys.argv[0]).resolve()),*sys.argv[1:]]}
    mp=run_dir/"manifest.json"; _write(mp,manifest)
    try:
        config=read_config()
        if not config: raise RuntimeError("no Hetzner deployment exists")
        image=_image(config); name=definition["name"]
        for region,(host,_) in REGIONS.items(): remote(host,f"test ! -e /root/results/{name}/{region}/{run_id}")
        for physical,host in SYSTEMS.items(): remote(host,f"test ! -e /root/results/system/{run_id}/{physical}/resources; python3 -c 'import docker'; command -v iostat >/dev/null")
        start=datetime.now(timezone.utc)+timedelta(seconds=args.start_delay_seconds); start_at=_utc(start); encoded=base64.b64encode(text.encode()).decode()
        config.update({"START_AT":start_at,"SCENARIO_YAML_BASE64":encoded,"OBJECT_ID_OFFSET":str(offset),"PLACEMENT_POLICY":"static"}); validate_config(config); write_config_and_deploy(config)
        if not wait_for_replicas(16): show_stack(tasks=True); raise RuntimeError("Swarm failed to converge")
        clocks,skew=_clock(); manifest.update({"start_at":start_at,"clock_measurements":clocks,"clock_error_bound_ms":skew})
        if args.network_baseline:
            baseline=args.network_baseline.expanduser().resolve()
            if not baseline.is_dir(): raise RuntimeError(f"network baseline does not exist: {baseline}")
            shutil.copytree(baseline,run_dir/"network-baseline"); manifest["network_baseline"]="network-baseline"
        _write(mp,manifest)
        if (start-datetime.now(timezone.utc)).total_seconds()<60: raise RuntimeError("less than 60 seconds remain before start")
        duration=len(spec.capacity_plateaus) * 90 if spec.capacity else 600; collection=max(1,int((start-datetime.now(timezone.utc)).total_seconds()))+duration+45; processes={}; collector=ROOT/"deploy/hetzner/resource_metrics.py"
        for physical,host in SYSTEMS.items():
            r=f"/root/results/system/{run_id}/{physical}/resources"; remote(host,f"test ! -e {r}; mkdir -p /opt/prototype/experiment-tools")
            upload_file(host,collector,"/opt/prototype/experiment-tools/resource_metrics.py",os.environ.get("SSH","ssh"),SSH_OPTIONS)
            processes[f"metrics-{physical}"]=start_ssh(host,f"python3 /opt/prototype/experiment-tools/resource_metrics.py collect --region {physical} --duration {collection} --output-dir {r}",run_dir/"orchestrator-logs"/f"metrics-{physical}.log",os.environ.get("SSH","ssh"),SSH_OPTIONS)
        for region,(host,target) in REGIONS.items(): processes[f"loadgen-{region}"]=start_ssh(host,_generator(image,encoded,name,region,target,run_id,offset,start_at),run_dir/"orchestrator-logs"/f"loadgen-{region}.log",os.environ.get("SSH","ssh"),SSH_OPTIONS)
        loadgen_processes = {f"loadgen-{region}" for region in REGIONS}
        statuses = wait_processes(processes, loadgen_processes)
        manifest["process_exit_statuses"] = statuses; _write(mp,manifest)
        for region,(host,_) in REGIONS.items(): copy_remote_directory(host,f"/root/results/{name}/{region}/{run_id}",run_dir/"loadgen"/region,os.environ.get("SSH","ssh"),SSH_OPTIONS)
        for physical,host in SYSTEMS.items():
            dest=run_dir/"resources"/physical; copy_remote_directory(host,f"/root/results/system/{run_id}/{physical}/resources",dest,os.environ.get("SSH","ssh"),SSH_OPTIONS)
            subprocess.run([sys.executable,str(collector),"rates",str(dest/"container-stats.jsonl"),"--output",str(dest/"container-rates.csv")],check=True)
        samples=[run_dir/"loadgen"/r/"samples.csv" for r in REGIONS]
        _validate_sample_counts(spec,samples); _audit(run_dir,samples,image,spec.objects,offset)
        logdir=run_dir/"node-logs"; logdir.mkdir(); logs=[]
        for service in ("node-fsn","node-ash","node-sin"):
            path=logdir/f"{service}.jsonl"; path.write_text(remote(FSN,f"docker service logs --raw --timestamps --since {manifest['orchestrator_started_at']} prototype_{service}",capture=True)+"\n"); logs.append(path)
        _analyse(spec,run_dir,samples,logs,skew,start_at); manifest.update({"status":"complete","completed_at":_utc(datetime.now(timezone.utc)),"artifacts":{"audit":"audit.json","invariant":"invariant.txt","analysis":"capacity.json" if spec.capacity else "performance.json","timeseries":"timeseries.csv","latency_breakdown":"latency-breakdown.csv"}}); _write(mp,manifest); return 0
    except CorrectnessFailure as error:
        manifest.update({"status":"failed","completed_at":_utc(datetime.now(timezone.utc)),"error":str(error)}); _write(mp,manifest); return 1
    except Exception as error:
        manifest.update({"status":"inconclusive","completed_at":_utc(datetime.now(timezone.utc)),"error":str(error)}); _write(mp,manifest); return 2
