#!/usr/bin/env python3
import os
import shlex
import time

from common import ASH, ASH_LOADGEN, FSN, FSN_LOADGEN, SIN, SIN_LOADGEN, remote

image_tag = os.environ.get("IMAGE_TAG")
registry = os.environ.get("REGISTRY", "").rstrip("/")
if not image_tag or not registry:
    raise SystemExit("Usage: REGISTRY=ghcr.io/<owner> IMAGE_TAG=<deployed-tag> smoke_test.py")

object_id = os.environ.get("OBJECT_ID", str(int(time.time())))
loadgen_image = f"{registry}/master-thesis-loadgen:{image_tag}"


def invoke(host: str, target: str, method: str) -> tuple[str, str]:
    code = (
        "import grpc,node_pb2,node_pb2_grpc,time; "
        "t=time.monotonic(); "
        f"s=node_pb2_grpc.NodeServiceStub(grpc.insecure_channel({target!r})); "
        "r=s.Invoke(node_pb2.InvokeRequest("
        f"object_kind='counter',object_id={int(object_id)},method={method!r},placement_hint_cluster_id='eu'"
        "),timeout=30); "
        "print(f'{r.payload.decode()} {(time.monotonic()-t)*1000:.1f}')"
    )
    command = f"docker run --rm --entrypoint python {shlex.quote(loadgen_image)} -c {shlex.quote(code)}"
    return tuple(remote(host, command, capture=True).split())  # type: ignore[return-value]


fsn_value, fsn_ms = invoke(FSN_LOADGEN, f"{FSN}:9090", "increment")
ash_value, ash_ms = invoke(ASH_LOADGEN, f"{ASH}:9090", "increment")
sin_value, sin_ms = invoke(SIN_LOADGEN, f"{SIN}:9090", "get")
if (fsn_value, ash_value, sin_value) != ("1", "2", "2"):
    raise SystemExit(f"FAIL: expected state sequence 1,2,2; got {fsn_value},{ash_value},{sin_value}")

print(
    f"PASS object={object_id} fsn_increment={fsn_ms}ms ash_increment={ash_ms}ms "
    f"sin_read={sin_ms}ms state=2"
)
