import json
import subprocess
import time
from datetime import datetime, timezone
import yaml


def now():
    return datetime.now(timezone.utc).isoformat()


# Deliberately uses native synchronous grpcio, without Locust/gevent. Each
# endpoint runs in its own process so a blocked endpoint cannot block the other.
PROBE = '''import grpc,json,time,uuid
from datetime import datetime,timezone
import node_pb2,node_pb2_grpc
channel=grpc.insecure_channel(TARGET)
stub=node_pb2_grpc.NodeServiceStub(channel)
end=time.monotonic()+DURATION
while time.monotonic()<end:
 rid=uuid.uuid4().bytes
 started=datetime.now(timezone.utc).isoformat()
 begin=time.monotonic()
 status="OK"
 try:
  response=stub.Invoke(node_pb2.InvokeRequest(object_kind="benchmark",object_id=OBJECT_ID,method="read",request_id=rid),timeout=2,metadata=(("x-request-id",rid.hex()),))
 except grpc.RpcError as error: status=error.code().name
 print(json.dumps(dict(event="native_probe",target=TARGET,request_id=rid.hex(),started=started,completed=datetime.now(timezone.utc).isoformat(),duration_s=time.monotonic()-begin,status=status)),flush=True)
 time.sleep(.5)
'''


def run(args, ips, data):
    start = datetime.fromisoformat(args.start_at).timestamp()
    time.sleep(max(0, start + 20 - time.time()))
    definition = yaml.safe_load(args.scenario.read_text())
    object_id = definition['workloads'][0]['object']['id'] + args.object_id_offset
    # Prove the intended source has executed this object before injecting.
    records = []
    for line in (data / 'node-fsn/service.log').read_text().splitlines():
        try:
            records.append(json.loads(line))
        except json.JSONDecodeError:
            continue  # The running logger may be appending its final line.
    if not any(r.get('event') == 'object_execution' and r.get('phase') == 'end' and r.get('outcome') == 'ok' and r.get('object_id') == object_id and r.get('object_epoch') == 1 for r in records):
        raise RuntimeError('EU source execution not proved; refusing pause')
    processes = []
    streams = []
    fault = dict(object_id=object_id, requested_pause_seconds=args.recovery_pause_seconds)
    try:
        for kind in ('gateway', 'node'):
            target = ips[f'{kind}-ash'] + ':9090'
            code = PROBE.replace('TARGET', repr(target)).replace('DURATION', str(args.recovery_pause_seconds + 25)).replace('OBJECT_ID', str(object_id))
            stream = (data / f'native-{kind}.jsonl').open('w'); streams.append(stream)
            processes.append(subprocess.Popen(['docker', 'exec', 'mn.loadgen-ash', 'python', '-c', code], stdout=stream, stderr=subprocess.STDOUT))
        fault['pause_command_start'] = now()
        subprocess.run(['docker', 'pause', 'mn.node-fsn'], check=True)
        fault['pause_confirmed'] = now()
        (data / 'fault.json').write_text(json.dumps(fault, indent=2))
        time.sleep(args.recovery_pause_seconds)
    finally:
        fault['unpause_command_start'] = now()
        subprocess.run(['docker', 'unpause', 'mn.node-fsn'], check=True)
        fault['unpause_confirmed'] = now()
        (data / 'fault.json').write_text(json.dumps(fault, indent=2))
    for process in processes:
        if process.wait(timeout=45):
            raise RuntimeError('native probe failed')
    for stream in streams: stream.close()
    # Wait for finalized CSVs, not a fixed delay that could discard buffering.
    deadline = time.monotonic() + 160
    while time.monotonic() < deadline:
        if all((data / 'results' / definition['name'] / region / args.run_id / 'metadata.json').exists() for region in ('eu', 'us', 'ap')):
            return
        time.sleep(1)
    raise RuntimeError('load generators did not finalize')
