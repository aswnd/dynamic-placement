#!/usr/bin/env python3
import os

from common import FSN, SYSTEM_HOSTS, initialize_garage, remote, show_stack, wait_for_replicas

if os.environ.get("CONFIRM_CLEANUP") != "DELETE_ALL_STATE":
    raise SystemExit(
        "This deletes all etcd, PostgreSQL, and Garage state on every system VM.\n"
        "Run with CONFIRM_CLEANUP=DELETE_ALL_STATE to continue."
    )

stack_names = remote(FSN, "docker stack ls --format '{{.Name}}'", capture=True).splitlines()
if "prototype" not in stack_names:
    raise SystemExit("The prototype stack is not deployed.")

print("Stopping application and stateful services...")
remote(
    FSN,
    "docker service scale "
    "prototype_node-fsn=0 prototype_node-ash=0 prototype_node-sin=0 "
    "prototype_etcd-fsn=0 prototype_etcd-ash=0 prototype_etcd-sin=0 "
    "prototype_postgres-fsn=0 prototype_postgres-ash=0 prototype_postgres-sin=0 "
    "prototype_garage-fsn=0 prototype_garage-ash=0 prototype_garage-sin=0 >/dev/null",
)
if not wait_for_replicas(12, zero=True):
    show_stack()
    raise SystemExit("Timed out waiting for application and stateful services to stop.")

print("Deleting etcd, PostgreSQL, and Garage data...")
for host in SYSTEM_HOSTS:
    remote(
        host,
        "rm -rf /opt/prototype/data/etcd /opt/prototype/data/postgres /opt/prototype/data/garage && "
        "mkdir -p /opt/prototype/data/etcd /opt/prototype/data/postgres "
        "/opt/prototype/data/garage/meta /opt/prototype/data/garage/data",
    )

print("Starting fresh storage services...")
remote(
    FSN,
    "docker service scale "
    "prototype_etcd-fsn=1 prototype_etcd-ash=1 prototype_etcd-sin=1 "
    "prototype_postgres-fsn=1 prototype_postgres-ash=1 prototype_postgres-sin=1 "
    "prototype_garage-fsn=1 prototype_garage-ash=1 prototype_garage-sin=1 >/dev/null",
)
if not wait_for_replicas(13):
    show_stack(tasks=True)
    raise SystemExit("Timed out waiting for storage services to become ready.")

print("Initializing the fresh Garage cluster...")
initialize_garage()

print("Restarting application nodes...")
remote(FSN, "docker service scale prototype_node-fsn=1 prototype_node-ash=1 prototype_node-sin=1 >/dev/null")
if not wait_for_replicas(16):
    show_stack(tasks=True)
    raise SystemExit("Timed out waiting for all 16 Swarm services to become ready.")
show_stack()
print("All etcd, PostgreSQL, and Garage state has been deleted and reinitialized.")
