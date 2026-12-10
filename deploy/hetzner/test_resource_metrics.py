import importlib.util
from pathlib import Path


MODULE_PATH = Path(__file__).with_name("resource_metrics.py")
SPEC = importlib.util.spec_from_file_location("resource_metrics", MODULE_PATH)
assert SPEC and SPEC.loader
resource_metrics = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(resource_metrics)


def stats_record(container_id: str, monotonic_ns: int, cpu: int, system_cpu: int) -> dict:
    return {
        "event": "container_stats",
        "collected_at": "2026-09-21T12:00:00Z",
        "collected_monotonic_ns": monotonic_ns,
        "region": "eu",
        "service": "prototype_node-fsn",
        "container_id": container_id,
        "container_name": "node",
        "stats": {
            "cpu_stats": {
                "cpu_usage": {"total_usage": cpu},
                "system_cpu_usage": system_cpu,
                "online_cpus": 4,
            },
            "memory_stats": {"usage": 200, "limit": 1000},
            "networks": {
                "eth0": {"rx_bytes": 1000 + cpu, "tx_bytes": 2000 + cpu},
                "eth1": {"rx_bytes": 500, "tx_bytes": 700},
            },
            "blkio_stats": {
                "io_service_bytes_recursive": [
                    {"op": "read", "value": 3000 + cpu},
                    {"op": "write", "value": 4000 + cpu * 2},
                ]
            },
        },
    }


def test_selects_by_swarm_service_label() -> None:
    labels = {resource_metrics.SERVICE_LABEL: "prototype_node-fsn"}
    assert resource_metrics.selected_service(labels, "prototype_", set()) == "prototype_node-fsn"
    assert resource_metrics.selected_service(labels, "other_", set()) is None
    assert resource_metrics.selected_service(labels, "other_", {"prototype_node-fsn"}) == "prototype_node-fsn"
    assert resource_metrics.selected_service({}, "prototype_", set()) is None


def test_rates_are_derived_from_cumulative_counters() -> None:
    records = [
        stats_record("same-container", 1_000_000_000, 100, 1000),
        stats_record("same-container", 3_000_000_000, 300, 5000),
    ]
    rows = list(resource_metrics.rate_rows(records))
    assert rows[0]["cpu_percent"] is None
    assert rows[1]["interval_seconds"] == 2
    assert rows[1]["cpu_percent"] == 20
    assert rows[1]["network_rx_bytes_per_second"] == 100
    assert rows[1]["network_tx_bytes_per_second"] == 100
    assert rows[1]["block_read_bytes_per_second"] == 100
    assert rows[1]["block_write_bytes_per_second"] == 200
    assert rows[1]["memory_percent"] == 20


def test_restart_starts_a_new_counter_series() -> None:
    records = [
        stats_record("old-container", 1_000_000_000, 100, 1000),
        stats_record("new-container", 2_000_000_000, 10, 2000),
        stats_record("new-container", 3_000_000_000, 20, 3000),
    ]
    rows = list(resource_metrics.rate_rows(records))
    assert rows[1]["cpu_percent"] is None
    assert rows[2]["cpu_percent"] == 4
