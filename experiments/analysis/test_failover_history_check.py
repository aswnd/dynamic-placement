from failover_history_check import check_failover


def row(method, sequence, start, phase, status="OK"):
    return {"method": method, "state_sequence": sequence, "state_digest": f"{sequence:064x}",
            "operation_sequence": sequence if method == "write" else None,
            "operation_digest": f"{sequence:064x}" if method == "write" else "",
            "previous_digest": f"{sequence - 1:064x}" if method == "write" else "",
            "request_id": str(start), "phase": phase, "status": status,
            "start_ns": start, "end_ns": start + 1}


def fixture():
    history = [row("read", 1, 1, "before"), row("write", 2, 3, "before"),
               row("read", 2, 5, "before"), row("read", 2, 6, "during"),
               row("read", 2, 7, "during", "UNAVAILABLE"), row("read", 2, 8, "during"),
               row("write", 3, 9, "after"), row("read", 3, 11, "after")]
    logs = [{"event": "object_execution", "phase": "start", "object_id": 42,
             "request_id": r["request_id"], "serving_runtime_id": "RT-EU-1" if r["phase"] == "before"
             or r["request_id"] == "6" else "RT-EU-2"} for r in history if r["status"] == "OK"]
    logs += [{"event": "failure_detected", "object_id": 42, "failed_runtime_id": "RT-EU-1"},
             {"event": "placement_reassigned", "object_id": 42,
              "source_runtime_id": "RT-EU-1", "target_runtime_id": "RT-EU-2"},
             {"event": "activation_ready", "object_id": 42, "startup_mode": "recovery",
              "outcome": "ok", "target_runtime_id": "RT-EU-2"}]
    audit = {"passed": True, "writes": {"ambiguous_present_non_successful_count": 0,
                                        "absent_non_successful_count": 0}}
    return history, logs, audit


def test_rejected_unexecuted_read_and_owner_transition():
    assert check_failover(*fixture(), 42) == ([], [])


def test_stale_read_after_failover_write_is_violation():
    history, logs, audit = fixture()
    history[-1]["state_sequence"] = 2
    history[-1]["state_digest"] = f"{2:064x}"
    assert check_failover(history, logs, audit, 42)[0]


def test_timeout_is_inconclusive_even_with_no_execution():
    history, logs, audit = fixture()
    history[4]["status"] = "DEADLINE_EXCEEDED"
    assert any("ambiguous outcome" in message for message in check_failover(history, logs, audit, 42)[1])


def test_rejected_write_requires_audit_absence_and_no_execution():
    history, logs, audit = fixture()
    history[4] = row("write", 3, 7, "during", "UNAVAILABLE")
    assert check_failover(history, logs, audit, 42)[1]
    audit["writes"]["absent_non_successful_count"] = 1
    assert check_failover(history, logs, audit, 42) == ([], [])
    logs.append({"event": "object_execution", "phase": "start", "object_id": 42,
                 "request_id": "7", "serving_runtime_id": "RT-EU-1"})
    assert check_failover(history, logs, audit, 42)[1]


def test_missing_recovery_evidence_is_inconclusive():
    history, logs, audit = fixture()
    logs = [r for r in logs if r["event"] != "placement_reassigned"]
    assert any("placement_reassigned" in message for message in check_failover(history, logs, audit, 42)[1])


def test_requires_service_from_both_owners_during_window():
    history, logs, audit = fixture()
    logs = [r for r in logs if r.get("request_id") != "6"]
    assert any("failover window" in message for message in check_failover(history, logs, audit, 42)[1])
