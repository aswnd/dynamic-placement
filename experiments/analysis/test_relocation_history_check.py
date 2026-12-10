from relocation_history_check import check_relocation


def row(method, sequence, start, end, phase, status="OK"):
    return {"method": method, "state_sequence": sequence, "state_digest": f"{sequence:064x}",
            "operation_sequence": sequence if method == "write" else None,
            "operation_digest": f"{sequence:064x}" if method == "write" else "",
            "previous_digest": f"{sequence - 1:064x}" if method == "write" else "",
            "request_id": str(start), "operation_id": str(start) if method == "write" else "",
            "phase": phase, "status": status, "start_ns": start, "end_ns": end}


def fixtures():
    history = [row("read", 1, 1, 2, "before"), row("write", 2, 3, 4, "before"),
               row("read", 2, 5, 6, "during"), row("read", 2, 7, 8, "during"),
               row("read", 2, 8, 9, "during", "ABORTED"),
               row("write", 3, 9, 10, "after"), row("read", 3, 11, 12, "after")]
    logs = [{"event": "object_execution", "phase": "start", "request_id": item["request_id"],
             "serving_cluster_id": "eu" if item["phase"] == "before" or item["request_id"] == "5" else "us"}
            for item in history if item["status"] == "OK"]
    logs.append({"event": "relocation_stage", "stage": "total", "phase": "end", "outcome": "ok"})
    audit = {"passed": True, "writes": {"ambiguous_present_non_successful_count": 0,
                                        "absent_non_successful_count": 0}}
    return history, logs, audit


def test_rejected_read_without_execution_does_not_break_closed_history():
    assert check_relocation(*fixtures()) == ([], [])


def test_rejected_write_must_be_proven_absent_and_unexecuted():
    history, logs, audit = fixtures()
    history[4] = row("write", 3, 8, 9, "during", "ABORTED")
    assert check_relocation(history, logs, audit)[1]
    audit["writes"]["absent_non_successful_count"] = 1
    assert check_relocation(history, logs, audit) == ([], [])
    logs.append({"event": "object_execution", "phase": "start", "request_id": "8"})
    assert check_relocation(history, logs, audit)[1]


def test_old_read_after_new_owner_write_fails_even_across_cutover():
    history, logs, audit = fixtures()
    history[-1]["state_sequence"] = 2
    history[-1]["state_digest"] = f"{2:064x}"
    assert check_relocation(history, logs, audit)[0]


def test_both_serving_owners_and_completed_handover_required():
    history, logs, audit = fixtures()
    logs = [event for event in logs if event.get("event") != "relocation_stage"]
    assert check_relocation(history, logs, audit)[1]
    logs[-1]["serving_cluster_id"] = "eu"
    assert check_relocation(history, logs, audit)[0]


def test_no_target_service_in_active_window_is_inconclusive():
    history, logs, audit = fixtures()
    next(event for event in logs if event.get("request_id") == "7")["serving_cluster_id"] = "eu"
    assert any("handover window" in issue for issue in check_relocation(history, logs, audit)[1])


def test_ambiguous_write_is_inconclusive_even_when_absent():
    history, logs, audit = fixtures()
    history[4] = row("write", 3, 8, 9, "during", "DEADLINE_EXCEEDED")
    audit["writes"]["absent_non_successful_count"] = 1
    assert any("ambiguous outcome" in issue for issue in check_relocation(history, logs, audit)[1])
