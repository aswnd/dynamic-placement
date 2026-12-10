from copy import deepcopy

from linearizability_check import check_history


def operation(method, sequence, start, end, digest=None):
    digest = digest or f"{sequence:064x}"
    return {"method": method, "request_id": f"{method}-{start}", "status": "OK",
            "start_ns": start, "end_ns": end, "state_sequence": sequence,
            "state_digest": digest, "operation_sequence": sequence if method == "write" else None,
            "previous_digest": f"{sequence - 1:064x}" if method == "write" else "",
            "operation_digest": digest if method == "write" else ""}


def history():
    return [operation("read", 3, 1, 2), operation("write", 4, 3, 10),
            operation("read", 3, 4, 5), operation("read", 4, 6, 9),
            operation("read", 4, 11, 12)]


def test_overlapping_reads_can_see_either_side_of_write():
    assert check_history(history()) == ([], [])


def test_completed_write_before_read_rejects_old_head():
    rows = history()
    rows[2]["start_ns"], rows[2]["end_ns"] = 11, 12
    assert check_history(rows)[0]


def test_read_completed_before_write_started_cannot_see_new_head():
    rows = history()
    rows[3]["start_ns"], rows[3]["end_ns"] = 1, 2
    assert check_history(rows)[0]


def test_divergent_read_digest_fails_even_at_same_sequence():
    rows = history()
    rows[3]["state_digest"] = "f" * 64
    assert any("divergent" in error for error in check_history(rows)[0])


def test_missing_or_ambiguous_write_is_inconclusive():
    rows = history()
    rows[1]["status"] = "DEADLINE_EXCEEDED"
    assert check_history(rows)[1]
    rows = deepcopy(history())
    rows.pop(1)
    assert check_history(rows)[1]


def test_broken_chain_and_duplicate_sequence_fail():
    rows = history()
    rows[1]["previous_digest"] = "f" * 64
    assert any("predecessor" in error for error in check_history(rows)[0])
    rows = history()
    rows.insert(2, operation("write", 4, 4, 9))
    assert any("two writes" in error for error in check_history(rows)[0])
