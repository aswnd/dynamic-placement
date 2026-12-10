import json

import pytest

from benchmark import (
    configure_payload,
    operation_id,
    validate_configuration_response,
    validate_read_response,
    validate_write_response,
    write_payload,
)


def test_benchmark_payloads_are_deterministic_and_sized() -> None:
    identifier = operation_id(b"run:region:workload", 7)
    assert identifier == operation_id(b"run:region:workload", 7)
    assert identifier != operation_id(b"run:region:workload", 8)

    payload = write_payload(identifier, 4096)
    assert len(payload) == 1 + 16 + 4096
    assert payload == write_payload(identifier, 4096)
    assert len(set(payload[17:])) > 1
    assert json.loads(configure_payload(1024)) == {"version": 2, "initial_state_bytes": 1024}


def test_benchmark_responses_are_validated() -> None:
    identifier = bytes.fromhex("00112233445566778899aabbccddeeff")
    zero = "0" * 64
    validate_configuration_response(
        json.dumps(
            {
                "version": 2,
                "configured": True,
                "initial_state_bytes": 1024,
                "operation_count": 0,
                "operation_digest": zero,
            }
        ).encode(),
        1024,
    )
    evidence = validate_write_response(
        json.dumps(
            {
                "version": 2,
                "operation_id": identifier.hex(),
                "applied": True,
                "operation_count": 1,
                "operation_digest": "1" * 64,
                "operation_sequence": 1,
                "previous_operation_digest": zero,
                "operation_result_digest": "1" * 64,
            }
        ).encode(),
        identifier,
    )
    assert evidence.state_sequence == 1
    assert validate_read_response(
        json.dumps({"version": 2, "operation_count": 1, "operation_digest": "1" * 64}).encode()
    ).state_digest == "1" * 64
    with pytest.raises(ValueError, match="already present"):
        validate_write_response(
            json.dumps(
                {
                    "version": 2,
                    "operation_id": identifier.hex(),
                    "applied": False,
                    "operation_count": 1,
                    "operation_digest": "1" * 64,
                }
            ).encode(),
            identifier,
        )
