from __future__ import annotations

import hashlib
import json
import struct
from dataclasses import dataclass
from typing import Any


VERSION = 2
WRITE_VERSION = 1
OPERATION_ID_BYTES = 16


@dataclass(frozen=True)
class BenchmarkEvidence:
    applied: bool
    state_sequence: int
    state_digest: str
    operation_sequence: int | None
    previous_state_digest: str
    operation_state_digest: str


def configure_payload(initial_state_size: int) -> bytes:
    return json.dumps(
        {"version": VERSION, "initial_state_bytes": initial_state_size},
        separators=(",", ":"),
    ).encode()


def validate_configuration_response(payload: bytes, initial_state_size: int) -> BenchmarkEvidence:
    response = _response(payload)
    if not response.get("configured") or response.get("initial_state_bytes") != initial_state_size:
        raise ValueError("benchmark configuration response does not match the scenario")
    return _evidence(response)


def operation_id(seed: bytes, ordinal: int) -> bytes:
    return hashlib.sha256(seed + struct.pack(">Q", ordinal)).digest()[:OPERATION_ID_BYTES]


def write_payload(identifier: bytes, mutation_size: int) -> bytes:
    if len(identifier) != OPERATION_ID_BYTES:
        raise ValueError("benchmark operation ID must contain 16 bytes")
    result = bytearray(1 + OPERATION_ID_BYTES + mutation_size)
    result[0] = WRITE_VERSION
    result[1 : 1 + OPERATION_ID_BYTES] = identifier
    offset = 1 + OPERATION_ID_BYTES
    block = 0
    while offset < len(result):
        digest = hashlib.sha256(identifier + struct.pack(">Q", block)).digest()
        copied = min(len(digest), len(result) - offset)
        result[offset : offset + copied] = digest[:copied]
        offset += copied
        block += 1
    return bytes(result)


def validate_write_response(payload: bytes, identifier: bytes) -> BenchmarkEvidence:
    response = _response(payload)
    if response.get("operation_id") != identifier.hex():
        raise ValueError("benchmark write response contains the wrong operation ID")
    if not response.get("applied"):
        raise ValueError("benchmark operation ID was already present; reset state or use a new run ID")
    evidence = _evidence(response)
    if evidence.operation_sequence is None or not evidence.previous_state_digest or not evidence.operation_state_digest:
        raise ValueError("benchmark write response has incomplete chain evidence")
    if evidence.operation_sequence != evidence.state_sequence or evidence.operation_state_digest != evidence.state_digest:
        raise ValueError("benchmark write response does not append to the observed state head")
    return evidence


def validate_read_response(payload: bytes) -> BenchmarkEvidence:
    return _evidence(_response(payload))


def _response(payload: bytes) -> dict[str, Any]:
    try:
        response = json.loads(payload)
    except (UnicodeDecodeError, json.JSONDecodeError) as error:
        raise ValueError("benchmark response is not valid JSON") from error
    if not isinstance(response, dict) or response.get("version") != VERSION:
        raise ValueError("benchmark response has an unsupported version")
    return response


def _evidence(response: dict[str, Any]) -> BenchmarkEvidence:
    sequence = response.get("operation_count")
    digest = response.get("operation_digest")
    operation_sequence = response.get("operation_sequence")
    previous = response.get("previous_operation_digest", "")
    result = response.get("operation_result_digest", "")
    if not isinstance(sequence, int) or sequence < 0 or not _digest(digest):
        raise ValueError("benchmark response has invalid state-chain evidence")
    if operation_sequence is not None and (not isinstance(operation_sequence, int) or operation_sequence <= 0):
        raise ValueError("benchmark response has an invalid operation sequence")
    if previous and not _digest(previous):
        raise ValueError("benchmark response has an invalid previous digest")
    if result and not _digest(result):
        raise ValueError("benchmark response has an invalid operation result digest")
    return BenchmarkEvidence(bool(response.get("applied")), sequence, digest, operation_sequence, previous, result)


def _digest(value: Any) -> bool:
    if not isinstance(value, str) or len(value) != 64:
        return False
    try:
        bytes.fromhex(value)
    except ValueError:
        return False
    return True
