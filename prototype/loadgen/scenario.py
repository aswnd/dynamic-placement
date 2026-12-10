from __future__ import annotations

import base64
import binascii
import math
import re
from copy import deepcopy
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Iterator

import yaml


_DURATION = re.compile(r"^(\d+(?:\.\d+)?)(ms|s|m|h)$")


def parse_duration(value: Any, field: str) -> float:
    if not isinstance(value, str):
        raise ValueError(f"{field} must be a duration such as 30s or 5m")
    match = _DURATION.fullmatch(value)
    if match is None:
        raise ValueError(f"{field} must be a duration such as 30s or 5m")
    amount = float(match.group(1))
    unit = match.group(2)
    factor = {"ms": 0.001, "s": 1.0, "m": 60.0, "h": 3600.0}[unit]
    return amount * factor


@dataclass(frozen=True)
class RatePoint:
    at: float
    rps: float


@dataclass(frozen=True)
class RateSchedule:
    points: tuple[RatePoint, ...]
    interpolation: str

    def rate_at(self, elapsed: float) -> float:
        if elapsed < 0:
            elapsed = 0
        index = 0
        for candidate in range(1, len(self.points)):
            if self.points[candidate].at > elapsed:
                break
            index = candidate
        point = self.points[index]
        if self.interpolation != "linear" or index + 1 == len(self.points):
            return point.rps
        following = self.points[index + 1]
        fraction = (elapsed - point.at) / (following.at - point.at)
        return point.rps + fraction * (following.rps - point.rps)

    def arrivals(self, duration: float) -> Iterator[float]:
        cumulative = 0.0
        next_arrival = 1.0
        for index, point in enumerate(self.points):
            start = point.at
            if start >= duration:
                break
            end = duration
            end_rate = point.rps
            if index + 1 < len(self.points):
                end = min(duration, self.points[index + 1].at)
                if self.interpolation == "linear":
                    end_rate = self.points[index + 1].rps
            width = end - start
            if width <= 0:
                continue

            slope = (end_rate - point.rps) / width if self.interpolation == "linear" else 0.0
            area = point.rps * width + 0.5 * slope * width * width
            segment_total = cumulative + area
            while next_arrival <= segment_total + 1e-9:
                needed = next_arrival - cumulative
                offset = _inverse_integral(point.rps, slope, needed)
                yield min(start + offset, end)
                next_arrival += 1.0
            cumulative = segment_total


def _inverse_integral(rate: float, slope: float, area: float) -> float:
    if abs(slope) < 1e-12:
        if rate <= 0:
            return math.inf
        return area / rate
    discriminant = max(0.0, rate * rate + 2.0 * slope * area)
    first = (-rate + math.sqrt(discriminant)) / slope
    if first >= -1e-9:
        return max(0.0, first)
    return max(0.0, (-rate - math.sqrt(discriminant)) / slope)


@dataclass(frozen=True)
class ObjectTarget:
    kind: str
    object_id: int
    placement_hint: str


@dataclass(frozen=True)
class Workload:
    name: str
    target: ObjectTarget
    methods: tuple[tuple[str, float], ...]
    payload_size: int
    initial_state_size: int
    mutation_size: int
    rates: dict[str, RateSchedule]


@dataclass(frozen=True)
class Scenario:
    name: str
    description: str
    duration: float
    workloads: tuple[Workload, ...]
    path: Path
    raw: dict[str, Any]

    @property
    def regions(self) -> set[str]:
        return {region for workload in self.workloads for region in workload.rates}


def load_scenario_base64(value: str, object_id_offset: int = 0) -> Scenario:
    try:
        encoded = base64.b64decode(value, validate=True)
        text = encoded.decode("utf-8")
    except (binascii.Error, UnicodeDecodeError) as error:
        raise ValueError("scenario-yaml-base64 must contain base64-encoded UTF-8 YAML") from error
    return load_scenario_text(text, object_id_offset, Path("<inline>"))


def load_scenario_text(
    text: str,
    object_id_offset: int = 0,
    source: Path = Path("<inline>"),
) -> Scenario:
    if (
        not isinstance(object_id_offset, int)
        or isinstance(object_id_offset, bool)
        or object_id_offset < 0
    ):
        raise ValueError("object ID offset must be a non-negative integer")
    raw = yaml.safe_load(text)
    if not isinstance(raw, dict):
        raise ValueError("scenario must be a YAML mapping")
    if raw.get("version") != 1:
        raise ValueError("scenario version must be 1")

    name = _nonempty_string(raw.get("name"), "name")
    description = _nonempty_string(raw.get("description"), "description")
    duration = parse_duration(raw.get("duration"), "duration")
    if duration <= 0:
        raise ValueError("duration must be positive")
    default_interpolation = raw.get("interpolation", "step")
    if default_interpolation not in ("step", "linear"):
        raise ValueError("interpolation must be step or linear")

    workload_values = raw.get("workloads")
    if not isinstance(workload_values, list) or not workload_values:
        raise ValueError("workloads must be a non-empty list")
    raw = deepcopy(raw)
    for index, value in enumerate(raw["workloads"]):
        if not isinstance(value, dict) or not isinstance(value.get("object"), dict):
            continue
        object_id = value["object"].get("id")
        if isinstance(object_id, int) and not isinstance(object_id, bool):
            effective_id = object_id + object_id_offset
            if effective_id > 2**64 - 1:
                raise ValueError(f"workloads[{index}].object.id exceeds uint64 after applying offset")
            value["object"]["id"] = effective_id
    workload_values = raw["workloads"]
    workloads = tuple(
        _parse_workload(value, index, duration, default_interpolation)
        for index, value in enumerate(workload_values)
    )
    names = [workload.name for workload in workloads]
    if len(names) != len(set(names)):
        raise ValueError("workload names must be unique")
    return Scenario(name, description, duration, workloads, source.resolve(), raw)


def _parse_workload(
    value: Any,
    index: int,
    duration: float,
    default_interpolation: str,
) -> Workload:
    prefix = f"workloads[{index}]"
    if not isinstance(value, dict):
        raise ValueError(f"{prefix} must be a mapping")
    name = _nonempty_string(value.get("name"), f"{prefix}.name")

    object_value = value.get("object")
    if not isinstance(object_value, dict):
        raise ValueError(f"{prefix}.object must be a mapping")
    kind = _nonempty_string(object_value.get("kind"), f"{prefix}.object.kind")
    object_id = object_value.get("id")
    if not isinstance(object_id, int) or isinstance(object_id, bool) or object_id < 0:
        raise ValueError(f"{prefix}.object.id must be a non-negative integer")
    placement_hint = object_value.get("placement_hint", "")
    if not isinstance(placement_hint, str):
        raise ValueError(f"{prefix}.object.placement_hint must be a string")

    method_values = value.get("methods")
    if not isinstance(method_values, dict) or not method_values:
        raise ValueError(f"{prefix}.methods must be a non-empty mapping")
    methods: list[tuple[str, float]] = []
    total_weight = 0.0
    for method, weight in method_values.items():
        if not isinstance(method, str) or not method:
            raise ValueError(f"{prefix}.methods keys must be non-empty strings")
        if not isinstance(weight, (int, float)) or isinstance(weight, bool) or weight < 0:
            raise ValueError(f"{prefix}.methods.{method} must be non-negative")
        total_weight += float(weight)
        methods.append((method, float(weight)))
    if total_weight <= 0:
        raise ValueError(f"{prefix}.methods must have positive total weight")
    methods = [(method, weight / total_weight) for method, weight in methods]

    payload_size = value.get("payload_size", 0)
    if not isinstance(payload_size, int) or isinstance(payload_size, bool) or payload_size < 0:
        raise ValueError(f"{prefix}.payload_size must be a non-negative integer")
    initial_state_size = value.get("initial_state_size", 0)
    if not isinstance(initial_state_size, int) or isinstance(initial_state_size, bool) or initial_state_size < 0:
        raise ValueError(f"{prefix}.initial_state_size must be a non-negative integer")
    mutation_size = value.get("mutation_size", 0)
    if not isinstance(mutation_size, int) or isinstance(mutation_size, bool) or mutation_size < 0:
        raise ValueError(f"{prefix}.mutation_size must be a non-negative integer")
    if kind == "benchmark":
        unsupported = sorted(set(method for method, _ in methods) - {"read", "write"})
        if unsupported:
            raise ValueError(f"{prefix}.methods contains unsupported benchmark method {unsupported[0]!r}")
        if payload_size != 0:
            raise ValueError(f"{prefix}.payload_size cannot be combined with a benchmark workload")
    elif initial_state_size != 0 or mutation_size != 0:
        raise ValueError(f"{prefix}.initial_state_size and mutation_size require object kind benchmark")

    region_values = value.get("regions")
    if not isinstance(region_values, dict) or not region_values:
        raise ValueError(f"{prefix}.regions must be a non-empty mapping")
    rates: dict[str, RateSchedule] = {}
    for region, rate_value in region_values.items():
        region_name = _nonempty_string(region, f"{prefix}.regions key")
        interpolation = default_interpolation
        points_value = rate_value
        if isinstance(rate_value, dict):
            interpolation = rate_value.get("interpolation", default_interpolation)
            points_value = rate_value.get("rate")
        if interpolation not in ("step", "linear"):
            raise ValueError(f"{prefix}.regions.{region_name}.interpolation must be step or linear")
        rates[region_name] = RateSchedule(
            _parse_rate_points(points_value, f"{prefix}.regions.{region_name}", duration),
            interpolation,
        )

    return Workload(
        name,
        ObjectTarget(kind, object_id, placement_hint),
        tuple(methods),
        payload_size,
        initial_state_size,
        mutation_size,
        rates,
    )


def _parse_rate_points(value: Any, field: str, duration: float) -> tuple[RatePoint, ...]:
    if not isinstance(value, list) or not value:
        raise ValueError(f"{field} must contain rate points")
    points: list[RatePoint] = []
    for index, item in enumerate(value):
        if not isinstance(item, dict):
            raise ValueError(f"{field}[{index}] must be a mapping")
        at = parse_duration(item.get("at"), f"{field}[{index}].at")
        rps = item.get("rps")
        if not isinstance(rps, (int, float)) or isinstance(rps, bool) or rps < 0:
            raise ValueError(f"{field}[{index}].rps must be non-negative")
        points.append(RatePoint(at, float(rps)))
    if points[0].at != 0:
        raise ValueError(f"{field} must start at 0s")
    if any(current.at <= previous.at for previous, current in zip(points, points[1:])):
        raise ValueError(f"{field} times must be strictly increasing")
    if points[-1].at > duration:
        raise ValueError(f"{field} cannot extend beyond scenario duration")
    return tuple(points)


def _nonempty_string(value: Any, field: str) -> str:
    if not isinstance(value, str) or not value.strip():
        raise ValueError(f"{field} must be a non-empty string")
    return value.strip()
