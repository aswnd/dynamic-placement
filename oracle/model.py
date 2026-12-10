from __future__ import annotations

import csv
import math
from collections.abc import Iterable
from dataclasses import dataclass
from pathlib import Path

import yaml

from prototype.loadgen.scenario import (
    Scenario,
    Workload,
    load_scenario_text,
)

RELOCATION_TOTAL_SECONDS = 7.206946191648148
RELOCATION_DOWNTIME_SECONDS = 2.912493664388889


@dataclass(frozen=True)
class Measurements:
    rtt_ms: dict[str, dict[str, float]]

    @property
    def clusters(self) -> tuple[str, ...]:
        return tuple(self.rtt_ms)


@dataclass(frozen=True)
class RelocationEstimate:
    total_seconds: float
    downtime_seconds: float
    feasible: bool


@dataclass(frozen=True)
class Step:
    time_seconds: float
    rates: dict[str, float]

    @property
    def total_rate(self) -> float:
        return sum(max(0.0, value) for value in self.rates.values())


@dataclass(frozen=True)
class PathStep:
    time_seconds: float
    cluster: str
    moved: bool
    access_cost: float
    movement_cost: float
    preparation_seconds: float
    downtime_seconds: float


@dataclass(frozen=True)
class Result:
    total_cost: float
    access_cost: float
    movement_cost: float
    path: tuple[PathStep, ...]

    @property
    def moves(self) -> int:
        return sum(step.moved for step in self.path)


@dataclass(frozen=True)
class Move:
    time_seconds: float
    source: str
    destination: str


def load_measurements(path: Path) -> Measurements:
    raw = yaml.safe_load(path.read_text(encoding="utf-8"))
    if not isinstance(raw, dict) or raw.get("version") != 1:
        raise ValueError("measurement file must be a version 1 mapping")
    matrix = raw.get("rtt_ms")
    if not isinstance(matrix, dict):
        raise TypeError("measurement file requires rtt_ms")
    regions = tuple(matrix)
    if not regions:
        raise ValueError("rtt_ms must not be empty")
    rtt_ms: dict[str, dict[str, float]] = {}
    for origin in regions:
        row = matrix.get(origin)
        if not isinstance(row, dict) or set(row) != set(regions):
            raise ValueError(f"RTT row {origin!r} must contain every cluster")
        rtt_ms[origin] = {}
        for destination, value in row.items():
            number = float(value)
            if number < 0 or not math.isfinite(number):
                raise ValueError("RTTs must be finite and non-negative")
            rtt_ms[origin][destination] = number
    return Measurements(rtt_ms=rtt_ms)


def load_scenario(path: Path) -> Scenario:
    return load_scenario_text(path.read_text(encoding="utf-8"), source=path)


def scenario_steps(
    workload: Workload, duration: float, step_seconds: float
) -> list[Step]:
    _validate_step(duration, step_seconds)
    return [
        Step(
            time_seconds=offset,
            rates={
                region: schedule.rate_at(offset)
                for region, schedule in workload.rates.items()
            },
        )
        for offset in _offsets(duration, step_seconds)
    ]


def measured_steps(
    run_directory: Path,
    workload: Workload,
    duration: float,
    step_seconds: float,
) -> list[Step]:
    _validate_step(duration, step_seconds)
    offsets = list(_offsets(duration, step_seconds))
    counts = [{region: 0 for region in workload.rates} for _ in offsets]
    found = False
    for region in workload.rates:
        path = run_directory / "loadgen" / region / "samples.csv"
        if not path.exists():
            continue
        with path.open(newline="", encoding="utf-8") as handle:
            for row in csv.DictReader(handle):
                if row.get("workload") != workload.name:
                    continue
                scheduled = float(row["scheduled_at_s"])
                index = int(scheduled // step_seconds)
                if 0 <= index < len(counts):
                    counts[index][region] += 1
                    found = True
    if not found:
        raise ValueError(
            f"no samples for workload {workload.name!r} in {run_directory}"
        )
    return [
        Step(
            offset,
            {region: count / step_seconds for region, count in region_counts.items()},
        )
        for offset, region_counts in zip(offsets, counts, strict=True)
    ]


def _validate_step(duration: float, step_seconds: float) -> None:
    if duration <= 0 or step_seconds <= 0:
        raise ValueError("duration and step must be positive")


def _offsets(duration: float, step_seconds: float) -> Iterable[float]:
    count = math.ceil(duration / step_seconds)
    return (index * step_seconds for index in range(count))


class Oracle:
    def __init__(
        self,
        measurements: Measurements,
        workload: Workload,
        steps: list[Step],
        step_seconds: float,
        decision_seconds: float | None = None,
        timeout_seconds: float = 30.0,
    ) -> None:
        if not steps:
            raise ValueError("oracle requires at least one step")
        self.measurements = measurements
        self.workload = workload
        self.steps = steps
        self.step_seconds = step_seconds
        self.decision_seconds = decision_seconds or step_seconds
        if self.decision_seconds <= 0:
            raise ValueError("oracle decision resolution must be positive")
        if timeout_seconds <= 0 or not math.isfinite(timeout_seconds):
            raise ValueError("RPC timeout must be finite and positive")
        self.timeout_seconds = timeout_seconds

        unknown = set(workload.rates) - set(measurements.rtt_ms)
        if unknown:
            raise ValueError(
                f"scenario contains regions without RTT measurements: {sorted(unknown)}"
            )
        if workload.target.placement_hint not in measurements.clusters:
            raise ValueError("initial placement is not a measured cluster")
        if any(
            latency >= 1000 * timeout_seconds
            for row in measurements.rtt_ms.values()
            for latency in row.values()
        ):
            raise ValueError("RPC timeout must exceed every modeled routing RTT")

    def estimate(
        self,
        request_rate: float,
        source: str | None = None,
        destination: str | None = None,
    ) -> RelocationEstimate:
        # Frozen 54-run subset of 55 successful S2-12..22 moves;
        # see experiments/analysis/thesis_consistency.py for calibration provenance.
        # Arguments remain accepted so callers can use one interface for every edge.
        return RelocationEstimate(
            RELOCATION_TOTAL_SECONDS, RELOCATION_DOWNTIME_SECONDS, True
        )

    @staticmethod
    def latency_cost(latency_ms: float) -> float:
        return latency_ms / 1000

    def access_cost(self, cluster: str, step: Step) -> float:
        return self.serving_cost(cluster, step, self.step_seconds)

    def serving_cost(self, cluster: str, step: Step, duration: float) -> float:
        return duration * sum(
            rate * self.latency_cost(self.measurements.rtt_ms[origin][cluster])
            for origin, rate in step.rates.items()
        )

    def integrated_serving_cost(self, cluster: str, start: float, end: float) -> float:
        total = 0.0
        for step in self.steps:
            overlap = max(
                0.0,
                min(end, step.time_seconds + self.step_seconds)
                - max(start, step.time_seconds),
            )
            if overlap:
                total += self.serving_cost(cluster, step, overlap)
        return total

    def step_at(self, time_seconds: float) -> Step:
        index = min(int(time_seconds // self.step_seconds), len(self.steps) - 1)
        return self.steps[index]

    def movement_cost(
        self,
        destination: str,
        cutover: float,
        completion: float,
    ) -> float:
        cost = 0.0
        for step in self.steps:
            start = max(cutover, step.time_seconds)
            end = min(completion, step.time_seconds + self.step_seconds)
            if end <= start:
                continue
            for origin, rate in step.rates.items():
                if rate <= 0:
                    continue
                rtt = self.measurements.rtt_ms[origin][destination]
                # Integrate min(completion - t, deadline - destination RTT).
                # Splitting at the cap also handles pauses crossing sample boundaries.
                cap = self.timeout_seconds - rtt / 1000
                crossing = completion - cap
                capped_end = min(end, crossing)
                if capped_end > start:
                    cost += rate * (capped_end - start) * cap
                ramp_start = max(start, crossing)
                if end > ramp_start:
                    cost += rate * (end - ramp_start) * (completion - (ramp_start + end) / 2)
        return cost

    def transition_cost(
        self, step: Step, source: str, destination: str
    ) -> tuple[float, float, RelocationEstimate]:
        if source == destination:
            return self.access_cost(source, step), 0.0, RelocationEstimate(0, 0, True)
        estimate = self.estimate(step.total_rate, source, destination)
        if not estimate.feasible or estimate.total_seconds > self.step_seconds:
            return math.inf, math.inf, estimate
        preparation = estimate.total_seconds - estimate.downtime_seconds
        cutover = step.time_seconds + preparation
        # Requests arriving during downtime wait and then still pay destination RTT.
        destination_duration = self.step_seconds - preparation
        access = self.serving_cost(source, step, preparation) + self.serving_cost(
            destination, step, destination_duration
        )
        return (
            access,
            self.movement_cost(destination, cutover, step.time_seconds + estimate.total_seconds),
            estimate,
        )

    def solve(self, initial_cluster: str | None = None) -> Result:
        clusters = self.measurements.clusters
        initial = initial_cluster or self.workload.target.placement_hint
        if initial not in clusters:
            raise ValueError("initial placement is not a measured cluster")
        horizon = self.steps[-1].time_seconds + self.step_seconds
        count = math.ceil(horizon / self.decision_seconds)
        layers: list[dict[str, float]] = [{} for _ in range(count + 1)]
        layers[0][initial] = 0.0
        back: dict[tuple[int, str], tuple[int, str, PathStep]] = {}

        for index in range(count):
            start = index * self.decision_seconds
            end = min(horizon, (index + 1) * self.decision_seconds)
            step = self.step_at(start)
            for source, cost in layers[index].items():
                access = self.integrated_serving_cost(source, start, end)
                self._relax(
                    layers,
                    back,
                    index + 1,
                    source,
                    cost + access,
                    index,
                    source,
                    PathStep(start, source, False, access, 0, 0, 0),
                )
                for destination in clusters:
                    if destination == source:
                        continue
                    estimate = self.estimate(step.total_rate, source, destination)
                    if not estimate.feasible:
                        continue
                    completion = start + estimate.total_seconds
                    if completion > horizon:
                        continue
                    next_index = math.ceil(completion / self.decision_seconds - 1e-12)
                    next_time = min(horizon, next_index * self.decision_seconds)
                    preparation = estimate.total_seconds - estimate.downtime_seconds
                    cutover = start + preparation
                    access = self.integrated_serving_cost(source, start, cutover)
                    access += self.integrated_serving_cost(
                        destination, cutover, next_time
                    )
                    movement = self.movement_cost(destination, cutover, completion)
                    self._relax(
                        layers,
                        back,
                        next_index,
                        destination,
                        cost + access + movement,
                        index,
                        source,
                        PathStep(
                            start,
                            destination,
                            True,
                            access,
                            movement,
                            preparation,
                            estimate.downtime_seconds,
                        ),
                    )

        final = min(layers[count], key=layers[count].__getitem__)
        rows: list[PathStep] = []
        position = (count, final)
        while position[0] > 0:
            previous_index, previous_cluster, action = back[position]
            rows.append(action)
            position = (previous_index, previous_cluster)
        rows.reverse()
        access_total = sum(row.access_cost for row in rows)
        movement_total = sum(row.movement_cost for row in rows)
        return Result(
            total_cost=access_total + movement_total,
            access_cost=access_total,
            movement_cost=movement_total,
            path=tuple(rows),
        )

    def evaluate_moves(
        self,
        moves: list[Move],
        initial_cluster: str | None = None,
    ) -> Result:
        horizon = self.steps[-1].time_seconds + self.step_seconds
        configured_initial = self.workload.target.placement_hint
        current = initial_cluster or configured_initial
        cursor = 0.0
        rows: list[PathStep] = []
        if current != configured_initial:
            estimate = self.estimate(0, configured_initial, current)
            rows.append(
                PathStep(
                    -estimate.total_seconds,
                    current,
                    True,
                    0,
                    0,
                    estimate.total_seconds - estimate.downtime_seconds,
                    estimate.downtime_seconds,
                )
            )
        for move in sorted(moves, key=lambda value: value.time_seconds):
            if move.source != current or move.destination == current:
                raise ValueError(
                    "realized relocation schedule has an invalid cluster edge"
                )
            if move.time_seconds < cursor or move.time_seconds >= horizon:
                raise ValueError(
                    "realized relocations overlap or fall outside the trace"
                )
            if move.time_seconds > cursor:
                access = self.integrated_serving_cost(
                    current, cursor, move.time_seconds
                )
                rows.append(PathStep(cursor, current, False, access, 0, 0, 0))
            step = self.step_at(move.time_seconds)
            estimate = self.estimate(step.total_rate, move.source, move.destination)
            if not estimate.feasible:
                raise ValueError(
                    "realized relocation is infeasible in the fitted model"
                )
            completion = move.time_seconds + estimate.total_seconds
            if completion > horizon:
                raise ValueError("realized relocation completes beyond the trace")
            preparation = estimate.total_seconds - estimate.downtime_seconds
            cutover = move.time_seconds + preparation
            access = self.integrated_serving_cost(
                move.source, move.time_seconds, cutover
            )
            access += self.integrated_serving_cost(
                move.destination, cutover, completion
            )
            movement = self.movement_cost(move.destination, cutover, completion)
            rows.append(
                PathStep(
                    move.time_seconds,
                    move.destination,
                    True,
                    access,
                    movement,
                    preparation,
                    estimate.downtime_seconds,
                )
            )
            current = move.destination
            cursor = completion
        if cursor < horizon:
            access = self.integrated_serving_cost(current, cursor, horizon)
            rows.append(PathStep(cursor, current, False, access, 0, 0, 0))
        access_total = sum(row.access_cost for row in rows)
        movement_total = sum(row.movement_cost for row in rows)
        return Result(
            access_total + movement_total,
            access_total,
            movement_total,
            tuple(rows),
        )

    @staticmethod
    def _relax(
        layers: list[dict[str, float]],
        back: dict[tuple[int, str], tuple[int, str, PathStep]],
        index: int,
        cluster: str,
        cost: float,
        previous_index: int,
        previous_cluster: str,
        action: PathStep,
    ) -> None:
        if cost < layers[index].get(cluster, math.inf):
            layers[index][cluster] = cost
            back[(index, cluster)] = (previous_index, previous_cluster, action)
