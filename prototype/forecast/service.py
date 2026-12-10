from __future__ import annotations

import argparse
import hashlib
import json
import math
from dataclasses import dataclass
from datetime import datetime, timezone
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qs, urlparse

from scenario import Scenario, load_scenario_base64


@dataclass(frozen=True)
class ForecastError:
    amplitude_noise: float = 0.0
    phase_noise: float = 0.0
    seed: int = 1

    def __post_init__(self) -> None:
        if not math.isfinite(self.amplitude_noise) or self.amplitude_noise < 0:
            raise ValueError("forecast amplitude noise must be finite and nonnegative")
        if not math.isfinite(self.phase_noise) or not 0 <= self.phase_noise < 1:
            raise ValueError("forecast phase noise must be finite and in [0, 1)")

    @property
    def model(self) -> str:
        if self.amplitude_noise and self.phase_noise:
            return "amplitude+phase-random-walk"
        if self.amplitude_noise:
            return "amplitude-random-walk"
        if self.phase_noise:
            return "phase-random-walk"
        return "none"

    def amplitude_walk(self, key: str, count: int) -> list[float]:
        if count <= 0:
            return []
        values = [0.0]
        current = 0.0
        step_scale = self.amplitude_noise / math.sqrt(count - 1) if count > 1 else 0.0
        for lead_index in range(1, count):
            current += step_scale * self._standard_normal(f"{key}:{lead_index}")
            values.append(current)
        return values

    def phase_walk(self, key: str, count: int, step: float) -> list[float]:
        if count <= 0:
            return []
        values = [0.0]
        current = 0.0
        for lead_index in range(1, count):
            current += self.phase_noise * step * self._symmetric_uniform(
                f"{key}:{lead_index}"
            )
            values.append(current)
        return values

    @staticmethod
    def distort(rate: float, amplitude_error: float) -> float:
        return max(0.0, rate * (1 + amplitude_error))

    def _standard_normal(self, key: str) -> float:
        digest = hashlib.sha256(f"{self.seed}:{key}".encode()).digest()
        first = (int.from_bytes(digest[:8], "big") + 1) / (2**64 + 1)
        second = int.from_bytes(digest[8:16], "big") / 2**64
        return math.sqrt(-2 * math.log(first)) * math.cos(2 * math.pi * second)

    def _symmetric_uniform(self, key: str) -> float:
        digest = hashlib.sha256(f"{self.seed}:{key}".encode()).digest()
        unit = int.from_bytes(digest[:8], "big") / (2**64 - 1)
        return 2 * unit - 1


def parse_start_at(value: str) -> datetime:
    if not value:
        raise ValueError("start time is required and must match the load generators")
    parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    if parsed.tzinfo is None:
        raise ValueError("start time must include a timezone")
    return parsed.astimezone(timezone.utc)


class ForecastProvider:
    def __init__(
        self,
        scenario: Scenario,
        start_at: datetime,
        error: ForecastError = ForecastError(),
        object_id_offset: int = 0,
    ):
        self.scenario = scenario
        self.start_at = start_at
        self.error = error
        self.object_id_offset = object_id_offset

    def forecast(
        self,
        object_kind: str,
        object_id: int,
        elapsed: float,
        horizon: float,
        step: float,
    ) -> dict:
        workload = next(
            (
                item
                for item in self.scenario.workloads
                if item.target.kind == object_kind and item.target.object_id == object_id
            ),
            None,
        )
        if workload is None:
            raise KeyError(f"scenario has no workload for {object_kind}/{object_id}")
        offsets = []
        offset = 0.0
        while offset < horizon:
            offsets.append(offset)
            offset += step

        samples = []
        issue_index = math.floor(elapsed / step + 0.5)
        issue_key = (
            f"{self.scenario.name}:{object_kind}:"
            f"{object_id - self.object_id_offset}:{issue_index}"
        )
        phase_offsets = self.error.phase_walk(f"{issue_key}:phase", len(offsets), step)
        amplitude_walks = {
            region: self.error.amplitude_walk(
                f"{issue_key}:{region}:amplitude",
                len(offsets),
            )
            for region in workload.rates
        }
        for lead_index, offset in enumerate(offsets):
            scenario_time = elapsed + offset + phase_offsets[lead_index]
            rates = {
                region: self.error.distort(
                    schedule.rate_at(scenario_time),
                    amplitude_walks[region][lead_index],
                )
                if 0 <= scenario_time < self.scenario.duration
                else 0.0
                for region, schedule in workload.rates.items()
            }
            samples.append({"offset_seconds": offset, "rates": rates})
        return {
            "version": 1,
            "scenario": self.scenario.name,
            "scenario_elapsed_seconds": elapsed,
            "issue_index": issue_index,
            "horizon_seconds": horizon,
            "step_seconds": step,
            "error": {
                "model": self.error.model,
                "amplitude_noise": self.error.amplitude_noise,
                "phase_noise": self.error.phase_noise,
                "seed": self.error.seed,
            },
            "samples": samples,
        }


def make_handler(provider: ForecastProvider):
    class Handler(BaseHTTPRequestHandler):
        def do_GET(self):  # noqa: N802 - BaseHTTPRequestHandler API
            parsed = urlparse(self.path)
            if parsed.path == "/healthz":
                self._json(HTTPStatus.OK, {"status": "ok", "scenario": provider.scenario.name})
                return
            if parsed.path != "/v1/forecast":
                self._json(HTTPStatus.NOT_FOUND, {"error": "not found"})
                return
            try:
                query = parse_qs(parsed.query, strict_parsing=True)
                object_kind = query["object_kind"][0]
                object_id = int(query["object_id"][0])
                horizon = float(query["horizon_seconds"][0])
                step = float(query["step_seconds"][0])
                if object_id < 0 or horizon <= 0 or step <= 0 or step > horizon:
                    raise ValueError("invalid forecast parameters")
            except (KeyError, TypeError, ValueError) as error:
                self._json(HTTPStatus.BAD_REQUEST, {"error": str(error)})
                return
            try:
                now = datetime.now(timezone.utc)
                elapsed = (now - provider.start_at).total_seconds()
                result = provider.forecast(object_kind, object_id, elapsed, horizon, step)
            except KeyError as error:
                self._json(HTTPStatus.NOT_FOUND, {"error": str(error)})
                return
            result["generated_at"] = now.isoformat().replace("+00:00", "Z")
            self._json(HTTPStatus.OK, result)

        def log_message(self, format, *args):
            print(json.dumps({"event": "forecast_http", "message": format % args}), flush=True)

        def _json(self, status: HTTPStatus, value: dict):
            encoded = json.dumps(value, separators=(",", ":")).encode()
            self.send_response(status)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(encoded)))
            self.end_headers()
            self.wfile.write(encoded)

    return Handler


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Serve sampled demand forecasts from a load scenario",
        allow_abbrev=False,
    )
    parser.add_argument(
        "--scenario-yaml-base64",
        required=True,
        help="Base64-encoded scenario YAML",
    )
    parser.add_argument(
        "--object-id-offset",
        type=int,
        default=0,
        help="Add this non-negative value to every object ID in the scenario",
    )
    parser.add_argument(
        "--start-at",
        required=True,
        help="UTC scenario start shared with every load generator",
    )
    parser.add_argument("--amplitude-noise", type=float, default=0.0)
    parser.add_argument("--phase-noise", type=float, default=0.0)
    parser.add_argument("--error-seed", type=int, default=1)
    parser.add_argument("--listen", default="0.0.0.0:8080")
    args = parser.parse_args()

    host, port = args.listen.rsplit(":", 1)
    error = ForecastError(
        amplitude_noise=args.amplitude_noise,
        phase_noise=args.phase_noise,
        seed=args.error_seed,
    )
    loaded = load_scenario_base64(
        args.scenario_yaml_base64,
        args.object_id_offset,
    )
    provider = ForecastProvider(
        loaded, parse_start_at(args.start_at), error, args.object_id_offset
    )
    print(
        json.dumps(
            {
                "event": "forecast_started",
                "scenario": provider.scenario.name,
                "start_at": provider.start_at.isoformat().replace("+00:00", "Z"),
                "error_model": error.model,
                "amplitude_noise": error.amplitude_noise,
                "phase_noise": error.phase_noise,
                "error_seed": error.seed,
            }
        ),
        flush=True,
    )
    ThreadingHTTPServer((host, int(port)), make_handler(provider)).serve_forever()


if __name__ == "__main__":
    main()
