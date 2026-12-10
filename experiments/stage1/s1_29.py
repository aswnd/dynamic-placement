#!/usr/bin/env python3
from hetzner_performance_common import Spec, run

HIGH_CAPACITY_PLATEAUS = (1000, 1250, 1500, 2000, 2500, 3000, 4000, 5000, 6000, 8000)

SPEC = Spec(
    "S1-29",
    "EU-local single-object high-capacity ramp: ten 90-second plateaus from 1,000 RPS; final 60 seconds analyzed.",
    ((129, "eu", "eu", 0),),
    capacity=True,
    capacity_plateaus=HIGH_CAPACITY_PLATEAUS,
)

if __name__ == "__main__":
    raise SystemExit(run(SPEC))
