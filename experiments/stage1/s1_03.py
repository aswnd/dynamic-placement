#!/usr/bin/env python3
from hetzner_performance_common import Spec, run
SPEC = Spec("S1-03", "US-ingress, EU-owned single-object capacity: ten 90-second plateaus; final 60 seconds analyzed.", ((103, "eu", "us", 0),), capacity=True)
if __name__ == "__main__": raise SystemExit(run(SPEC))
