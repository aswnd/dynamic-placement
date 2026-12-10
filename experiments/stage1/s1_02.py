#!/usr/bin/env python3
from hetzner_performance_common import Spec, run
SPEC = Spec("S1-02", "EU-local single-object capacity: ten 90-second plateaus; final 60 seconds analyzed.", ((102, "eu", "eu", 0),), capacity=True)
if __name__ == "__main__": raise SystemExit(run(SPEC))
