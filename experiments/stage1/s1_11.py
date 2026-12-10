#!/usr/bin/env python3
from hetzner_performance_common import Spec, run
SPEC = Spec("S1-11", "One EU-owned object receiving 50/3 requests/s from each region.", ((111, "eu", "eu", 50/3), (111, "eu", "us", 50/3), (111, "eu", "ap", 50/3)))
if __name__ == "__main__": raise SystemExit(run(SPEC))
