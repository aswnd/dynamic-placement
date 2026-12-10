#!/usr/bin/env python3
from hetzner_performance_common import Spec, run
SPEC = Spec("S1-14", "Three objects, one per region, each receiving 10 local requests/s.", ((1401, "eu", "eu", 10), (1402, "us", "us", 10), (1403, "ap", "ap", 10)))
if __name__ == "__main__": raise SystemExit(run(SPEC))
