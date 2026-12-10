#!/usr/bin/env python3
from hetzner_performance_common import Spec, run
SPEC = Spec("S1-13", "Ten EU-owned objects, each receiving 10 EU requests/s.", tuple((1300+i, "eu", "eu", 10) for i in range(1, 11)))
if __name__ == "__main__": raise SystemExit(run(SPEC))
