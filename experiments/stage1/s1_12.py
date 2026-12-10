#!/usr/bin/env python3
from hetzner_performance_common import Spec, run
SPEC = Spec("S1-12", "One EU-owned object receiving 10 local requests/s.", ((1201, "eu", "eu", 10),))
if __name__ == "__main__": raise SystemExit(run(SPEC))
