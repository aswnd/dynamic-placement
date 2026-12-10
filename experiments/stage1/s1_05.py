#!/usr/bin/env python3
from hetzner_performance_common import Spec, run
SPEC = Spec("S1-05", "EU-only 50 requests/s, 50% writes, 4 KiB mutations.", ((105, "eu", "eu", 50),))
if __name__ == "__main__": raise SystemExit(run(SPEC))
