#!/usr/bin/env python3
from hetzner_performance_common import Spec, run
SPEC = Spec("S1-04", "EU-only 50 requests/s, 5% writes, 4 KiB mutations.", ((104, "eu", "eu", 50),), write_fraction=.05)
if __name__ == "__main__": raise SystemExit(run(SPEC))
