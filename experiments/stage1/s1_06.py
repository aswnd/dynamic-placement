#!/usr/bin/env python3
from hetzner_performance_common import Spec, run
SPEC = Spec("S1-06", "EU-only 50 requests/s, 95% writes, 4 KiB mutations.", ((106, "eu", "eu", 50),), write_fraction=.95)
if __name__ == "__main__": raise SystemExit(run(SPEC))
