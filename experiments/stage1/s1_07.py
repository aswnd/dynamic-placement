#!/usr/bin/env python3
from hetzner_performance_common import Spec, run
SPEC = Spec("S1-07", "EU-only 50 requests/s, 50% writes, 1 KiB mutations.", ((107, "eu", "eu", 50),), mutation_size=1024)
if __name__ == "__main__": raise SystemExit(run(SPEC))
