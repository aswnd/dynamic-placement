#!/usr/bin/env python3
from hetzner_performance_common import Spec, run
SPEC = Spec("S1-08", "EU-only 50 requests/s, 50% writes, 64 KiB mutations.", ((108, "eu", "eu", 50),), mutation_size=65536)
if __name__ == "__main__": raise SystemExit(run(SPEC))
