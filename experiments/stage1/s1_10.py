#!/usr/bin/env python3
from hetzner_performance_common import Spec, run
SPEC = Spec("S1-10", "AP-only 50 requests/s to one EU-owned object, 50% writes.", ((110, "eu", "ap", 50),))
if __name__ == "__main__": raise SystemExit(run(SPEC))
