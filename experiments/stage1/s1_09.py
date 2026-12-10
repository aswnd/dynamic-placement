#!/usr/bin/env python3
from hetzner_performance_common import Spec, run
SPEC = Spec("S1-09", "US-only 50 requests/s to one EU-owned object, 50% writes.", ((109, "eu", "us", 50),))
if __name__ == "__main__": raise SystemExit(run(SPEC))
