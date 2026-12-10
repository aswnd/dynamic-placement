#!/usr/bin/env python3
from hetzner_performance_common import Spec, run
SPEC = Spec("S1-15", "Thirty objects, ten per region, each receiving 10 local requests/s.", tuple((1500+i, region, region, 10) for region, start in (("eu",1),("us",11),("ap",21)) for i in range(start, start+10)), start_delay_seconds=360)
if __name__ == "__main__": raise SystemExit(run(SPEC))
