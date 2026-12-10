"""Chrony snapshot bounds for acquisition and cross-host timing analysis."""
import math
import re


def tracking_bound(tracking):
    """Return the documented absolute clock-error bound in milliseconds."""
    values = {}
    for field in ("System time", "Root dispersion", "Root delay"):
        match = re.search(rf"^{field}\s*:\s*([+\-0-9.eE]+) seconds", tracking, re.MULTILINE)
        if match is None or not math.isfinite(float(match[1])):
            raise ValueError(f"Missing or invalid Chrony field: {field}")
        values[field] = float(match[1])
    if not re.search(r"^Leap status\s*:\s*Normal\s*$", tracking, re.MULTILINE):
        raise ValueError("Chrony snapshot is not synchronised")
    if values["Root dispersion"] < 0:
        raise ValueError("Negative root dispersion")
    bound = abs(values["System time"]) + values["Root dispersion"] + values["Root delay"] / 2
    if not math.isfinite(bound) or bound < 0:
        raise ValueError("Invalid clock bound")
    return {
        "system_time_ms": abs(values["System time"]) * 1000,
        "root_dispersion_ms": values["Root dispersion"] * 1000,
        "half_root_delay_ms": values["Root delay"] * 500,
        "error_bound_ms": bound * 1000,
    }


def manifest_bound_ms(manifest):
    """Derive a worst-host bound from the retained pre-run snapshots."""
    snapshots = manifest["clock_measurements"]
    if not snapshots:
        raise ValueError("No Chrony snapshots in manifest")
    return max(tracking_bound(host["tracking"])["error_bound_ms"]
               for host in snapshots.values())
