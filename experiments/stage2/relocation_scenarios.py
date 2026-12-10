"""Scenario builders used by the retained eager-handover comparison."""

OBJECT_ID = 179013000001


def scenario(name, size, fraction, rate, duration="240s"):
    return (
        f"version: 1\nname: {name}\n"
        f"description: Containernet mechanism comparison, {size} KiB, {fraction}% writes, {rate} requests/s.\n"
        f"duration: {duration}\nworkloads:\n"
        f"  - name: relocation-object\n"
        f"    object: {{kind: benchmark, id: {OBJECT_ID}, placement_hint: eu}}\n"
        f"    methods: {{read: {1 - fraction / 100:g}, write: {fraction / 100:g}}}\n"
        f"    initial_state_size: 16777216\n"
        f"    mutation_size: {size * 1024}\n"
        f"    regions:\n"
        f"      eu: [{{at: 0s, rps: 0}}]\n"
        f"      us: [{{at: 0s, rps: {rate}}}]\n"
        f"      ap: [{{at: 0s, rps: 0}}]\n"
    )


def setup_scenario(size):
    return (
        f"version: 1\nname: matrix_{size}k_setup\n"
        f"description: One EU write to establish the Garage baseline.\n"
        f"duration: 1s\nworkloads:\n"
        f"  - name: relocation-object\n"
        f"    object: {{kind: benchmark, id: {OBJECT_ID}, placement_hint: eu}}\n"
        f"    methods: {{read: 0, write: 1}}\n"
        f"    initial_state_size: 16777216\n"
        f"    mutation_size: {size * 1024}\n"
        f"    regions:\n"
        f"      eu: [{{at: 0s, rps: 1}}]\n"
        f"      us: [{{at: 0s, rps: 0}}]\n"
        f"      ap: [{{at: 0s, rps: 0}}]\n"
    )
