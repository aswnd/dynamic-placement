import json
from pathlib import Path

import pytest

from deploy.containernet.oracle_run import load_plan
from oracle.plan import plan

ROOT = Path(__file__).resolve().parents[1]


def test_preposition_is_real_move_from_hint_and_removes_initial_wan_cost(tmp_path):
    scenario = ROOT / 'experiments/scenarios/02-steady-remote.yaml'
    baseline = plan(scenario, 1)
    prepared = plan(scenario, 1, preposition=True)
    path = prepared['paths'][0]
    assert prepared['schema_version'] == 3
    assert path['initial_cluster'] == 'eu'
    assert path['traffic_initial_cluster'] == 'us'
    assert path['setup_moves'] == [{'source': 'eu', 'destination': 'us'}]
    assert path['modeled_cost_units'] < baseline['paths'][0]['modeled_cost_units']
    export = tmp_path / 'plan.json'
    export.write_text(json.dumps(prepared))
    assert load_plan(export, scenario.read_bytes()) == prepared
    prepared['schema_version'] = 2
    export.write_text(json.dumps(prepared))
    with pytest.raises(ValueError, match='setup move'):
        load_plan(export, scenario.read_bytes())
