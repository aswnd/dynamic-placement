import pytest
from experiments.analysis.evidence import RESULTS, policy_cohort
from experiments.analysis.stage3_timeline import intervals


@pytest.fixture(scope='module')
def runs():
    if not (RESULTS/'stage3/placement/data').exists():
        pytest.skip('raw policy evidence is unavailable')
    return policy_cohort()


def test_independent_objects_remain_separate_in_all_five_seeds(runs):
    for seed in range(1,6):
        paths=intervals(runs[9,'oracle',seed][2])
        assert ('benchmark',9) not in paths
        assert len(paths['benchmark',10])==1
        assert len(paths['benchmark',11])==1
        assert all(start<end for moves in paths.values() for start,end,_,_ in moves)


def test_completed_actions_and_static_placements_across_seeds(runs):
    for seed in range(1,6):
        assert not intervals(runs[12,'static',seed][2])
        assert not intervals(runs[12,'fixed-oracle',seed][2])
        # intervals() reconciles completed operation IDs with policy actions.
        for scenario in (12,17):
            for policy in ('reactive-free','reactive-aware','proactive-free','proactive-aware'):
                paths=intervals(runs[scenario,policy,seed][2])
                assert all(start<end and source!=target for moves in paths.values()
                           for start,end,source,target in moves)
