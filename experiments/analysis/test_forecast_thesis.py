import json
import pytest

from experiments.analysis.forecast_thesis import sequence, verify_measurements


def test_raw_request_check_penalizes_failures(tmp_path):
    samples = tmp_path/'results/scenario/eu/run/samples.csv'
    samples.parent.mkdir(parents=True)
    samples.write_text('status,latency_ms\nOK,10\nREJECTED,1\n')
    summary = dict(offered_requests=2, mean_latency_seconds_per_offered_request=15.005,
                   above_250ms=1, above_1s=1)
    target = tmp_path/'request-latency.json'
    target.write_text(json.dumps(summary))
    verify_measurements(tmp_path)
    summary['mean_latency_seconds_per_offered_request'] = .0055
    target.write_text(json.dumps(summary))
    with pytest.raises(ValueError, match='latency mean mismatch'):
        verify_measurements(tmp_path)


def test_destination_sequence_uses_completed_actions_in_time_order(tmp_path):
    (tmp_path/'policy-relocations.csv').write_text(
        'status,action_time,current_cluster_id,candidate_cluster_id\n'
        'complete,2026-10-25T12:00:02Z,us,eu\n'
        'action_skipped,2026-10-25T12:00:00Z,eu,ap\n'
        'complete,2026-10-25T12:00:01Z,eu,us\n')
    assert sequence(tmp_path) == (('eu','us'), ('us','eu'))
