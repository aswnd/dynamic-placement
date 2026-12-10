from datetime import datetime, timezone

import pytest

from recovery_diagnostic import gateway_end, unique_events


def test_gateway_completion_uses_duration_not_coarse_log_time():
    record = {'StartUTC': '2026-10-25T15:37:47.104170923Z', 'Duration': 8607883,
              'time': '2026-10-25T15:37:47Z'}
    expected = datetime(2026, 10, 25, 15, 37, 47, 112778, tzinfo=timezone.utc)
    assert abs((gateway_end(record)-expected).total_seconds()) < 0.000002


def test_request_join_rejects_ambiguous_execution():
    row = dict(event='object_execution', phase='end', request_id='same')
    with pytest.raises(ValueError, match='duplicate'):
        unique_events([row, row], 'object_execution', 'end')


def test_request_join_ignores_other_phases_and_absent_ids():
    rows = [dict(event='object_execution',phase='start',request_id='one'),
            dict(event='object_execution',phase='end',request_id='one'),
            dict(event='object_execution',phase='end',request_id='')]
    assert unique_events(rows,'object_execution','end') == {'one':rows[1]}
