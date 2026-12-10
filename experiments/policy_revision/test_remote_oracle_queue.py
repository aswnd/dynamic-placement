from datetime import datetime, timezone
import os

import pytest

from experiments.policy_revision.remote_oracle_queue import emulator_command, wait_for_predecessor


def test_waits_for_predecessor_exit_without_local_collector(tmp_path):
    (tmp_path / 'detached.pid').write_text(str(os.getpid()))
    waits = []
    def finish(seconds):
        waits.append(seconds)
        (tmp_path / 'detached.exit').write_text('0')
    wait_for_predecessor(tmp_path, pause=finish)
    assert waits == [15]
    (tmp_path / 'detached.exit').write_text('1')
    with pytest.raises(RuntimeError, match='predecessor failed'):
        wait_for_predecessor(tmp_path)


def test_start_is_chosen_after_predecessor_not_at_staging():
    config = dict(topology='/data', entries=[dict(scenario='/scenario',run_id='run',
        object_id_offset=1200,trace_seed='paired-seed')])
    command = emulator_command(config, datetime(2026,10,26,10,0,tzinfo=timezone.utc))
    assert command[command.index('--start-at')+1] == '2026-10-26T10:02:00Z'
    assert command[command.index('--object-id-offset')+1] == '1200'
    assert command[command.index('--trace-seed')+1] == 'paired-seed'
