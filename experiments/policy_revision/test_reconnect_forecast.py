import json
import os
import subprocess
import sys
from types import SimpleNamespace
import pytest

from experiments.policy_revision.reconnect_forecast import existing_queue_command
from experiments.policy_revision import reconnect_forecast


def test_reconnect_requires_existing_live_or_finished_queue(tmp_path):
    (tmp_path / 'plan.json').write_text(json.dumps({'runs': []}))
    command = existing_queue_command(str(tmp_path))
    assert subprocess.run(['/bin/sh', '-c', command], capture_output=True).returncode != 0
    (tmp_path / 'detached.lock').mkdir()
    (tmp_path / 'detached.pid').write_text(str(os.getpid()))
    result = subprocess.run(['/bin/sh', '-c', command], capture_output=True, check=True)
    assert json.loads(result.stdout) == {'runs': []}

    (tmp_path / 'detached.pid').write_text('99999999')
    assert subprocess.run(['/bin/sh', '-c', command], capture_output=True).returncode != 0
    (tmp_path / 'detached.exit').write_text('0')
    result = subprocess.run(['/bin/sh', '-c', command], capture_output=True, check=True)
    assert json.loads(result.stdout) == {'runs': []}


def test_active_collector_blocks_reconnect_before_ssh(monkeypatch, tmp_path):
    (tmp_path / 'shard-01-status.json').write_text(json.dumps({'status': 'running', 'pid': 123}))
    monkeypatch.setattr(sys, 'argv', ['reconnect', str(tmp_path)])
    def check_process(command, **kwargs):
        assert command == ['ps', '-p', '123', '-o', 'command=']
        return SimpleNamespace(stdout='python experiments/policy_revision/run_forecast_repeated.py')
    monkeypatch.setattr(reconnect_forecast.subprocess, 'run', check_process)
    with pytest.raises(SystemExit) as error:
        reconnect_forecast.main()
    assert error.value.code == 2
