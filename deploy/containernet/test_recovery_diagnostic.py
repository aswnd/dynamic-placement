import json
from types import SimpleNamespace
from datetime import datetime, timezone

import pytest
from deploy.containernet import emulate, recovery_diagnostic as diagnostic


def test_probe_is_standalone_valid_python():
    code = diagnostic.PROBE.replace('TARGET', repr('10.10.2.14:9090')).replace('DURATION', '90').replace('OBJECT_ID', '1600')
    compile(code, '<probe>', 'exec')
    assert 'gevent' not in code


def test_unpause_even_when_wait_fails(tmp_path, monkeypatch):
    scenario = tmp_path / 'scenario.yaml'
    scenario.write_text('name: test\nworkloads: [{object: {id: 1600}}]\n')
    (tmp_path / 'node-fsn').mkdir()
    (tmp_path / 'node-fsn/service.log').write_text(json.dumps(dict(event='object_execution', phase='end', outcome='ok', object_id=1600, object_epoch=1))+'\n')
    args=SimpleNamespace(start_at=datetime.now(timezone.utc).isoformat(), scenario=scenario, object_id_offset=0, recovery_pause_seconds=30)
    commands=[]
    def sleep(seconds):
        if seconds == 30: raise RuntimeError('injected wait failure')
    monkeypatch.setattr(diagnostic.time, 'sleep', sleep)
    monkeypatch.setattr(diagnostic.subprocess, 'run', lambda command, **kw: commands.append(command))
    monkeypatch.setattr(diagnostic.subprocess, 'Popen', lambda *args, **kw: SimpleNamespace())
    with pytest.raises(RuntimeError, match='injected'):
        diagnostic.run(args, emulate.addresses(), tmp_path)
    assert commands == [['docker','pause','mn.node-fsn'], ['docker','unpause','mn.node-fsn']]
    assert 'unpause_confirmed' in json.loads((tmp_path/'fault.json').read_text())
