import base64
import json
import subprocess
from experiments.policy_revision import ssh_detached as adapter


def test_only_emulator_queue_is_detached():
    assert adapter.topology('docker ps') is None
    command = 'cd /opt/master-thesis-containernet && python deploy/containernet/emulate.py --policy-plan /plan --data-dir /opt/master-thesis-containernet/results/run'
    assert adapter.topology(command).endswith('/results/run')


def test_detached_launch_is_idempotent_and_preserves_exit_code(tmp_path):
    command = "printf 'once\\n'; exit 7"
    # A nested shell ensures the explicit exit tests the command, not the wrapper.
    launch = adapter.launch_command("/bin/sh -c " + adapter.shlex.quote(command), str(tmp_path))
    subprocess.run(['/bin/sh','-c',launch],check=True)
    import time
    for _ in range(100):
        if (tmp_path/'detached.exit').exists(): break
        time.sleep(.01)
    subprocess.run(['/bin/sh','-c',launch],check=True)
    assert (tmp_path/'detached.exit').read_text().strip() == '7'
    assert (tmp_path/'detached.log').read_text() == 'once\n'
    result = subprocess.check_output(['/bin/sh','-c',adapter.poll_command(str(tmp_path),0)])
    state=json.loads(result)
    assert state['code'] == 7
    assert base64.b64decode(state['data']) == b'once\n'
    state=json.loads(subprocess.check_output(['/bin/sh','-c',adapter.poll_command(str(tmp_path),5)]))
    assert base64.b64decode(state['data']) == b''
