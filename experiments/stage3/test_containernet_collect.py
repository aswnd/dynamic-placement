import io
import tarfile
from pathlib import Path

from experiments.stage3 import run_containernet_row as row


def test_collects_both_objects_without_copying_databases(
    monkeypatch, tmp_path: Path
) -> None:
    captured = []

    def remote(_host, _known_hosts, command):
        captured.append(command)
        buffer = io.BytesIO()
        with tarfile.open(fileobj=buffer, mode="w:gz") as archive:
            payload = b"{}"
            info = tarfile.TarInfo("oracle-evaluation.json")
            info.size = len(payload)
            archive.addfile(info, io.BytesIO(payload))
        return buffer.getvalue()

    monkeypatch.setattr(row, "remote", remote)
    row.collect(
        "vm",
        None,
        "/data",
        tmp_path,
        "run",
        {
            "name": "scenario",
            "workloads": [
                {"object": {"id": 11}},
                {"object": {"id": 47}},
            ],
        },
        300,
        "oracle",
    )
    assert "audit-311.json" in captured[0]
    assert "audit-347.json" in captured[0]
    assert "oracle-evaluation.json" in captured[0]
    assert "postgres" not in captured[0]
    assert (tmp_path / "oracle-evaluation.json").is_file()
