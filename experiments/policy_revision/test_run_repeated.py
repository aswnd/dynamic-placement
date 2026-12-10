import json
from collections import Counter
from pathlib import Path

import pytest
import yaml

from experiments.policy_revision import run_repeated as followup


def inventory(tmp_path: Path) -> tuple[Path, list[str]]:
    path = tmp_path / "vms.yaml"
    machines = [f"192.0.2.{number}" for number in range(1, 11)]
    path.write_text(yaml.safe_dump({"vms": machines}))
    return path, machines


def test_policy_campaign_uses_thesis_oracle_setup(monkeypatch):
    calls = []
    monkeypatch.setattr(
        followup, "plan",
        lambda path, resolution, **kwargs: calls.append((path, resolution, kwargs)) or {},
    )
    followup.dynamic_plan("scenario.yaml", 0.02)
    assert calls == [("scenario.yaml", 0.02, {"preposition": True})]


def test_all_policy_variants_are_paired_and_assigned_to_one_of_ten_vms():
    machines = [f"192.0.2.{number}" for number in range(1, 11)]
    groups = followup.assignments(machines)
    runs = [run for group in groups.values() for run in group]
    assert len(runs) == len({run["name"] for run in runs}) == 630
    assert len([group for group in groups.values() if group]) == 10
    assert all(len(group) % 7 == 0 for group in groups.values())
    assert Counter(run["variant"] for run in runs) == {
        variant: 90 for variant in followup.revision.VARIANTS
    }
    for scenario, repetition in followup.blocks():
        owners = [
            host
            for host, group in groups.items()
            if any(
                run["scenario"] == scenario and run["repetition"] == repetition
                for run in group
            )
        ]
        assert len(owners) == 1
        block = [
            run
            for run in groups[owners[0]]
            if run["scenario"] == scenario and run["repetition"] == repetition
        ]
        assert {run["variant"] for run in block} == set(followup.revision.VARIANTS)
        assert {run["amplitude_noise"] for run in block} == {0.0}
        assert {run["phase_noise"] for run in block} == {0.0}


def test_ten_vm_dry_plan_and_two_shards_do_not_contact_vms(monkeypatch, tmp_path):
    path, machines = inventory(tmp_path)
    monkeypatch.setattr(followup, "RESULTS", tmp_path / "results")
    monkeypatch.setattr(followup, "archive", lambda: b"frozen source")
    monkeypatch.setattr(
        followup.revision, "archive_contents", lambda payload: payload
    )
    monkeypatch.setattr(
        followup, "remote", lambda *args, **kwargs: pytest.fail("dry-run contacted VM")
    )
    assert (
        followup.main(
            [
                "--inventory",
                str(path),
                "--batch-id",
                "followup",
                "--offset-base",
                "1234000",
            ]
        )
        == 0
    )
    batch = tmp_path / "results/followup"
    assert len(list((batch / "scripts").glob("*.sh"))) == 630
    assert len(list((batch / "shards").glob("*.sh"))) == 2
    assert "--source-archive" in (batch / "scripts/P3-11-r01-static.sh").read_text()
    original = json.loads((batch / "plan.json").read_text())
    assert original["movement_pricing"] == ["free", "demand-weighted"]
    selected = set()
    for number in range(1, 3):
        script = (batch / "shards" / f"shard-{number:02d}.sh").read_text()
        assert f"--shard {number}" in script
        assert "--source-archive" in script and "--offset-base 1234000" in script
        assert (
            followup.main(
                [
                    "--inventory",
                    str(path),
                    "--batch-id",
                    f"followup-shard-{number:02d}",
                    "--shard",
                    str(number),
                    "--offset-base",
                    "1234000",
                    "--source-archive",
                    str(batch / "source.tar.gz"),
                ]
            )
            == 0
        )
        shard = json.loads(
            (
                tmp_path / "results" / f"followup-shard-{number:02d}" / "plan.json"
            ).read_text()
        )
        assert list(shard["groups"]) == machines[(number - 1) * 5 : number * 5]
        names = {name for group in shard["groups"].values() for name in group}
        assert not names & selected
        selected |= names
    assert len(selected) == 630
    assert (
        followup.main(
            [
                "--inventory",
                str(path),
                "--only",
                "P3-15-r01-proactive-aware",
                "--host",
                machines[-1],
                "--batch-id",
                "single",
            ]
        )
        == 0
    )
    single = json.loads((tmp_path / "results/single/plan.json").read_text())
    assert single["groups"][machines[-1]] == ["P3-15-r01-proactive-aware"]
    assert sum(map(len, single["groups"].values())) == 1


def test_preparation_pairs_traces_and_records_movement_pricing(monkeypatch, tmp_path):
    transfers = []
    monkeypatch.setattr(
        followup,
        "remote",
        lambda host, known, command, *, data=None: transfers.append((command, data)),
    )
    monkeypatch.setattr(
        followup, "dynamic_plan", lambda path, resolution: {"paths": []}
    )

    def fixed(path):
        scenario = yaml.safe_load(path.read_text())
        scenario["workloads"][0]["object"]["placement_hint"] = "us"
        return scenario, {"cluster": "us"}

    monkeypatch.setattr(followup, "fixed_plan", fixed)
    runs = [
        run
        for run in followup.revision.runs_for(11, 2)
        if run["name"].startswith("P3-")
        and run["variant"]
        in {"static", "fixed-oracle", "reactive-aware", "proactive-free", "oracle"}
    ]
    (tmp_path / "source.tar.gz").write_bytes(b"frozen source")
    job = followup.prepare_vm("192.0.2.1", 2, runs, tmp_path, None, 1_000_000)
    entries = job["entries"]
    assert len({entry["object_id_offset"] for entry in entries}) == 5
    assert {entry["trace_seed"] for entry in entries} == {"policy-repeated-s11-r02"}
    assert {entry["movement_pricing"] for entry in entries} == {
        "free",
        "demand-weighted",
    }
    assert (
        next(entry for entry in entries if entry["run_id"].endswith("-r02-oracle"))[
            "oracle_plan"
        ]
        is not None
    )
    assert json.loads(transfers[-1][1])["runs"] == entries
    static_record = next(
        entry for entry in entries if entry["run_id"].endswith("-static")
    )
    assert (
        yaml.safe_load(
            (job["directory"] / static_record["run_id"] / "scenario.yaml").read_text()
        )["workloads"][0]["object"]["placement_hint"]
        == "eu"
    )
    fixed_record = next(entry for entry in entries if "fixed-oracle" in entry["run_id"])
    assert (
        yaml.safe_load(
            (job["directory"] / fixed_record["run_id"] / "scenario.yaml").read_text()
        )["workloads"][0]["object"]["placement_hint"]
        == "us"
    )


def test_retry_skips_completed_and_increments_object_ids(monkeypatch, tmp_path):
    path, _ = inventory(tmp_path)
    monkeypatch.setattr(followup, "RESULTS", tmp_path / "results")
    monkeypatch.setattr(followup, "archive", lambda: b"frozen source")
    monkeypatch.setattr(
        followup.revision, "archive_contents", lambda payload: payload
    )
    monkeypatch.setattr(followup, "remote", lambda *args, **kwargs: None)
    assert (
        followup.main(
            [
                "--inventory",
                str(path),
                "--batch-id",
                "followup",
                "--offset-base",
                "1234000",
            ]
        )
        == 0
    )
    frozen = tmp_path / "results/followup/source.tar.gz"
    args = [
        "--inventory",
        str(path),
        "--batch-id",
        "followup-shard-01",
        "--shard",
        "1",
        "--offset-base",
        "1234000",
        "--source-archive",
        str(frozen),
    ]
    assert followup.main(args) == 0
    original = tmp_path / "results/followup-shard-01"
    plan = json.loads((original / "plan.json").read_text())
    completed = next(iter(plan["groups"].values()))[0]
    manifest = original / "vm-01" / f"{original.name}-{completed}" / "manifest.json"
    manifest.parent.mkdir(parents=True)
    manifest.write_text(json.dumps({"name": completed, "status": "complete"}))
    monkeypatch.setattr(followup, "stage_images", lambda *args: None)
    monkeypatch.setattr(
        followup,
        "prepare_vm",
        lambda host, index, runs, batch, known, base: {
            "host": host,
            "directory": batch,
            "entries": [],
        },
    )
    monkeypatch.setattr(
        followup.revision,
        "execute_vm",
        lambda job, known: {
            "host": job["host"],
            "emulator_returncode": 0,
            "executions": [],
        },
    )
    assert followup.main(args + ["--execute"]) == 1
    retry = json.loads(
        (tmp_path / "results/followup-shard-01-retry-01/plan.json").read_text()
    )
    assert retry["offset_base"] == 1234000 + 10_000_000
    assert completed not in {
        name for names in retry["groups"].values() for name in names
    }
    assert (
        sum(map(len, retry["groups"].values()))
        == sum(map(len, plan["groups"].values())) - 1
    )
    monkeypatch.setattr(followup, "archive", lambda: b"changed source")
    with pytest.raises(SystemExit) as error:
        followup.main(args + ["--execute"])
    assert error.value.code == 2
    assert not (tmp_path / "results/followup-shard-01-retry-02").exists()
