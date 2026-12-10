from pathlib import Path

import pytest

from experiments.stage3 import analysis


def test_complete_artifacts_override_locust_request_failure_exit(tmp_path: Path):
    scenario = """version: 1
name: test
description: test
duration: 1s
workloads:
  - name: benchmark
    object: {kind: benchmark, id: 1, placement_hint: eu}
    methods: {read: 1, write: 0}
    initial_state_size: 0
    mutation_size: 0
    regions:
      eu: [{at: 0s, rps: 1}]
      us: [{at: 0s, rps: 1}]
      ap: [{at: 0s, rps: 1}]
"""
    samples = []
    for region in analysis.REGIONS:
        directory = tmp_path / region
        directory.mkdir()
        sample = directory / "samples.csv"
        sample.write_text("status\nOK\n")
        sample.with_name("intervals.csv").write_text("second\n")
        sample.with_name("metadata.json").write_text("{}\n")
        samples.append(sample)
    statuses = {f"loadgen-{region}": 1 for region in analysis.REGIONS}
    analysis.validate_generator_artifacts(samples, scenario, statuses)
    samples[0].write_text("status\n")
    with pytest.raises(analysis.Inconclusive, match="process status 1"):
        analysis.validate_generator_artifacts(samples, scenario, statuses)
    samples[0].write_text("status\nCLIENT_VALIDATION_ERROR\n")
    with pytest.raises(analysis.CorrectnessFailure):
        analysis.validate_generator_artifacts(samples, scenario, statuses)
