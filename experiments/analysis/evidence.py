from __future__ import annotations

import csv
import itertools
import json
from functools import lru_cache
from pathlib import Path, PurePosixPath

ROOT = Path(__file__).resolve().parents[2]
RESULTS = ROOT / 'results'


@lru_cache(maxsize=None)
def collection(directory):
    directory = Path(directory)
    return json.loads((directory / 'collection.json').read_text())


class ArtifactPath:
    def __init__(self, directory, observation, role=''):
        self.directory = Path(directory)
        self.observation = observation
        self.role = PurePosixPath(role)

    def __truediv__(self, name):
        return ArtifactPath(self.directory, self.observation, self.role / name)

    @property
    def name(self):
        return self.role.name if str(self.role) != '.' else self.observation['id']

    @property
    def parent(self):
        return ArtifactPath(self.directory, self.observation, self.role.parent)

    @property
    def suffix(self):
        return self.role.suffix

    def with_name(self, name):
        return self.parent / name

    def __str__(self):
        base = self.directory.relative_to(ROOT) if self.directory.is_relative_to(ROOT) else self.directory
        return f'{base}#{self.observation["id"]}/{self.role}'

    def __lt__(self, other):
        return str(self) < str(other)

    def __fspath__(self):
        return str(self.physical)

    @property
    def physical(self):
        entry = self.observation['files'].get(str(self.role))
        if entry is None:
            raise FileNotFoundError(str(self))
        return self.directory / entry['file']

    def resolve(self):
        return self.physical.resolve()

    def open(self, mode='r', *args, **kwargs):
        if any(c in mode for c in 'wax+'):
            raise ValueError('Experiment evidence is read only')
        return self.physical.open(mode, *args, **kwargs)

    def read_text(self, *args, **kwargs):
        return self.physical.read_text(*args, **kwargs)

    def read_bytes(self):
        return self.physical.read_bytes()

    def is_file(self):
        return str(self.role) in self.observation['files'] and self.physical.is_file()

    def is_dir(self):
        prefix = '' if str(self.role) == '.' else str(self.role) + '/'
        return any(k.startswith(prefix) for k in self.observation['files'])

    def exists(self):
        return self.is_file() or self.is_dir()

    def glob(self, pattern):
        prefix = '' if str(self.role) == '.' else str(self.role) + '/'
        for role in sorted(self.observation['files']):
            if not role.startswith(prefix):
                continue
            relative = role[len(prefix):]
            # PurePath.match is suffix-based, so also constrain path depth.
            if PurePosixPath(relative).match(pattern) and ('**' in pattern or len(PurePosixPath(relative).parts) == len(PurePosixPath(pattern).parts)):
                yield ArtifactPath(self.directory, self.observation, role)

    def rglob(self, pattern):
        prefix = '' if str(self.role) == '.' else str(self.role) + '/'
        for role in sorted(self.observation['files']):
            if role.startswith(prefix) and PurePosixPath(role[len(prefix):]).match(pattern):
                yield ArtifactPath(self.directory, self.observation, role)


def observations(directory):
    directory = Path(directory)
    for observation in collection(directory)['observations']:
        yield ArtifactPath(directory, observation)


def catalog():
    with (RESULTS / 'catalog.csv').open(newline='') as handle:
        return list(csv.DictReader(handle))


def evidence(entry):
    directory = ROOT / entry['collection']
    matches = [o for o in collection(directory)['observations'] if o['id'] == entry['observation']]
    if len(matches) != 1:
        raise ValueError(f'Unknown or ambiguous observation: {entry}')
    return ArtifactPath(directory, matches[0])


def measurement(directory):
    m = directory.observation['manifest']
    if m.get('status') != 'complete':
        raise ValueError(f'Incomplete observation: {directory}')
    if not json.loads((directory / 'audit.json').read_text()).get('passed'):
        raise ValueError(f'Audit failed: {directory}')
    if not (directory / 'invariant.txt').read_text().startswith('PASS:'):
        raise ValueError(f'Invariant check failed: {directory}')
    values = json.loads((directory / 'request-latency.json').read_text())
    offers = values['offered_requests']
    if offers <= 0:
        raise ValueError(f'No offers: {directory}')
    return m, {
        'mean_latency_ms_per_offered_request': values['mean_latency_seconds_per_offered_request'] * 1000,
        'fraction_above_250ms': values['above_250ms'] / offers,
        'fraction_above_1s': values['above_1s'] / offers,
    }, directory


def policy_cohort(directory=None):
    from experiments.analysis.stage3_repeated import SCENARIOS, POLICIES, SEEDS
    selected = {}
    for path in observations(directory if directory is not None else RESULTS / 'stage3/placement'):
        m, metrics, _ = measurement(path)
        key = m['scenario'], m['variant'], m['repetition']
        if key in selected:
            raise ValueError(f'Duplicate observation {key}')
        selected[key] = m, metrics, path
        if m['variant'] == 'oracle':
            if m.get('setup_policy') != 'relocate_after_configuration':
                raise ValueError('Oracle must include setup placement')
            plan = json.loads((path / 'oracle-plan.json').read_text())
            evaluation = json.loads((path / 'runs' / m['run_id'] / 'oracle-evaluation.json').read_text())
            if evaluation['plan'] != plan or any(r['returncode'] for r in evaluation['relocations']):
                raise ValueError('Oracle execution differs from plan')
            if len(evaluation['relocations']) != sum(len(p['moves']) + len(p['setup_moves']) for p in plan['paths']):
                raise ValueError('Incomplete oracle relocations')
    if set(selected) != set(itertools.product(SCENARIOS, POLICIES, SEEDS)):
        raise ValueError('Expected all 630 policy observations')
    for s in SCENARIOS:
        if len({(selected[s,p,r][2] / 'source-scenario.yaml').read_bytes() for p in POLICIES for r in SEEDS}) != 1:
            raise ValueError('Scenario changes across policy observations')
        for r in SEEDS:
            block = [selected[s,p,r][0] for p in POLICIES]
            for field in ('trace_seed', 'vm'):
                if len({m[field] for m in block}) != 1:
                    raise ValueError(f'Unpaired {field}: {s}, {r}')
        if len({selected[s,'static',r][0]['trace_seed'] for r in SEEDS}) != 5:
            raise ValueError('Expected five distinct request seeds')
    return selected


def forecast_cohort(references):
    from experiments.analysis.forecast_repeated import SCENARIOS, POLICIES, ERRORS, SEEDS
    selected = {}
    for path in observations(RESULTS / 'stage3/forecast'):
        m, metrics, _ = measurement(path)
        key = m['scenario'], m['variant'], m['amplitude_noise'], m['phase_noise'], m['repetition']
        if key in selected:
            raise ValueError(f'Duplicate forecast observation {key}')
        ref, _, reference_path = references[m['scenario'], m['variant'], m['repetition']]
        if (path / 'source-scenario.yaml').read_bytes() != (reference_path / 'source-scenario.yaml').read_bytes():
            raise ValueError(f'Unpaired forecast scenario: {key}')
        for field in ('trace_seed', 'vm'):
            if m[field] != ref[field]:
                raise ValueError(f'Unpaired forecast {field}: {key}')
        selected[key] = m, metrics, path
    if set(selected) != {(s,p,a,b,r) for s,p,(a,b),r in itertools.product(SCENARIOS,POLICIES,ERRORS,SEEDS)}:
        raise ValueError('Expected all 400 forecast observations')
    return selected
