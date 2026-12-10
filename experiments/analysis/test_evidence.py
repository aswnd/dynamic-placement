import json

import pytest

from experiments.analysis.evidence import ArtifactPath


def test_indexed_samples_keep_region_and_metadata_association(tmp_path):
    from experiments.analysis.stage3_thesis import samples
    raw = tmp_path/'data';raw.mkdir()
    (raw/'requests.csv').write_text('object_id,scheduled_at_s,status,latency_ms\n103,5,OK,4\n103,6,UNAVAILABLE,1\n')
    (raw/'metadata.json').write_text(json.dumps({'actual_start_utc':'2026-10-24T00:00:02+00:00'}))
    observation={'id':'seed-1','files':{
        'results/scenario/us/traffic/samples.csv':{'file':'data/requests.csv'},
        'results/scenario/us/traffic/metadata.json':{'file':'data/metadata.json'},
    }}
    view=ArtifactPath(tmp_path,observation)
    assert list(samples(view,{'start_at':'2026-10-24T00:00:00+00:00','object_id_offset':100})) == [
        ('us',3,7.,'OK',4.),('us',3,8.,'UNAVAILABLE',30000.)]
    files=list((view/'results').glob('*/*/*/samples.csv'))
    assert len(files)==1 and files[0].parent.parent.name=='us'
    assert not list(view.glob('samples.csv'))
    assert len(list(view.rglob('samples.csv')))==1
    with pytest.raises(ValueError,match='read only'):
        files[0].open('w')


def test_missing_artifact_fails_instead_of_reading_another_observation(tmp_path):
    view=ArtifactPath(tmp_path,{'id':'seed-2','files':{}})
    assert not (view/'samples.csv').exists()
    with pytest.raises(FileNotFoundError):
        (view/'samples.csv').open()
