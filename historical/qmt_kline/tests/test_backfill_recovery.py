import pytest

from ..delivery.backfill_delivery_cli import prepare
from .test_backfill_pipeline import setup
from ..contracts.common import sha256_file


@pytest.mark.parametrize('state', ['sealed', 'unfinished', 'corrupt'])
def test_staging_resume(tmp_path, state):
    ready, _ = setup(tmp_path)
    output = ready.parent.parent
    staging = output/'staging'/ready.name
    ready.rename(staging)
    before = sha256_file(staging/'manifest.json')
    if state == 'unfinished':
        (staging/'manifest.sha256').unlink()
    elif state == 'corrupt':
        path = next(staging.glob('*.parquet'))
        path.write_bytes(path.read_bytes()+b'corrupt')
        with pytest.raises(ValueError):
            prepare(tmp_path/'probe'/'report.json', output)
        assert staging.exists() and not ready.exists()
        return
    assert prepare(tmp_path/'probe'/'report.json', output) == ready
    if state == 'sealed':
        assert sha256_file(ready/'manifest.json') == before
    else:
        assert len(list((output/'staging').glob('*.abandoned.*'))) == 1
