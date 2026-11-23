from decimal import Decimal
import json

import pytest

from ..importer.amount_precision_inventory import dimensions, profile
from ..contracts.common import sha256_file
from .test_backfill_pipeline import setup


@pytest.mark.parametrize('value, expected', [
    ('123.45000000', (3,2)), ('144502732.00000003', (9,8)),
    ('0.0000000000000001',(0,16)), ('1000000000000',(13,0)),
    ('123456789012345678901234567890.123456789', (30,9)), ('0',(0,0))])
def test_lossless_dimensions(value, expected):
    number, integer, scale = dimensions(value)
    assert number == Decimal(value)
    assert (integer, scale) == expected


@pytest.mark.parametrize('value',['NaN','Infinity','-1'])
def test_invalid_amount(value):
    with pytest.raises(ValueError):
        dimensions(value)


def test_readonly_profile_checks_source_hash(tmp_path):
    ready, _ = setup(tmp_path)
    control = tmp_path/'control.json'
    control.write_text(json.dumps({'status':'TRANSFER_FINISHED','deliveries':[
        {'run_id':ready.name,'manifest_sha256':sha256_file(ready/'manifest.json')}],
        'exceptions':[]}))
    before = {f.name:sha256_file(f) for f in ready.iterdir()}
    result = profile(control, ready.parent, tmp_path/'absent.json')
    assert result['amount_rows'] == 954
    assert result['rows_outside_decimal_38_16'] == 0
    assert result['outside_old_contract'] == []
    assert before == {f.name:sha256_file(f) for f in ready.iterdir()}
    f = next(ready.glob('*.parquet'))
    f.write_bytes(f.read_bytes()+b'tamper')
    with pytest.raises(ValueError,match='checksum'):
        profile(control, ready.parent, tmp_path/'absent.json')
