from copy import deepcopy
import pytest
from realtime.split_runtime.housekeeping import cleanup_receipt, validate_cleanup_receipt
from realtime.split_runtime.protocol import timestamp

DAY='2026-11-20';NOW=timestamp(DAY,15,40)
IDENTITY=dict(pid=123,release='a'*40,boot_id='boot-a',namespace='/owned/'+DAY)

def receipt():return cleanup_receipt(DAY,NOW,**IDENTITY)

def test_operational_cleanup_proof_does_not_bind_source_day():
    value=receipt();status=dict(day=None,ready=False,cleaned=True,housekeeping=value)
    assert validate_cleanup_receipt(value,day=DAY,now_ns=NOW+3_000_000_000,**IDENTITY)
    assert status['day'] is None and status['ready'] is False

@pytest.mark.parametrize('field,value',[('operational_day','2026-11-19'),('owner_pid',124),
    ('release','b'*40),('boot_id','boot-b'),('namespace','/other'),('state','RUNNING'),('sha256','0'*64)])
def test_wrong_cleanup_identity_or_digest_is_rejected(field,value):
    row=deepcopy(receipt());row[field]=value
    with pytest.raises(ValueError):validate_cleanup_receipt(row,day=DAY,now_ns=NOW+1,**IDENTITY)

def test_future_completion_and_missing_proof_are_rejected():
    with pytest.raises(ValueError):validate_cleanup_receipt(receipt(),day=DAY,now_ns=NOW-1,**IDENTITY)
    with pytest.raises(ValueError):validate_cleanup_receipt(None,day=DAY,now_ns=NOW,**IDENTITY)
