import pytest
from realtime.runtime.book_ownership import OwnerLease


def claim(root, owner="r0", previous=0, recovered=0, required=0):
    return OwnerLease(root, partition=0, owner=owner, route="a"*64,
                      expected_previous_epoch=previous,recovered_cursor=recovered,required_cursor=required)


def test_exclusive_owner_no_timeout_takeover_and_old_owner_fenced(tmp_path):
    first=claim(tmp_path)
    try:
        assert first.epoch == 1
        first.guard()
        with pytest.raises((OSError,RuntimeError)): claim(tmp_path,owner="r1")
        first.seal(checkpoint_cursor=10,checkpoint_sha256="b"*64)
    finally: first.close()
    with pytest.raises(RuntimeError): first.guard()
    with pytest.raises(ValueError,match="recovery"): claim(tmp_path,previous=1,recovered=9,required=10)
    second=claim(tmp_path,owner="r1",previous=1,recovered=10,required=10)
    assert second.epoch == 2
    second.close()


def test_wrong_epoch_and_route_refuse_reuse(tmp_path):
    first=claim(tmp_path); first.close()
    with pytest.raises(ValueError,match="epoch"): claim(tmp_path,previous=0)
    with pytest.raises(ValueError,match="route"):
        OwnerLease(tmp_path,partition=0,owner="r1",route="c"*64,
                   expected_previous_epoch=1,recovered_cursor=0,required_cursor=0)
