import time
from threading import Event
from realtime.split_runtime.owner_latest_io import OwnerLatestIO

def test_owner_can_replace_latest_while_old_write_waits_without_taking_lock():
    entered=Event();release=Event();written=[]
    def operation(key,body):
        written.append(body)
        if body==b'old':entered.set();release.wait(2)
        return 'CONFIRMED'
    io=OwnerLatestIO(operation,encoded_operation=True,max_items=8,max_bytes=1000)
    try:
        assert io.offer_encoded('s',b'old');io.flush();assert entered.wait(1)
        assert io.offer_encoded('s',b'middle') and io.offer_encoded('s',b'latest')
        assert io.pending['s']==b'latest' and io.coalesced==1
        release.set();until=time.monotonic()+2
        while b'latest' not in written:
            assert time.monotonic()<until
            io.results();time.sleep(.005)
        assert written==[b'old',b'latest']
    finally:release.set();io.close()

def test_owner_staging_and_inner_reservations_share_the_original_budget():
    io=OwnerLatestIO(lambda *args:'CONFIRMED',max_items=10,max_bytes=1000)
    try:
        assert io.byte_limit+io.io._max_bytes==1000
        assert io.limit+io.io._max_items==10 and io.io._reserve_inflight
        assert not io.offer_encoded('s',b'x'*501)
        assert io.offer_encoded('s',b'x'*500)
        assert not io.offer_encoded('other',b'x')
    finally:io.close()
