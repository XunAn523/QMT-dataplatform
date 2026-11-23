from pathlib import Path
import json,multiprocessing as mp,time,struct
import pytest
from realtime.split_runtime.latest_book_slots import SlotWriter,SlotReader,locked,HEADER

SYMBOLS=('600900.SH','000333.SZ','688981.SH');EPOCH='host:123';BOOT='a'*32
def writer(root):return SlotWriter(symbols=SYMBOLS,book_epoch=EPOCH,producer_boot_epoch=BOOT,test_root=root)
def reader(w,root):return SlotReader(w.descriptor,symbols=SYMBOLS,producer_boot_epoch=BOOT,test_root=root)

def test_latest_per_stock_is_bounded_and_unchanged_versions_are_not_copied(tmp_path):
    root=tmp_path/'slots';w=writer(root);r=reader(w,root)
    try:
        for seq in range(1,101):
            for symbol in SYMBOLS:w.offer(symbol,seq,b'h',str(seq).encode())
        values=r.read();assert len(values)==3 and {v[3] for v in values}=={b'100'}
        assert not r.read() and w.stats['unread_overwrites']==297
        assert len(w.pending)==0 and len(w.dirty)<=3 and w.metrics()['mapping_bytes']<1024**2
        with pytest.raises(RuntimeError,match='one Book slot reader'):reader(w,root)
        r.close();r=reader(w,root);assert len(r.read())==3
        with pytest.raises(ValueError):w.offer('unknown',101,b'h',b'body')
        with pytest.raises(ValueError):w.offer(SYMBOLS[0],101,b'h',b'x'*65536)
    finally:r.close();w.close()
    assert not list(root.glob('book-*.shm'))

def test_stopping_a_read_batch_does_not_ack_unprocessed_stocks(tmp_path):
    root=tmp_path/'slots';w=writer(root);r=reader(w,root)
    try:
        for symbol in SYMBOLS:w.offer(symbol,1,b'h',b'body')
        batch=r.iter_read();assert next(batch)[0]==SYMBOLS[0];batch.close()
        assert set(r.last)=={SYMBOLS[0]}
        assert {v[0] for v in r.read()}==set(SYMBOLS[1:])
        with pytest.raises(RuntimeError):writer(root)
    finally:r.close();w.close()

def test_recognized_orphan_mapping_is_removed_only_under_exclusive_writer_lease(tmp_path):
    root=tmp_path/'slots';w=writer(root);old_path=w.path;body=old_path.read_bytes();w.close()
    old_path.write_bytes(body)
    replacement=writer(root)
    try:assert not old_path.exists() and replacement.path.exists()
    finally:replacement.close()

def test_descriptor_limits_are_checked_before_mapping(tmp_path):
    root=tmp_path/'slots';w=writer(root)
    try:
        for patch in ({'nonce':'../escape'},{'size':2**40},{'symbols':['unknown']},{'producer_boot_epoch':'wrong'}):
            with pytest.raises(ValueError):SlotReader(dict(w.descriptor,**patch),symbols=SYMBOLS,producer_boot_epoch=BOOT,test_root=root)
        r=reader(w,root);r.close()  # Failed attach paths released the single reader claim.
    finally:w.close()

def _producer(root,descriptor,commands,replies):
    w=writer(root);descriptor.put(w.descriptor)
    try:
        while True:
            command=commands.get(timeout=20)
            if command=='quit':return
            if command=='burst':
                for seq in range(1,201):
                    for symbol in SYMBOLS:w.offer(symbol,seq,str(seq).encode(),bytes([seq%256])*4096)
                replies.put(w.metrics())
            elif command=='flush':w.flush(limit=10,budget_ns=10**8);replies.put(w.metrics())
    finally:w.close()

def test_paused_reader_does_not_block_writer_or_other_stock_and_latest_survives(tmp_path):
    ctx=mp.get_context('spawn');root=str(tmp_path/'slots');q=ctx.Queue();commands=ctx.Queue();replies=ctx.Queue()
    p=ctx.Process(target=_producer,args=(root,q,commands,replies));p.start();r=None
    try:
        d=q.get(timeout=10);r=SlotReader(d,symbols=SYMBOLS,producer_boot_epoch=BOOT,test_root=root)
        with locked(r.fd,HEADER) as acquired:
            assert acquired;commands.put('burst');stats=replies.get(timeout=10)
            assert stats['offered']==600 and stats['pending']==1 and stats['contended']>=200
            assert stats['pending_replaced']==199
            values=r.read();assert {v[0] for v in values}==set(SYMBOLS[1:])
        commands.put('flush');assert replies.get(timeout=5)['pending']==0
        values=r.read();assert values[0][0]==SYMBOLS[0] and values[0][1]==200
        assert values[0][2]==b'200' and values[0][3]==bytes([200])*4096
    finally:
        if r:r.close()
        commands.put('quit');p.join(timeout=10)
        if p.is_alive():p.terminate();p.join()
    assert p.exitcode==0 and not list(Path(root).glob('book-*.shm'))

def _racing_writer(root,q,go,done,release):
    w=writer(root);q.put(w.descriptor)
    try:
        assert go.wait(10)
        for seq in range(1,3001):
            for symbol in SYMBOLS:w.offer(symbol,seq,struct.pack('!Q',seq),struct.pack('!Q',seq)*128)
        until=time.monotonic()+10
        while w.pending and time.monotonic()<until:w.flush(limit=3,budget_ns=1000000)
        assert not w.pending;done.set();assert release.wait(10)
    finally:w.close()

def test_cross_process_copies_never_mix_versions(tmp_path):
    ctx=mp.get_context('spawn');root=str(tmp_path/'slots');q=ctx.Queue();go=ctx.Event();done=ctx.Event();release=ctx.Event()
    p=ctx.Process(target=_racing_writer,args=(root,q,go,done,release));p.start();r=None;last={};count=0
    try:
        r=SlotReader(q.get(timeout=10),symbols=SYMBOLS,producer_boot_epoch=BOOT,test_root=root);go.set();until=time.monotonic()+15
        while time.monotonic()<until:
            for symbol,seq,h,b,*_ in r.read():
                assert seq>last.get(symbol,0) and h==struct.pack('!Q',seq) and b==h*128
                last[symbol]=seq;count+=1
            if done.is_set() and last==dict.fromkeys(SYMBOLS,3000):break
        assert count and last==dict.fromkeys(SYMBOLS,3000)
    finally:
        release.set()
        if r:r.close()
        p.join(timeout=10)
        if p.is_alive():p.terminate();p.join()
    assert p.exitcode==0
