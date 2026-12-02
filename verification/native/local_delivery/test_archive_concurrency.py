"""A paused Parquet publication must not block independent durable receipts."""
from threading import Event, Thread

from realtime.fit_archive.local import LocalArchive
from realtime.fit_archive.records import gap, stream


def test_journal_can_commit_while_parquet_conversion_is_paused(tmp_path):
    entered,release,appended=Event(),Event(),Event()
    errors=[]
    def pause(point):
        if point=="parquet_before_publish":
            entered.set()
            if not release.wait(10):raise RuntimeError("test release deadline")
    local=LocalArchive(tmp_path/"archive",fault=pause)
    meta=stream("concurrent","0","2026-11-30","mock","native")
    first=local.append([gap(meta,1,1,"FIRST")])
    def convert():
        try:local.archive(first)
        except BaseException as exc:errors.append(exc)
    def append():
        try:
            local.append([gap(meta,2,2,"SECOND")]);appended.set()
        except BaseException as exc:errors.append(exc)
    conversion=Thread(target=convert);writer=Thread(target=append)
    conversion.start()
    try:
        assert entered.wait(5)
        writer.start()
        assert appended.wait(2),"Parquet conversion held the Journal receipt lock"
        with local.connection() as db:
            assert db.execute("SELECT durable FROM streams").fetchone()[0]==2
            assert db.execute("SELECT parquet_sha FROM batches WHERE id=?",(first,)).fetchone()[0] is None
    finally:
        release.set();conversion.join(10)
        if writer.ident:writer.join(10)
    assert not conversion.is_alive() and not writer.is_alive() and not errors,errors
    assert local.read_parquet(local.batches()[0])==[gap(meta,1,1,"FIRST")]


def test_parquet_pack_keeps_bounded_decoded_groups(tmp_path):
    local=LocalArchive(tmp_path/"archive")
    meta=stream("bounded","0","2026-11-30","mock","native")
    for n in range(1,9):local.append([gap(meta,n,n,"GROUP")])
    active=peak=0
    class Tracked(list):
        def __init__(self,rows):
            nonlocal active,peak
            super().__init__(rows);active+=1;peak=max(peak,active)
        def __del__(self):
            nonlocal active
            active-=1
    original=local.read_local
    local.read_local=lambda batch:Tracked(original(batch))
    assert local.archive_pending()==8
    assert active==0 and peak<=2,"whole-pack Python object graphs retained"
    assert [local.read_parquet(b)[0]["seq"] for b in local.batches()]==list(range(1,9))
