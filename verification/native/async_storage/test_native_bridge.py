import asyncio
from dataclasses import replace
from hashlib import sha256
import os
from pathlib import Path
import struct
import threading

import pytest
from realtime.async_storage.native import Configuration, Library, NativeJournal
from realtime.async_storage.metadata import Backpressure, Conflict, Unavailable

ROOT=Path(__file__).resolve().parents[3]
DLL=Path(os.environ.get('QMT_STORAGE_DLL',ROOT/'build/native-storage-windows-release/Release/qmt-storage.dll'))
RUNTIME_DIRECTORY=(os.add_dll_directory(os.environ['QMT_STORAGE_RUNTIME_DIR'])
                   if os.name=='nt' and os.environ.get('QMT_STORAGE_RUNTIME_DIR') else None)
SMALL=Configuration(max_payload=4096,segment_bytes=8192,pool_bytes=2*1024*1024,queue_bytes=1024*1024,
                    queue_items=16,control_reserve=4,max_log_bytes=65536,max_records=256)


def test_binary_append_read_and_independent_file_hash(tmp_path):
    async def run():
        root=tmp_path/'日志'
        journal=NativeJournal(Library(DLL),root,SMALL)
        body=b'\0'+bytes(range(256))*3
        try:
            result=await journal.append('1'*32,body)
            assert (await journal.read('1'*32,len(body)))['payload']==body
            path=root/f"segment-{result['segment']:020}.qjl"
            with path.open('rb') as f:
                f.seek(result['offset']);frame=f.read(result['size'])
            assert frame[:8]==b'QMTJNL01' and frame[-48:-40]==b'QMTEND01'
            assert frame[128:-48]==body and sha256(body).digest()==frame[64:96]
            assert sha256(frame[:-48]).digest()==frame[-32:]
            assert struct.unpack_from('<Q',frame,len(frame)-40)[0]==result['sequence']
            assert struct.unpack_from('<Q',frame,16)[0]==result['sequence']==1
        finally:await journal.close()
        offline=NativeJournal(Library(DLL),root,replace(SMALL,recovery_only=1))
        try:
            assert offline.inspect('1'*32)==result
            assert offline.inspect('2'*32) is None
        finally:await offline.close()
    asyncio.run(run())


def test_exact_retry_conflict_and_duplicate_owner(tmp_path):
    async def run():
        lib=Library(DLL);j=NativeJournal(lib,tmp_path/'journal',SMALL)
        try:
            with pytest.raises(Unavailable):NativeJournal(lib,tmp_path/'journal',SMALL)
            first=await j.append('1'*32,b'first')
            assert await j.append('1'*32,b'first')==first
            with pytest.raises(Conflict):await j.append('1'*32,b'changed')
            assert (await j.read('1'*32,5))['payload']==b'first'
        finally:await j.close()
    asyncio.run(run())


def test_capacity_controls_and_joined_close(tmp_path):
    async def run():
        j=NativeJournal(Library(DLL),tmp_path/'journal',SMALL)
        futures=[j.try_append(f'{i:032x}',b'x') for i in range(1,13)]
        with pytest.raises(Backpressure):j.try_append('a'*32,b'x')
        futures.extend(j.try_append(f'{i:032x}',b'x',control=True) for i in range(13,17))
        with pytest.raises(Backpressure):j.try_append('b'*32,b'x',control=True)
        await j.close()
        results=await asyncio.gather(*futures)
        assert [v['sequence'] for v in results]==list(range(1,17))
        assert j.bytes==0 and not j.pending and j.handle is None
    asyncio.run(run())


def test_cancelled_wait_does_not_release_read_buffer_early(tmp_path):
    async def run():
        j=NativeJournal(Library(DLL),tmp_path/'journal',SMALL)
        try:
            await j.append('1'*32,b'hello')
            future=j.try_read('1'*32,5)
            future.cancel()
            while j.pending:await asyncio.sleep(.001)
            assert j.failed is None
            assert (await j.read('1'*32,5))['payload']==b'hello'
        finally:await j.close()
    asyncio.run(run())


def test_endpoint_owner_and_bounds(tmp_path):
    async def run():
        j=NativeJournal(Library(DLL),tmp_path/'journal',SMALL)
        try:
            for key in ('0'*32,'G'*32,'1'):
                with pytest.raises(ValueError):j.try_append(key,b'x')
            with pytest.raises(ValueError):j.try_append('1'*32,b'x'*4097)
            with pytest.raises(ValueError):j.try_append('1'*32,bytearray(b'x'))
            def wrong():
                async def apply():
                    with pytest.raises(Unavailable):j.try_append('1'*32,b'x')
                asyncio.run(apply())
            await asyncio.to_thread(wrong)
            await j.append('1'*32,b'x')
        finally:await j.close()
    asyncio.run(run())


def test_repeated_close_cancellation_retains_native_owner(tmp_path):
    async def run():
        lib=Library(DLL); real_close=lib.close
        entered=threading.Event();release=threading.Event()
        def held(handle):
            entered.set();release.wait(5)
            return real_close(handle)
        lib.close=held
        j=NativeJournal(lib,tmp_path/'journal',SMALL)
        await j.append('1'*32,b'hello')
        read=j.try_read('1'*32,5)
        closing=asyncio.create_task(j.close())
        try:
            while not entered.is_set():await asyncio.sleep(.001)
            for _ in range(3):
                closing.cancel();await asyncio.sleep(.005)
                assert not closing.done() and j.handle is not None
        finally:release.set()
        with pytest.raises(asyncio.CancelledError):await closing
        assert j.handle is None and not j.pending and j.bytes==0
        assert (await read)['payload']==b'hello'
        reopened=NativeJournal(Library(DLL),tmp_path/'journal',replace(SMALL,recovery_only=1))
        try:assert reopened.inspect('1'*32)['sequence']==1
        finally:await reopened.close()
    asyncio.run(run())


def test_close_cancellation_while_poller_unwinds_still_destroys(tmp_path):
    async def run():
        j=NativeJournal(Library(DLL),tmp_path/'journal',SMALL)
        await j.append('1'*32,b'durable')
        j.poller.cancel();await asyncio.gather(j.poller,return_exceptions=True)
        entered=asyncio.Event();unwinding=asyncio.Event();release=asyncio.Event()
        async def poller():
            entered.set()
            try:await asyncio.Event().wait()
            finally:
                unwinding.set();await release.wait()
        j.poller=asyncio.create_task(poller());await entered.wait()
        closing=asyncio.create_task(j.close())
        await unwinding.wait()
        try:
            for _ in range(3):
                closing.cancel();await asyncio.sleep(.005)
                assert not closing.done() and j.handle is not None
        finally:release.set()
        with pytest.raises(asyncio.CancelledError):await closing
        assert j.handle is None and not j.pending
        reopened=NativeJournal(Library(DLL),tmp_path/'journal',SMALL)
        try:assert (await reopened.read('1'*32,7))['payload']==b'durable'
        finally:await reopened.close()
    asyncio.run(run())
