"""Real Windows subprocess faults, independently decoded durable files."""
import hashlib
import json
import os
from pathlib import Path
import queue
import struct
import subprocess
import threading
import time

import pytest

ROOT=Path(__file__).resolve().parents[3]
EXE=Path(os.environ.get('QMT_STORAGE_EXE',ROOT/'build/native-windows-release/Release/qmt-storage-probe.exe'))


class Client:
    def __init__(self,root,**options):
        self.process=subprocess.Popen([str(EXE)],stdin=subprocess.PIPE,stdout=subprocess.PIPE,stderr=subprocess.PIPE,
                                      encoding='utf-8',bufsize=1)
        self.messages=queue.Queue()
        def reader():
            for line in self.process.stdout:self.messages.put(line)
            self.messages.put(None)
        self.thread=threading.Thread(target=reader,daemon=True);self.thread.start()
        self.open=self.call(dict(op='open',root=str(root),**options),allow_error=True)
    def call(self,value,allow_error=False):
        self.process.stdin.write(json.dumps(value,ensure_ascii=True)+'\n');self.process.stdin.flush()
        line=self.messages.get(timeout=20)
        if line is None:raise RuntimeError('probe exited')
        value=json.loads(line)
        if not allow_error:assert value['error'] is None,value
        return value if allow_error else value['result']
    def append(self,i,payload='event',control=False):
        return self.call(dict(op='append',id=i,payload=payload,control=control))['admission']
    def wait(self,count=1):
        until=time.monotonic()+20;values=[]
        while len(values)<count:
            result=self.call(dict(op='poll'));values+=result['completions']
            if time.monotonic()>until:raise AssertionError('completion deadline')
            if len(values)<count:time.sleep(.002)
        return values
    def close(self):
        if self.process.poll() is None:
            self.process.stdin.close()
            try:self.process.wait(timeout=20)
            except subprocess.TimeoutExpired:self.process.kill();self.process.wait(timeout=5);raise
        self.thread.join(5)
        stderr=self.process.stderr.read()
        self.process.stdout.close();self.process.stderr.close()
        assert not stderr,stderr
    def __enter__(self):return self
    def __exit__(self,*_):self.close()


def independent_prefix(root):
    checkpoints=[]
    for p in root.glob('checkpoint-*.bin'):
        b=p.read_bytes();assert len(b)==4096 and b[:8]==b'QMTCKP01'
        assert hashlib.sha256(b[:96]+b[128:]).digest()==b[96:128]
        assert b[8:16]==struct.pack('<II',1,0) and not any(b[128:])
        generation,segment,offset,sequence,epoch,stream=struct.unpack_from('<6Q',b,16)
        checkpoints.append(dict(generation=generation,segment=segment,offset=offset,sequence=sequence,
                                epoch=epoch,stream=stream,last_hash=b[64:96]))
    cp=max(checkpoints,key=lambda c:c['generation']);records=[]
    for file in sorted(root.glob('segment-*.qjl')):
        seg=int(file.stem.split('-')[1])
        if seg>cp['segment']:continue
        data=file.read_bytes();limit=cp['offset'] if seg==cp['segment'] else len(data);at=0
        while at<limit and any(data[at:at+128]):
            head=data[at:at+128];assert head[:8]==b'QMTJNL01'
            assert struct.unpack_from('<II',head,8)==(1,128)
            seq,epoch,stream,hi,lo,length=struct.unpack_from('<6Q',head,16)
            assert (epoch,stream)==(cp['epoch'],cp['stream']) and not any(head[96:])
            end=at+128+length;payload=data[at+128:end];trailer=data[end:end+48]
            assert end+48<=limit and hashlib.sha256(payload).digest()==head[64:96]
            assert trailer[:8]==b'QMTEND01' and struct.unpack_from('<Q',trailer,8)[0]==seq
            assert hashlib.sha256(data[at:end]).digest()==trailer[16:]
            assert seq==len(records)+1
            records.append(dict(id=lo,sequence=seq,payload=payload,record_hash=trailer[16:]));at=end+48
    assert len(records)==cp['sequence']
    assert (records[-1]['record_hash'] if records else bytes(32))==cp['last_hash']
    return cp,records


def test_real_data_reopen_and_exact_identity(tmp_path):
    root=tmp_path/'journal'
    with Client(root,write_chunk=7) as c:
        assert c.open['error'] is None
        assert c.append(1,'中文\x00decimal=1.2300')==0
        first=c.wait()[0];assert first['outcome']==0 and first['sequence']==1
        assert c.append(1,'中文\x00decimal=1.2300')==0
        assert c.wait()[0]['sequence']==1
        assert c.append(1,'different')==0
        conflict=c.wait()[0];assert conflict['outcome']==2 and conflict['error']==3
    cp,records=independent_prefix(root)
    assert cp['sequence']==1 and records[0]['payload']=='中文\x00decimal=1.2300'.encode()
    with Client(root,recovery_only=True) as c:
        assert c.call(dict(op='inspect',id=1))==dict(found=True,payload='中文\x00decimal=1.2300',sequence=1)


@pytest.mark.parametrize('point',['before_write','after_write','after_data_flush','before_checkpoint_write',
                                'after_checkpoint_write','after_checkpoint_flush','before_ack'])
def test_process_crash_never_loses_an_acknowledged_prefix(tmp_path,point):
    root=tmp_path/'journal'
    with Client(root) as c:
        assert c.append(1,'confirmed')==0
        assert c.wait()[0]['outcome']==0
    with Client(root,fault=point,action='crash') as c:
        assert c.open['error'] is None
        try:assert c.append(2,'outcome-unknown')==0
        except RuntimeError:pass  # The process can die before even the admission reply is written.
        assert c.process.wait(timeout=20)==86
    cp,records=independent_prefix(root)
    assert records[0]['payload']==b'confirmed'
    assert cp['sequence'] in (1,2)
    if point in ('before_write','after_write','after_data_flush','before_checkpoint_write'):assert cp['sequence']==1
    if point in ('after_checkpoint_flush','before_ack'):assert cp['sequence']==2
    with Client(root,recovery_only=True) as c:
        assert c.open['error'] is None
        assert c.call(dict(op='inspect',id=1))['payload']=='confirmed'
        second=c.call(dict(op='inspect',id=2))
        assert second['found']==(cp['sequence']==2)
    if point in ('after_write','after_data_flush','before_checkpoint_write'):
        before={p.name:hashlib.sha256(p.read_bytes()).hexdigest() for p in root.glob('segment-*')}
        with Client(root) as c:assert c.open['error'] and 'tail retained' in c.open['error']
        assert before=={p.name:hashlib.sha256(p.read_bytes()).hexdigest() for p in root.glob('segment-*')}


@pytest.mark.parametrize('point',['before_write','after_write','after_data_flush','before_checkpoint_write','after_checkpoint_flush'])
def test_io_failure_cannot_be_acknowledged_as_durable(tmp_path,point):
    with Client(tmp_path/'journal',fault=point) as c:
        assert c.append(1)==0
        result=c.wait()[0];assert result['outcome']==3 and result['error']==4
        assert c.append(2)==2
        assert c.call(dict(op='drain'))['ok'] is False


def test_full_journal_quota_and_record_index_are_bounded(tmp_path):
    with Client(tmp_path/'disk',max_log_bytes=8192) as c:
        assert c.append(1,'x'*4096)==0 and c.wait()[0]['outcome']==0
        assert c.append(2,'y'*4096)==0 and c.wait()[0]['outcome']!=0
        assert c.call(dict(op='drain'))['durable']==1
    with Client(tmp_path/'index',max_records=1) as c:
        assert c.append(1)==0 and c.wait()[0]['outcome']==0
        assert c.append(2)==0
        result=c.wait()[0];assert result['outcome']==2 and result['error']==6
        assert c.call(dict(op='drain'))['durable']==1


@pytest.mark.parametrize('file_kind',['data','checkpoint','missing_segment','identity'])
def test_corruption_and_identity_conflict_fail_closed(tmp_path,file_kind):
    root=tmp_path/'journal'
    with Client(root) as c:
        assert c.append(1,'confirmed')==0 and c.wait()[0]['outcome']==0
    if file_kind=='data':
        p=next(root.glob('segment-*'));data=bytearray(p.read_bytes());data[129]^=1;p.write_bytes(data)
    elif file_kind=='checkpoint':
        p=root/'checkpoint-b.bin';data=bytearray(p.read_bytes());data[128]^=1;p.write_bytes(data)
    elif file_kind=='missing_segment':next(root.glob('segment-*')).rename(root/'missing.retained')
    with Client(root,epoch=2 if file_kind=='identity' else 1) as c:assert c.open['error']


def test_two_processes_cannot_write_same_root(tmp_path):
    root=tmp_path/'journal'
    with Client(root) as first:
        assert first.open['error'] is None
        with Client(root) as second:assert second.open['error']
        assert first.append(1)==0 and first.wait()[0]['outcome']==0


def test_cancellation_drains_iocp_before_buffer_reclamation(tmp_path):
    with Client(tmp_path/'journal',cancel_writes=True,write_chunk=7) as c:
        assert c.append(1,'cancelled'*100)==0
        result=c.wait()[0]
        assert result['outcome']==3 and result['error']==4
        assert c.call(dict(op='drain'))['ok'] is False


def test_inflight_identical_retry_is_not_a_content_conflict(tmp_path):
    with Client(tmp_path/'journal') as c:
        assert c.append(1,'same')==0
        assert c.append(1,'same')==0
        rows=c.wait(2)
        assert all(r['error']==0 and r['outcome'] in (0,3) for r in rows)
        assert any(r['outcome']==0 and r['sequence']==1 for r in rows)
        assert c.call(dict(op='drain'))['durable']==1


def test_probe_rejects_oversized_input_before_json_allocation():
    result=subprocess.run([str(EXE)],input=b'x'*(1024*1024+1)+b'\n',capture_output=True,timeout=20)
    assert result.returncode==2
    assert json.loads(result.stdout)['error']=='probe frame limit'
