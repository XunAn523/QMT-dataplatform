"""Native SQLite process-level crash and I/O-control acceptance.

Assertions use independent SQLite reads, subprocess exits, frozen emission
semantics and published invariants. No native state is emulated by Python.
"""
import argparse,json,os,queue,sqlite3,subprocess,tempfile,threading
from contextlib import contextmanager
from pathlib import Path
from fixtures import fact,window,bar,t,M,DAY,SYMBOL,PRECISE,scenarios
from reference import ROOT
IDENTITY=dict(day=DAY,session='sdk-1',generation=1,units=PRECISE,symbols=[SYMBOL])
@contextmanager
def database(path):
    db=sqlite3.connect(path)
    try:
        with db:yield db
    finally:db.close()

class Client:
    def __init__(self,exe,path):
        self.process=subprocess.Popen([str(exe)],stdin=subprocess.PIPE,stdout=subprocess.PIPE,stderr=subprocess.PIPE,encoding='utf-8',bufsize=1)
        self.messages=queue.Queue()
        def reader():
            for line in self.process.stdout:self.messages.put(line)
            self.messages.put(None)
        threading.Thread(target=reader,daemon=True).start();self.call(dict(op='store_open',path=str(path),identity=IDENTITY))
    def call(self,value,*,error=False,crash=False):
        self.process.stdin.write(json.dumps(value,ensure_ascii=True)+'\n');self.process.stdin.flush()
        line=self.messages.get(timeout=30)
        if crash:
            assert line is None,line;assert self.process.wait(timeout=10)==86;return
        assert line is not None,self.process.stderr.read();result=json.loads(line)
        if error:assert result['error'] is not None,result;return result
        assert result['error'] is None,result
        return result['result']
    def close(self):
        if self.process.poll() is None:self.process.stdin.close();self.process.wait(timeout=15)
        stderr=self.process.stderr.read();assert not stderr,stderr
    def inspect(self):return self.call(dict(op='store_inspect'))
    def inject(self,**kw):self.call(dict(op='store_inject',**kw))

def append(c,**kw):return c.call(dict(op='store_append',facts=[fact()],minute=t(9,30)//M,**kw))
def build(c,**kw):return c.call(dict(op='store_build',window=window()['window'],**kw))
def deliver(c,**kw):return c.call(dict(op='store_deliver',**kw))
def run(exe,output):
    rows=[]
    def case(name,rules,fn):
        with tempfile.TemporaryDirectory(prefix='qmt-p3-') as tmp:
            path=Path(tmp)/'state.sqlite';c=Client(exe,path)
            try:details=fn(c,path);rows.append(dict(name=name,rules=rules,status='PASS',details=details or {}));print(name,'PASS',flush=True)
            finally:c.close()
    def wal_prefix(c,path):
        bad={**fact(seq=3),'price':'0'}
        r=c.call(dict(op='store_append',minute=t(9,30)//M,facts=[fact(),bad,fact(seq=4)]));assert r['durable_prefix']==[True] and r['error'];assert c.inspect()['wal']==1
        assert append(c)['durable_prefix']==[False]
        c.call(dict(op='store_append',minute=t(9,30)//M,facts=[{**fact(),'price':'11'}]))
        assert c.inspect()['wal']==1
        with database(path) as db:assert db.execute('pragma integrity_check').fetchone()[0]=='ok';assert db.execute('select seq from wal').fetchall()==[(2,)]
    case('wal_group_committed_prefix',['L1-06','L1-09'],wal_prefix)
    def window_capacity(c,path):
        append(c,max_items=1)
        c.call(dict(op='store_append',minute=t(9,30)//M,facts=[fact(t(9,30,20),3)],max_items=1));assert c.inspect()['losses']==1
        c.call(dict(op='store_append',minute=t(9,32)//M,facts=[fact(t(9,32,1),4)]));assert c.inspect()['wal']==1
        r=c.call(dict(op='store_append',minute=t(9,32)//M,facts=[fact(t(9,30,1),5)]));assert r['error'] and not r['durable_prefix']
        with database(path) as db:assert set(x[0] for x in db.execute('select reason from losses'))=={'CAPACITY','WINDOW_EXPIRED'}
    case('two_minute_window_and_loss',['L1-06','L1-09'],window_capacity)
    def oneshot(c,path):
        append(c);build(c);r=deliver(c,send_success=False);assert r[0]['errors']==['1m:SEND_REJECTED'];assert c.inspect()['attempts']==1
        build(c);deliver(c);assert c.inspect()['attempts']==1
        build(c,revision=2,publish=False);deliver(c);assert c.inspect()['attempts']==1 and c.inspect()['decisions']==1
        c.close();d=Client(exe,path)
        try:build(d,revision=3);deliver(d);assert d.inspect()['attempts']==1
        finally:d.close()
        with database(path) as db:
            key=json.loads(db.execute('select k from decisions').fetchone()[0]);assert set(key)=={'trading_date','symbol','period','label_ns'}
    case('reserve_send_failure_restart_correction',['L1-10'],oneshot)
    def outbox_versions(c,path):
        append(c);build(c);deliver(c);old=c.inspect()['outbox_items'][0]
        assert c.call(dict(op='store_commit_history',key=old['key'],digest=old['digest']))
        build(c,revision=2,publish=False);deliver(c);new=c.inspect()['outbox_items'][0];assert new['digest']!=old['digest']
        assert not c.call(dict(op='store_ack',key=old['key'],digest=old['digest']));assert c.inspect()['outbox']==1
        c.call(dict(op='store_ack',key=new['key'],digest=new['digest']),error=True)
        assert c.call(dict(op='store_commit_history',key=new['key'],digest=new['digest']))
        assert c.call(dict(op='store_ack',key=new['key'],digest=new['digest']));assert c.inspect()['outbox']==0
    case('history_confirmation_and_stale_ack',['L1-09','L1-10','L1-11'],outbox_versions)
    def io_failures(c,path):
        c.inject(failure='before_wal_commit');c.call(dict(op='store_append',facts=[fact()],minute=t(9,30)//M),error=True);assert c.inspect()['wal']==0 and c.inspect()['decisions']==0
        c.inject();append(c);build(c);c.inject(failure='before_reserve_commit');r=deliver(c);assert r[0]['errors']==['1m:GATE_FAILED'];assert c.inspect()['attempts']==0
        c.inject();build(c);c.inject(failure='before_outbox_commit');r=deliver(c);assert '1m:PERSISTENCE_FAILED' in r[0]['errors'];assert c.inspect()['pending']==1
        c.inject();deliver(c);assert c.inspect()['attempts']==1 and c.inspect()['pending']==0
    case('io_failures_block_publication',['L1-09','L1-10'],io_failures)
    def cleanup(c,path):
        append(c);build(c);deliver(c)
        with database(path) as db:db.execute('create table l2_sentinel(k TEXT PRIMARY KEY,payload TEXT)');db.execute("insert into l2_sentinel values('retained','L2 history')")
        c.call(dict(op='store_cleanup',observed=t(15,39,59)),error=True);c.call(dict(op='store_cleanup',observed=t(15,40)));s=c.inspect();assert s['cleaned'] and s['wal']==0 and s['outbox']==0 and s['decisions']==1
        with database(path) as db:assert db.execute('select payload from l2_sentinel').fetchall()==[('L2 history',)]
        c.close();d=Client(exe,path)
        try:d.call(dict(op='store_append',facts=[fact()],minute=t(9,30)//M),error=True);assert d.inspect()['attempts']==1
        finally:d.close()
    case('cleanup_and_closed_restart',['L1-13'],cleanup)
    def corruption(c,path):
        append(c)
        with database(path) as db:db.execute("update wal set digest=?",('0'*64,))
        c.call(dict(op='store_snapshot',symbol=SYMBOL,minute=t(9,30)//M),error=True)
        c.call(dict(op='store_checkpoint',key='source-progress',value={'serial':1}))
        with database(path) as db:
            value=json.loads(db.execute("select v from meta where k='source-progress'").fetchone()[0]);value['value']['serial']=2;db.execute("update meta set v=? where k='source-progress'",(json.dumps(value),))
        c.call(dict(op='store_get',key='source-progress'),error=True);assert c.inspect()['attempts']==0
    case('corrupted_wal_and_checkpoint_isolated',['L1-03','L1-06','L1-09'],corruption)
    def lunch(c,path):
        commands=next(commands for name,rules,commands in scenarios() if name=='lunch_restart_proof');certificate=c.call(commands[0]);key='lunch:'+SYMBOL
        assert certificate is not None;c.call(dict(op='store_checkpoint',key=key,value=certificate))
        request={**commands[1],'op':'store_lunch_recover','key':key};result=c.call(request);assert result[1]=='VERIFIED_CLEAN_LUNCH_CHECKPOINT'
        c.close();d=Client(exe,path)
        try:assert d.call(request)[1]=='UNKNOWN_OR_CONSUMED_CHECKPOINT'
        finally:d.close()
    case('lunch_resume_consumed_transactionally',['L1-08'],lunch)
    # Force process termination in the adapter itself, not a catchable exception.
    points=['before_wal_commit','after_wal_commit','before_stage_commit','after_stage_commit','before_reserve_commit','after_reserve_commit','before_send_commit','after_send_commit','after_send','before_outbox_commit','after_outbox_commit','before_history_commit','after_history_commit','before_ack_commit','after_ack_commit','before_cleanup_commit','after_cleanup_commit']
    for point in points:
        def crash_case(c,path,point=point):
            operation=point.removeprefix('before_').removeprefix('after_').removesuffix('_commit')
            if operation!='wal':append(c)
            if operation not in ('wal','stage'):build(c)
            if operation in ('history','ack','cleanup'):deliver(c)
            item=c.inspect()['outbox_items'][0] if operation in ('history','ack') else None
            if operation=='ack':c.call(dict(op='store_commit_history',key=item['key'],digest=item['digest']))
            c.inject(crash=point)
            command=(dict(op='store_append',facts=[fact()],minute=t(9,30)//M) if operation=='wal' else
                     dict(op='store_build',window=window()['window']) if operation=='stage' else
                     dict(op='store_commit_history',key=item['key'],digest=item['digest']) if operation=='history' else
                     dict(op='store_ack',key=item['key'],digest=item['digest']) if operation=='ack' else
                     dict(op='store_cleanup',observed=t(15,40)) if operation=='cleanup' else dict(op='store_deliver'))
            c.call(command,crash=True);d=Client(exe,path)
            try:
                before=d.inspect()
                with database(path) as db:assert db.execute('pragma integrity_check').fetchone()[0]=='ok'
                if operation=='wal':assert before['wal']==(0 if point.startswith('before') else 1)
                elif operation=='stage':assert before['pending']==(0 if point.startswith('before') else 1)
                elif operation=='cleanup':assert bool(before['cleaned'])==point.startswith('after');assert before['decisions']==1
                elif operation=='history':assert before['history']==(0 if point.startswith('before') else 1)
                elif operation=='ack':assert before['outbox']==(1 if point.startswith('before') else 0)
                else:
                    deliver(d);after=d.inspect();assert after['decisions']==1 and after['attempts']<=1 and after['outbox']==1
                    if point=='after_reserve_commit':assert after['attempts']==0
                return dict(exit_code=86,recovered=before)
            finally:d.close()
        case('crash_'+point,['L1-09','L1-10','L1-13'],crash_case)
    result=dict(status='PASS',case_count=len(rows),cases=rows,scope='local SQLite durability and offline send-attempt port; not a network delivery guarantee')
    Path(output).write_text(json.dumps(result,ensure_ascii=False,sort_keys=True,indent=2)+'\n',encoding='utf-8');return result
if __name__=='__main__':
    p=argparse.ArgumentParser();p.add_argument('--exe',default=str(ROOT/'build/native-windows-release/Release/qmt-l1-replay.exe'));p.add_argument('--output',required=True);a=p.parse_args();run(a.exe,a.output)
