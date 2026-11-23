"""Real private child + loopback Mock CH; no SDK or production I/O."""
import json,time,sqlite3
from http.server import BaseHTTPRequestHandler,ThreadingHTTPServer
from threading import Thread
from urllib.parse import urlsplit,parse_qs

from realtime.split_runtime.infra import ProcessOwner
from realtime.split_runtime.storage import ExceptionLog
from realtime.split_runtime.auxiliary_io import AuxiliaryOperation
from realtime.split_runtime.l2_audit_delivery import ReliableL2AuditIO
from realtime.split_runtime.aux_snapshot import pack


def test_full_legacy_and_64k_original_deliver_through_real_child_with_retry(tmp_path,monkeypatch):
    monkeypatch.delenv('CREDENTIALS_DIRECTORY',raising=False)
    rows={};failed=[False]
    class Handler(BaseHTTPRequestHandler):
        def log_message(self,*args):pass
        def do_POST(self):
            sql=self.rfile.read(int(self.headers['Content-Length'])).decode()
            if sql.startswith('INSERT'):
                for line in sql.splitlines()[1:]:
                    row=json.loads(line);rows[row['incident_id'],row['content_sha256']]=row
                body=b''
            elif not failed[0]:
                failed[0]=True;self.send_response(503);self.end_headers();return
            else:
                p=parse_qs(urlsplit(self.path).query)
                wanted={(v[0],p[k.replace('param_i','param_h')][0]) for k,v in p.items() if k.startswith('param_i')}
                body='\n'.join(json.dumps(r) for k,r in rows.items() if k in wanted).encode()
            self.send_response(200);self.send_header('Content-Length',str(len(body)));self.end_headers();self.wfile.write(body)
    server=ThreadingHTTPServer(('127.0.0.1',0),Handler)
    thread=Thread(target=server.serve_forever,daemon=True);thread.start()
    owner=ProcessOwner(tmp_path/'realtime-split','l2')
    legacy=ExceptionLog(owner,max_bytes=64*1024,aggregate=True)
    try:
        for n in range(100):
            try:
                old=legacy.record_aggregate(str(n),dict(day='2026-11-19',symbol='600900.SH',code='LEGACY',
                    aggregate=dict(occurrences=1,first_at_utc_ns=n,last_at_utc_ns=n,
                                   first_details={'raw':'x'*6000},last_details={})))
                legacy.confirm(old)
            except sqlite3.OperationalError as error:
                assert error.sqlite_errorcode==sqlite3.SQLITE_FULL;break
    finally:legacy.close()
    before=(owner.root/'l2-exception-aggregates.sqlite3').read_bytes()
    credentials=tmp_path/'test-credentials.json'
    credentials.write_text(json.dumps(dict(url='http://127.0.0.1:'+str(server.server_port),usr='test',pwd='test')))
    operation=AuxiliaryOperation('exceptions',dict(root=str(owner.root),database='data_platform_realtime',
        clickhouse_config=str(credentials)),day='2026-11-19')
    io=ReliableL2AuditIO(operation.checked,owner=owner,backoff=(0,),finalizer=operation.close)
    try:
        detail=dict(raw_payload_bytes=b'x'*65536,raw_payload_sha256='a'*64)
        body=pack(dict(day='2026-11-19',symbol='600900.SH',code='L2_SLOW_EVENT_L2_QUOTE',
            aggregate=dict(occurrences=1,first_at_utc_ns=1,last_at_utc_ns=1,first_details=detail,last_details=detail)))
        assert io.offer_encoded('slow:full-original',body)
        deadline=time.monotonic()+8
        while True:
            result=io.results()
            if any(r[0]=='slow:full-original' and r[2]=='CONFIRMED' for r in result):break
            if time.monotonic()>=deadline:
                raise RuntimeError(json.dumps(dict(io=io.metrics(),aux=operation.metrics())))
            time.sleep(.005)
        assert io.offer('sync',{})
        while True:
            if any(r[0]=='sync' and r[2]=='CONFIRMED' for r in io.results()):break
            assert time.monotonic()<deadline,io.metrics()
            time.sleep(.005)
        assert io.metrics()['delivery']['pending_rows']==0
        assert io.metrics()['failure_evidence']['failure_attempts_total']==1
        assert operation.metrics()['uncertain_total']==1
        assert operation.metrics()['audit_store']['segments']>=1
        assert any(r['code']=='L2_AUDIT_DELIVERY_PROBE' for r in rows.values())
        assert (owner.root/'l2-exception-aggregates.sqlite3').read_bytes()==before
        assert max(len(json.dumps(r).encode()) for r in rows.values())<131072
        assert len({r['incident_id'] for r in rows.values() if r['code'].startswith('L2_SLOW_EVENT_')})==1
    finally:io.close();owner.close();server.shutdown();server.server_close();thread.join(2)
