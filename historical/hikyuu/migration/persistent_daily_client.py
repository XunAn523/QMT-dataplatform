"""One licensed Hikyuu process reused for daily readback, no DB writes."""
import json
from pathlib import Path
import queue
import subprocess
import threading

PREFIX = 'HKU_BATCH_RPC '
WORKER = r'''
import json,sys
from pathlib import Path
payload=json.loads(sys.stdin.readline())
import hikyuu as hku
def param(values):
    p=hku.Parameter()
    for k,v in values.items(): p[k]=v
    return p
if not hku.is_valid_license(): raise RuntimeError('License invalid')
sm=hku.StockManager.instance()
sm.set_plugin_path(str(Path(hku.__file__).parent/'plugin'))
conn=param(dict(type='clickhouse',host=payload['host'],port='9000',usr=payload['user'],pwd=payload['password']))
preload=param({k:False for k in 'day week month quarter halfyear year min min5 min15 min30 min60 hour2 timeline trans'.split()})
settings=param(dict(tmpdir=payload['out'],datadir=payload['out'],load_history_finance=False,load_stock_weight=False,lazy_preload=False,use_shm_server=False))
sm.init(conn,conn,conn,preload,settings,hku.StrategyContext([m.lower()+c for m,c in payload['symbols']]))
print('HKU_BATCH_RPC '+json.dumps(dict(status='READY')),flush=True)
for line in sys.stdin:
    request=json.loads(line)
    rows=[]
    for market,code in request['symbols']:
        stock=sm.get_stock(market.lower()+code)
        if stock.code!=code: raise RuntimeError('Missing batch stock '+market+code)
        q=hku.Query(hku.Datetime(request['start']),hku.Datetime(request['end']),hku.Query.DAY,hku.Query.NO_RECOVER)
        for r in stock.get_kdata(q):
            rows.append(dict(table='day_k',market=market,code=code,datetime=str(r.datetime),open=r.open,high=r.high,low=r.low,close=r.close,amount=r.amount,volume=r.volume))
    Path(request['out'],'client-rows.json').write_text(json.dumps(rows,ensure_ascii=False))
    print('HKU_BATCH_RPC '+json.dumps(dict(status='DONE',out=request['out'],rows=len(rows))),flush=True)
'''


class DailyClient:
    def __init__(self, python, auth, host, stocks, out):
        self.symbols = {(r['market'],r['code']) for r in stocks}
        self.events = queue.Queue()
        self.password = auth['pwd']
        self.log = (Path(out)/'persistent-client.log').open('w',encoding='utf-8')
        self.process = subprocess.Popen([str(python),'-u','-c',WORKER],stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,stderr=subprocess.STDOUT,text=True,bufsize=1)
        self.thread=threading.Thread(target=self._read,daemon=True)
        self.thread.start()
        try:
            self._send(dict(host=host,user=auth['usr'],password=auth['pwd'],out=str(out),symbols=sorted(self.symbols)))
            if self._wait(300).get('status')!='READY': raise RuntimeError('Client startup handshake failed')
        except BaseException:
            self.close()
            raise

    def _read(self):
        try:
            for line in self.process.stdout:
                redacted=line.replace(self.password,'[REDACTED]') if self.password else line
                self.log.write(redacted)
                self.log.flush()
                if line.startswith(PREFIX):
                    self.events.put(json.loads(line[len(PREFIX):]))
        finally:
            self.events.put(dict(status='EXITED'))

    def _send(self, payload):
        self.process.stdin.write(json.dumps(payload)+'\n')
        self.process.stdin.flush()

    def _wait(self, timeout):
        try: result=self.events.get(timeout=timeout)
        except queue.Empty: raise TimeoutError('Persistent client timed out; do not reinsert SQL-verified batch') from None
        if result.get('status')=='EXITED': raise RuntimeError('Persistent client exited; inspect its log')
        return result

    def validate_symbols(self, candidates):
        if any((r['market'],r['code']) not in self.symbols for r in candidates):
            raise ValueError('Security added after client startup; restart after review before insertion')

    def read(self, payload):
        result_payload={k:payload[k] for k in ('symbols','start','end','out')}
        self._send(result_payload)
        result=self._wait(300)
        if result.get('status')!='DONE' or result.get('out')!=payload['out']:
            raise RuntimeError('Persistent client response mismatch')

    def close(self):
        if self.process.stdin and not self.process.stdin.closed:
            try: self.process.stdin.close()
            except (OSError,ValueError): pass
        try: self.process.wait(timeout=10)
        except subprocess.TimeoutExpired:
            self.process.kill()
            self.process.wait(timeout=10)
        self.thread.join(timeout=5)
        if not self.thread.is_alive():
            self.process.stdout.close()
            self.log.close()
