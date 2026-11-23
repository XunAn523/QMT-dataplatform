"""Prepare external QMT conversion candidates. Volume scale is provisional."""
from decimal import Decimal, ROUND_DOWN, ROUND_HALF_UP
import datetime as dt
import hashlib
import json
from pathlib import Path
import subprocess
import tempfile
import urllib.parse
import urllib.request
from zoneinfo import ZoneInfo
from probe_qmt_920680 import READER, ROOT

def main():
    if subprocess.run(['sudo','-n','true'],stdout=subprocess.DEVNULL,stderr=subprocess.DEVNULL).returncode:
        raise SystemExit('Run sudo -v separately before running this script.')
    auth=json.loads(subprocess.check_output(['sudo','-n','python3','-c',READER],text=True))
    url=urllib.parse.urlsplit(auth['url'])
    if url.scheme not in ('http','https') or not url.hostname or url.username or url.password or url.query or url.fragment:
        raise SystemExit('Unexpected database URL')
    params=urllib.parse.urlencode(dict(readonly=1,max_threads=2,max_execution_time=30,
                                      max_memory_usage=268435456,max_rows_to_read=5000000))
    opener=urllib.request.build_opener(urllib.request.ProxyHandler({}))
    out=Path(tempfile.mkdtemp(prefix='qmt_conversion_sample_',dir=ROOT/'artifacts/historical/hikyuu/migration_20240307'))
    summaries=[]
    symbols=('600000.SH','000001.SZ','920030.BJ')
    for period,target in (('1d','day_k'),('5m','min5_k')):
        sql=f"""SELECT symbol,exchange,trade_date,bar_time,
        toString(toUnixTimestamp(bar_time)) AS epoch_seconds,toString(qmt_time_ms) AS qmt_time_ms,
        toString(open) AS open,toString(high) AS high,toString(low) AS low,toString(close) AS close,
        toString(amount) AS amount,toString(volume) AS volume,quality_status,run_id,source_row_hash
        FROM qmt_history_dev.qmt_kline_{period}_raw
        WHERE trade_date=toDate('2026-09-04') AND adjustment='none'
          AND symbol IN ('600000.SH','000001.SZ','920030.BJ')
          AND run_id IN (SELECT run_id FROM qmt_history_dev.qmt_ingest_runs GROUP BY run_id
                        HAVING argMax(state,tuple(state_version,recorded_at))='PUBLISHED')
        ORDER BY symbol,bar_time FORMAT JSON"""
        request=urllib.request.Request(auth['url'].rstrip('/')+'/?'+params,data=sql.encode(),
            headers={'X-ClickHouse-User':auth['usr'],'X-ClickHouse-Key':auth['pwd']},method='POST')
        with opener.open(request,timeout=40) as response:
            result=json.load(response)
        rows=result['data']
        candidates=[]
        seen=set()
        counts={s:0 for s in symbols}
        price_rounding=amount_rounding=0
        amount_loss=Decimal(0)
        for row in rows:
            symbol=row['symbol']
            code,market=symbol.split('.')
            if market!=row['exchange'] or row['trade_date']!='2026-09-04':
                raise RuntimeError('Unexpected market or date')
            epoch=int(row['epoch_seconds'])
            date=dt.datetime.fromtimestamp(epoch,ZoneInfo('Asia/Shanghai'))
            if date.strftime('%Y-%m-%d %H:%M:%S')!=row['bar_time'] or int(row['qmt_time_ms'])!=epoch*1000:
                raise RuntimeError('Timestamp disagreement')
            if date.date()!=dt.date(2026,9,4):
                raise RuntimeError('Trading date disagreement')
            key=(market,code,epoch)
            if key in seen:
                raise RuntimeError('Duplicate source key')
            seen.add(key)
            item=dict(market=market,code=code,date=epoch)
            for name in ('open','high','low','close'):
                raw=Decimal(row[name])*1000
                value=int(raw.to_integral_value(rounding=ROUND_HALF_UP))
                if raw<0 or not 0<=value<2**32:
                    raise RuntimeError('Price outside UInt32')
                price_rounding+=raw!=value
                item[name]=value
            amount=Decimal(row['amount'])
            value=int(amount.to_integral_value(rounding=ROUND_DOWN))
            if amount<0 or not 0<=value<2**64:
                raise RuntimeError('Amount outside UInt64')
            amount_loss+=amount-value
            amount_rounding+=amount!=value
            item['amount']=value
            volume=int(row['volume'])*1000
            if not 0<=volume<2**64:
                raise RuntimeError('Volume outside UInt64')
            item['volume']=volume
            candidates.append(item)
            counts[symbol]+=1
        if any(n==0 for n in counts.values()):
            raise RuntimeError('At least one requested security has no sample')
        if period=='1d' and any(n!=1 for n in counts.values()):
            raise RuntimeError('Unexpected daily count')
        files=[]
        for name,data in ((period+'-source.jsonl',rows),(target+'-candidate.jsonl',candidates)):
            content=''.join(json.dumps(r,ensure_ascii=False)+'\n' for r in data).encode()
            (out/name).write_bytes(content)
            files.append(dict(file=name,sha256=hashlib.sha256(content).hexdigest()))
        summary=dict(period=period,target=target,rows=len(rows),counts=counts,
                     rounded_price_fields=price_rounding,rounded_amount_rows=amount_rounding,
                     amount_truncation_sum=str(amount_loss),files=files,
                     source_statistics=result.get('statistics'))
        summaries.append(summary)
        print(json.dumps(summary,ensure_ascii=False),flush=True)
    manifest=dict(status='PROVISIONAL_CONVERSION_ONLY_NO_DATABASE_WRITES',summaries=summaries,
                  volume_rule='source volume * 1000; business unit confirmation pending',
                  price_rule='Decimal * 1000 rounded HALF_UP',amount_rule='Decimal truncated toward zero',
                  date_rule='Preserve QMT Unix seconds; no extra timezone offset',
                  limitations='Single-day numeric probe; not full coverage, corporate-action or import acceptance.',
                  report_directory=str(out))
    (out/'manifest.json').write_text(json.dumps(manifest,ensure_ascii=False,indent=2),encoding='utf-8')
    print(json.dumps(manifest,ensure_ascii=False,indent=2))

if __name__=='__main__':
    main()
