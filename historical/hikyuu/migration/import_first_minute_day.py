"""Import one QMT minute trading day into unchanged official Hikyuu tables.

The durable attempt marker is written before the single INSERT SELECT. After an
uncertain outcome, inspect the source/target reconciliation; never resend it.
"""
import argparse
import datetime as dt
from decimal import Decimal, ROUND_HALF_UP
import json
from pathlib import Path
import re
import subprocess
import tempfile
import urllib.parse
import urllib.request
import uuid

from import_first_daily_batch import durable_json
from probe_qmt_920680 import READER
from reviewed_minute_quality import verify_reviewed_minute_rows
from test_qmt_isolated import BASE, PYTHON, WORKER, compare_client

PERIODS = {'1m': ('qmt_kline_1m_raw', 'min_k'),
           '5m': ('qmt_kline_5m_raw', 'min5_k')}
COLUMNS = [('market','String'),('code','String'),('date','DateTime'),
           ('open','UInt32'),('high','UInt32'),('low','UInt32'),('close','UInt32'),
           ('amount','UInt64'),('volume','UInt64')]
PUBLISHED = "run_id IN (SELECT run_id FROM qmt_history_dev.qmt_ingest_runs GROUP BY run_id HAVING argMax(state,tuple(state_version,recorded_at))='PUBLISHED')"


def validated_day(value):
    if not re.fullmatch(r'\d{4}-\d{2}-\d{2}', value): raise ValueError('Invalid day')
    day = dt.date.fromisoformat(value)
    if not dt.date(2024,3,7) <= day <= dt.date(2026,10,9):
        raise ValueError('Outside approved QMT date range')
    return day.isoformat()


def source(table, day):
    return (f"qmt_history_dev.{table} WHERE trade_date=toDate('{day}') "
            f"AND adjustment='none' AND {PUBLISHED}")


def converted(source_relation):
    # Positive Decimal values: floor(x + .5) matches Python ROUND_HALF_UP.
    fields = ','.join(f'toUInt32(floor({name}*1000+0.5)) AS {name}'
                      for name in ('open','high','low','close'))
    return ("SELECT exchange AS market,substring(symbol,1,6) AS code,bar_time AS date,"
            + fields + ",toUInt64(trunc(amount)) AS amount,"
            "toUInt64(volume*1000) AS volume FROM " + source_relation)


def signature(relation):
    return ("SELECT market,count() AS rows,uniqExact(tuple(code,date)) AS unique_keys,"
            "toString(sum(toUInt128(cityHash64(tuple(market,code,date,open,high,low,close,amount,volume))))) AS city_sum,"
            "toString(sum(toUInt128(sipHash64(tuple(market,code,date,open,high,low,close,amount,volume))))) AS sip_sum,"
            "min(date) AS first,max(date) AS last FROM (" + relation + ") GROUP BY market ORDER BY market")


class MinuteDB:
    def __init__(self, auth):
        self.auth = auth
        self.transport = None
        url = urllib.parse.urlsplit(auth['url'])
        if url.scheme not in ('http','https') or url.hostname not in ('localhost','127.0.0.1','::1') or url.username or url.password or url.query or url.fragment:
            raise ValueError('Expected existing local ClickHouse endpoint')
        self.host = url.hostname

    def request(self, sql, *, write=False, query_id=None, target_scan=False,
                max_rows_to_read=None):
        if max_rows_to_read is not None:
            if (type(max_rows_to_read) is not int
                    or not 10000000 < max_rows_to_read <= 50000000
                    or target_scan):
                raise ValueError('Custom row limit must be 10,000,001..50,000,000')
        if target_scan and (write or not re.search(r'\bhku_data[.]min(?:5)?_k\b',sql)):
            raise ValueError('Large read limit is reserved for minute target checks')
        row_limit = (3000000000 if target_scan else
                     max_rows_to_read if max_rows_to_read is not None else 10000000)
        settings = dict(max_threads=4,max_execution_time=600,max_memory_usage=8589934592,
                        max_rows_to_read=row_limit,
                        max_result_rows=20000,
                        result_overflow_mode='throw',wait_end_of_query=1)
        if write:
            settings.update(async_insert=0,query_id=query_id)
        else:
            if not sql.startswith('SELECT '): raise ValueError('Read query must be SELECT')
            settings['readonly']=1
            sql += ' FORMAT JSONEachRow'
        request = urllib.request.Request(self.auth['url'].rstrip('/')+'/?'+urllib.parse.urlencode(settings),
            data=sql.encode(),headers={'X-ClickHouse-User':self.auth['usr'],
                                       'X-ClickHouse-Key':self.auth['pwd']})
        transport = self.transport or urllib.request.build_opener(urllib.request.ProxyHandler({})).open
        with transport(request,timeout=900) as response:
            return response.read().decode()

    def rows(self, sql, *, target_scan=False, max_rows_to_read=None):
        return [json.loads(line) for line in self.request(
            sql, target_scan=target_scan,
            max_rows_to_read=max_rows_to_read).splitlines()]


def read_quality_rows(db, relation):
    rows = db.rows(
        "SELECT symbol,toString(trade_date) AS trade_date_text,"
        "toString(bar_time) AS bar_time_text,run_id,quality_status,source_row_hash "
        "FROM " + relation + " AND quality_status!='valid' "
        "ORDER BY symbol,bar_time,run_id,source_row_hash")
    for row in rows:
        row['trade_date'] = row.pop('trade_date_text')
        row['bar_time'] = row.pop('bar_time_text')
    return rows


def source_checks(db, relation, day, reviewed_quality_rows=0):
    query = ("SELECT count() AS rows,uniqExact(tuple(symbol,bar_time)) AS unique_keys,"
             "countIf(quality_status!='valid') AS bad_quality,"
             "countIf(exchange NOT IN ('SH','SZ','BJ') OR NOT match(symbol,'^[0-9]{6}[.](SH|SZ|BJ)$') OR right(symbol,2)!=exchange) AS bad_symbol,"
             "countIf(toDate(bar_time)!=trade_date OR qmt_time_ms!=toUnixTimestamp(bar_time)*1000) AS bad_clock,"
             "countIf(low<=0 OR low>open OR open>high OR low>close OR close>high OR amount<0 OR volume<0 OR volume!=trunc(volume)) AS bad_numeric,"
             "countIf(greatest(open,high,low,close)*1000>=4294967295 OR amount>=18446744073709551615 OR volume*1000>=18446744073709551615) AS overflow "
             "FROM " + relation)
    checks = db.rows(query)[0]
    if (not checks['rows'] or int(checks['bad_quality'])!=reviewed_quality_rows
            or any(int(checks[key]) for key in ('bad_symbol','bad_clock','bad_numeric','overflow'))
            or int(checks['rows'])!=int(checks['unique_keys'])):
        raise ValueError('Source failed quality/uniqueness/bounds checks: '+json.dumps(checks))
    missing = db.rows("SELECT count() AS n FROM (SELECT DISTINCT exchange AS market,substring(symbol,1,6) AS code FROM "
        + relation + ") AS q LEFT JOIN hku_base.stock AS s ON q.market=s.market AND q.code=s.code "
        "WHERE s.type NOT IN (1,8,9,11)")[0]['n']
    if int(missing): raise ValueError(f'{missing} source securities lack equity metadata')
    return checks


def target_relation(table, day):
    return ("SELECT market,code,date,open,high,low,close,amount,volume FROM hku_data."
            + table + f" WHERE date>=toDateTime('{day} 00:00:00') AND date<toDateTime('{(dt.date.fromisoformat(day)+dt.timedelta(days=1)).isoformat()} 00:00:00')")


def conversion_spot_check(db, relation):
    raw=db.rows("SELECT exchange AS market,substring(symbol,1,6) AS code,toUnixTimestamp(bar_time) AS date,"
                +','.join('toString('+name+') AS '+name for name in ('open','high','low','close','amount','volume'))
                +" FROM "+relation+" ORDER BY exchange,symbol,bar_time LIMIT 10 BY exchange")
    encoded=db.rows("SELECT market,code,toUnixTimestamp(date) AS date,open,high,low,close,amount,volume FROM ("
                    +converted(relation)+") ORDER BY market,code,date LIMIT 10 BY market")
    if len(raw)!=len(encoded) or not raw: raise ValueError('Conversion sample mismatch')
    for before,after in zip(raw,encoded):
        if (before['market'],before['code'],int(before['date']))!=(after['market'],after['code'],int(after['date'])):
            raise ValueError('Conversion sample key mismatch')
        for field in ('open','high','low','close'):
            expected=int((Decimal(before[field])*1000).to_integral_value(rounding=ROUND_HALF_UP))
            if expected!=int(after[field]): raise ValueError('Conversion sample price mismatch: '+field)
        if int(Decimal(before['amount']))!=int(after['amount']) or int(Decimal(before['volume']))*1000!=int(after['volume']):
            raise ValueError('Conversion sample amount/volume mismatch')
    return len(raw)


def process(db, auth, period, day):
    day=validated_day(day)
    source_table,target=PERIODS[period]
    relation=source(source_table,day)
    expected_relation=converted(relation)
    target_sql=target_relation(target,day)
    control=BASE/'minute_production'/period/day
    control.mkdir(parents=True,exist_ok=True)
    out=Path(tempfile.mkdtemp(prefix='run_',dir=control))
    report=dict(status='PRECHECK',period=period,date=day,target=target,
                report_directory=str(out),insert_sent_this_run=False)
    try:
        ddl_sql=f"SELECT create_table_query FROM system.tables WHERE database='hku_data' AND name='{target}'"
        ddl=db.rows(ddl_sql)
        columns=db.rows(f"SELECT name,type FROM system.columns WHERE database='hku_data' AND `table`='{target}' ORDER BY position")
        if (len(ddl)!=1 or [(x['name'],x['type']) for x in columns]!=COLUMNS
                or 'ENGINE = MergeTree PARTITION BY (market, toYear(date) - (toYear(date) % 10))' not in ddl[0]['create_table_query']
                or 'ORDER BY (market, code, date)' not in ddl[0]['create_table_query']):
            raise ValueError('Official minute target schema mismatch')
        if db.rows('SELECT timezone() AS tz')[0]['tz']!='Asia/Shanghai': raise ValueError('Timezone mismatch')
        if int(db.rows(f"SELECT count() AS n FROM system.mutations WHERE database='hku_data' AND table='{target}' AND NOT is_done")[0]['n']):
            raise ValueError('Pending target mutation')
        quality_rows=read_quality_rows(db,relation)
        durable_json(out/'source-quality-rows.json',quality_rows)
        quality_evidence=verify_reviewed_minute_rows(quality_rows,period,day)
        durable_json(out/'source-quality-evidence.json',quality_evidence)
        report['reviewed_discrepancy_rows']=len(quality_rows)
        checks=source_checks(db,relation,day,len(quality_rows))
        report['conversion_spot_rows']=conversion_spot_check(db,relation)
        before=db.rows(signature(target_sql),target_scan=True)
        wanted=db.rows(signature(expected_relation))
        durable_json(out/'preflight.json',dict(source=checks,ddl=ddl,columns=columns,
                    target_before=before,expected=wanted))
        report.update(source_rows=int(checks['rows']),expected_by_market=wanted,target_before=before)
        if before and before!=wanted: raise ValueError('Target day partial/conflicting; no append')
        marker=control/'insert-attempt.json'
        if marker.exists():
            if before!=wanted: raise ValueError('Previous send attempted; reconcile before retry')
            previous=json.loads(marker.read_text())
            if previous['expected']!=wanted: raise ValueError('Source changed after earlier send')
        if not before:
            if (db.rows(ddl_sql)!=ddl or db.rows(signature(expected_relation))!=wanted
                    or db.rows(signature(target_sql),target_scan=True)!=before
                    or read_quality_rows(db,relation)!=quality_rows
                    or verify_reviewed_minute_rows(quality_rows,period,day)!=quality_evidence):
                raise ValueError('Source/target/schema changed during preparation')
            query_id='hikyuu-minute-'+period+'-'+day+'-'+uuid.uuid4().hex
            durable_json(marker,dict(query_id=query_id,expected=wanted,ddl=ddl,
                        status='SEND_PENDING_OR_ATTEMPTED',report_directory=str(out)))
            report.update(status='INSERT_ATTEMPTED',query_id=query_id,insert_sent_this_run=True)
            durable_json(out/'report.json',report)
            print(day,period,'inserting',checks['rows'],'rows',flush=True)
            db.request(f"INSERT INTO hku_data.{target} (market,code,date,open,high,low,close,amount,volume) "
                       +expected_relation,write=True,query_id=query_id)
        after=db.rows(signature(target_sql),target_scan=True)
        durable_json(out/'target-after.json',after)
        if after!=wanted: raise ValueError('Aggregate reconciliation failed; do not blindly retry')
        if db.rows(ddl_sql)!=ddl: raise ValueError('Target DDL changed')
        report['status']='SQL_AGGREGATES_VERIFIED'
        durable_json(out/'report.json',report)
        # Read a bounded, market-spanning set through the actual Hikyuu client.
        samples=db.rows("SELECT exchange AS market,substring(symbol,1,6) AS code FROM "
                        +relation+" GROUP BY exchange,symbol ORDER BY exchange,symbol LIMIT 2 BY exchange")
        symbols=[[r['market'],r['code']] for r in samples]
        wanted_sample=db.rows("SELECT market,code,toUnixTimestamp(date) AS date,open,high,low,close,amount,volume FROM ("
            +target_sql+") WHERE (market,code) IN ("+','.join("('"+m+"','"+c+"')" for m,c in symbols)+") ORDER BY market,code,date",target_scan=True)
        start=int(day.replace('-','')+'0000')
        end=int((dt.date.fromisoformat(day)+dt.timedelta(days=1)).strftime('%Y%m%d')+'0000')
        payload=dict(host=db.host,port=9000,user=auth['usr'],password=auth['pwd'],out=str(out),
                     symbols=symbols,tables=[target],start=start,end=end)
        worker=subprocess.run([str(PYTHON),'-c',WORKER],input=json.dumps(payload),text=True,
                              capture_output=True,timeout=300)
        log=worker.stdout+worker.stderr
        if auth['pwd']: log=log.replace(auth['pwd'],'[REDACTED]')
        (out/'client.log').write_text(log)
        if worker.returncode: raise ValueError('Native client readback failed after SQL insert')
        actual=json.loads((out/'client-rows.json').read_text())
        compare_client({target:wanted_sample},actual)
        report.update(status='IMPORTED_AND_VERIFIED' if report['insert_sent_this_run'] else 'ALREADY_PRESENT_AND_VERIFIED',
                      client_sample_rows=len(actual),verification='per-market aggregate count + two hashes; bounded native sample')
        durable_json(control/'completed.json',report)
        return report
    except Exception as exc:
        report['last_successful_stage']=report['status']
        report['status']='STOPPED_REQUIRES_REVIEW'
        error=str(exc)
        if auth['pwd']: error=error.replace(auth['pwd'],'[REDACTED]')
        report['error']=error
        raise
    finally:
        durable_json(out/'report.json',report)
        print(json.dumps(report,ensure_ascii=False),flush=True)


def main():
    import fcntl
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--period',choices=PERIODS,required=True)
    parser.add_argument('--date',default='2024-03-07')
    args=parser.parse_args()
    auth=json.loads(subprocess.check_output(['sudo','-n','python3','-c',READER],text=True))
    db=MinuteDB(auth)
    lock_path=BASE/'minute-production-writer.lock'
    with lock_path.open('a') as lock:
        fcntl.flock(lock,fcntl.LOCK_EX|fcntl.LOCK_NB)
        process(db,auth,args.period,args.date)


if __name__=='__main__': main()
