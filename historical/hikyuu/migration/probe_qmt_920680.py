"""Bounded read-only QMT coverage probe for a missing Mac security."""
import json
from pathlib import Path
import subprocess
import tempfile
import urllib.error
import urllib.parse
import urllib.request

from hikyuu_clickhouse_auth import READER

ROOT = Path('/data/projects/test_home/data-platform')

def main():
    check = subprocess.run(['sudo','-n','true'],stdout=subprocess.DEVNULL,stderr=subprocess.DEVNULL)
    if check.returncode:
        raise SystemExit('Run sudo -v separately, then retry this script.')
    auth=json.loads(subprocess.check_output(['sudo','-n','python3','-c',READER],text=True))
    url=urllib.parse.urlsplit(auth['url'])
    if url.scheme not in ('http','https') or not url.hostname or url.username or url.password or url.query or url.fragment:
        raise SystemExit('Unexpected database URL')
    params=urllib.parse.urlencode(dict(readonly=1,max_threads=2,max_execution_time=45,
                                      max_memory_usage=536870912,max_rows_to_read=20000000))
    opener=urllib.request.build_opener(urllib.request.ProxyHandler({}))
    reports=[]
    for period in ('1d','5m','15m','30m','1h','1m'):
        print('\n=== QMT '+period+' published/unadjusted ===',flush=True)
        sql=f"""
        SELECT symbol, quality_status, count() AS rows,
               uniqExact(trade_date) AS dates,
               min(trade_date) AS first_date, max(trade_date) AS last_date,
               min(bar_time) AS first_bar, max(bar_time) AS last_bar,
               countIf(trade_date > toDate('2026-01-05')) AS rows_after_target_end,
               countIf(toDate(bar_time) != trade_date) AS date_mismatch_rows
        FROM qmt_history_dev.qmt_kline_{period}_raw
        WHERE symbol IN ('920680.BJ','839680.BJ') AND adjustment='none'
          AND trade_date BETWEEN toDate('2024-03-07') AND toDate('2026-10-09')
          AND run_id IN (
            SELECT run_id FROM qmt_history_dev.qmt_ingest_runs GROUP BY run_id
            HAVING argMax(state,tuple(state_version,recorded_at))='PUBLISHED'
          )
        GROUP BY symbol,quality_status ORDER BY symbol,quality_status
        FORMAT JSON
        """
        request=urllib.request.Request(auth['url'].rstrip('/')+'/?'+params,data=sql.encode(),
            headers={'X-ClickHouse-User':auth['usr'],'X-ClickHouse-Key':auth['pwd']},method='POST')
        try:
            with opener.open(request,timeout=55) as response:
                result=json.load(response)
            item=dict(period=period,status='OK',data=result['data'],statistics=result.get('statistics'))
        except (urllib.error.URLError,TimeoutError) as exc:
            detail=exc.read(2000).decode(errors='replace') if isinstance(exc,urllib.error.HTTPError) else type(exc).__name__
            if auth['pwd']:
                detail=detail.replace(auth['pwd'],'[REDACTED]')
            item=dict(period=period,status='ERROR',error=detail)
        reports.append(item)
        print(json.dumps(item,ensure_ascii=False),flush=True)
    out=Path(tempfile.mkdtemp(prefix='qmt_920680_coverage_',dir=ROOT/'artifacts/historical/hikyuu/migration_20240307'))
    report=dict(status='READ_ONLY_NOT_A_FROZEN_SNAPSHOT',cutoff='2024-03-07',through='2026-10-09',
                results=reports,complete=all(r['status']=='OK' for r in reports))
    (out/'report.json').write_text(json.dumps(report,ensure_ascii=False,indent=2),encoding='utf-8')
    print('\nReport:',out)
    print('No database writes performed. Empty results do not prove no historical trading.')

if __name__=='__main__':
    main()
