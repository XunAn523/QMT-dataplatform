"""Read-only ten-period range census; min/max is not continuity proof."""
import gzip
import json
from pathlib import Path
import sys
import tempfile

sys.path.insert(0,str(Path(__file__).resolve().parents[2]/'historical/hikyuu/migration'))
from hikyuu_clickhouse_auth import load_auth
from import_first_minute_day import MinuteDB
from publish_hikyuu_direct_tdx_backfill import read_rows
from test_qmt_isolated import BASE

TABLES = dict(DAY='day_k',WEEK='week_k',MONTH='month_k',QUARTER='quarter_k',YEAR='year_k',
              **{'1MIN':'min_k','5MIN':'min5_k','15MIN':'min15_k','30MIN':'min30_k','60MIN':'min60_k'})


def kind(row):
    if row is None:
        return 'UNKNOWN'
    value=int(row['type'])
    return 'EQUITY' if value in (1,8,9,11) else 'INDEX' if value==2 else 'FUND' if value in (4,5) else 'OTHER'


def query(table):
    if table not in TABLES.values():
        raise ValueError('Unapproved range-census table')
    return ("SELECT market,code,toString(min(date),'Asia/Shanghai') AS first,"
            "toString(max(date),'Asia/Shanghai') AS last FROM hku_data."+table
            +' GROUP BY market,code ORDER BY market,code')


def summarize(rows):
    result={}
    for category in sorted({row['kind'] for row in rows}):
        group=[row for row in rows if row['kind']==category]
        result[category]=dict(first=min(row['first'] for row in group),last=max(row['last'] for row in group),
            first_range=[min(row['first'] for row in group),max(row['first'] for row in group)],
            last_range=[min(row['last'] for row in group),max(row['last'] for row in group)],
            identities_with_rows=len(group))
    return result


def run(db,output):
    directory=read_rows(db,'SELECT market,code,name,type,valid FROM hku_base.stock ORDER BY market,code')
    identities={(row['market'],row['code']):row for row in directory}
    if len(identities)!=len(directory):
        raise ValueError('Duplicate security-directory identities')
    watermark_sql='SELECT market,lastDate FROM hku_base.market ORDER BY market'
    before=read_rows(db,watermark_sql)
    report=dict(status='RUNNING_NO_WRITES',production_writes=False,market_watermark=before,periods={},
                limitations='Live min/max bounds only, not continuous coverage or source provenance proof.')
    with gzip.open(output/'identity-ranges.jsonl.gz','wt',encoding='utf-8') as stream:
        for name,table in TABLES.items():
            rows=read_rows(db,query(table))
            for row in rows:
                identity=identities.get((row['market'],row['code']))
                row.update(period=name,kind=kind(identity),name=identity['name'] if identity else '',
                           valid=identity['valid'] if identity else None)
                stream.write(json.dumps(row,ensure_ascii=False)+'\n')
            report['periods'][name]=summarize(rows)
            print(json.dumps(dict(period=name,ranges=report['periods'][name]),ensure_ascii=False),flush=True)
            (output/'report.json').write_text(json.dumps(report,ensure_ascii=False,indent=2),encoding='utf-8')
    report['watermark_unchanged']=read_rows(db,watermark_sql)==before
    report['directory_unchanged']=read_rows(db,'SELECT market,code,name,type,valid FROM hku_base.stock ORDER BY market,code')==directory
    report['status']='HIKYUU_KLINE_RANGES_RECORDED_NO_WRITES' if report['watermark_unchanged'] and report['directory_unchanged'] else 'HIKYUU_KLINE_RANGES_CHANGED_DURING_CENSUS_NO_WRITES'
    (output/'report.json').write_text(json.dumps(report,ensure_ascii=False,indent=2),encoding='utf-8')
    return report


def main():
    root=BASE/'kline_ranges_20261024'
    root.mkdir(parents=True,exist_ok=True)
    output=Path(tempfile.mkdtemp(prefix='run_',dir=root))
    try:
        report=run(MinuteDB(load_auth()),output)
        print(json.dumps(dict(status=report['status'],production_writes=False,report_directory=str(output))),flush=True)
        return 0 if report['status']=='HIKYUU_KLINE_RANGES_RECORDED_NO_WRITES' else 1
    except Exception as exc:
        report=dict(status='HIKYUU_KLINE_RANGES_STOPPED_NO_WRITES',production_writes=False,
                    error_type=type(exc).__name__,error=str(exc)[:500],report_directory=str(output))
        (output/'error.json').write_text(json.dumps(report,ensure_ascii=False,indent=2),encoding='utf-8')
        print(json.dumps(report,ensure_ascii=False),flush=True)
        return 1


if __name__=='__main__':
    raise SystemExit(main())
