"""Compare synthetic mutations in a network-isolated disposable ClickHouse.

No production database, credentials, host mounts, or market data are used.
"""
from datetime import datetime
import json
import os
import re
import subprocess
from zoneinfo import ZoneInfo


def sql():
    schema = ("(market String,code String,date DateTime,volume UInt64) "
              "ENGINE=MergeTree PARTITION BY market ORDER BY (market,code,date)")
    statements = [
        'CREATE TABLE plain '+schema,
        'CREATE TABLE scoped '+schema,
        "INSERT INTO plain SELECT arrayElement(['BJ','SH','SZ'],1+number%3), "
        "leftPad(toString(intDiv(number,3)%1000),6,'0'), "
        "toDateTime(1700000000+intDiv(number,3000)*86400), toUInt64(100) FROM numbers(300000)",
        'INSERT INTO scoped SELECT * FROM plain',
    ]
    for table in ('plain','scoped'):
        statements.append("SELECT '"+table+"_start' AS phase,toUnixTimestamp64Milli(now64(3)) AS ms FORMAT JSONEachRow")
        for number in range(5):
            partition = " IN PARTITION 'SH'" if table=='scoped' else ''
            statements.append('ALTER TABLE '+table+' UPDATE volume=101'+partition+
                " WHERE market='SH' AND code='"+str(number).zfill(6)+
                "' AND date=toDateTime(1700000000) AND volume=100 SETTINGS mutations_sync=2")
        statements.append("SELECT '"+table+"_end' AS phase,toUnixTimestamp64Milli(now64(3)) AS ms FORMAT JSONEachRow")
        statements.append("SELECT '"+table+"_check' AS phase,countIf(volume=101) AS changed,"
                          "countIf(volume NOT IN (100,101)) AS other_values,"
                          "countIf(market!='SH' AND volume!=100) AS other_markets "
                          'FROM '+table+' FORMAT JSONEachRow')
    return ';\n'.join(statements)+';\n'


def verify(output):
    rows=[json.loads(line) for line in output.splitlines() if line.strip()]
    if len(rows)!=6 or {row.get('phase') for row in rows} != {
            'plain_start','plain_end','plain_check','scoped_start','scoped_end','scoped_check'}:
        raise ValueError('Unexpected scratch output')
    values={row['phase']:row for row in rows}
    for name in ('plain','scoped'):
        check=values[name+'_check']
        if any(int(check[key])!=expected for key,expected in
               (('changed',5),('other_values',0),('other_markets',0))):
            raise ValueError('Scratch mutation changed unexpected rows')
    return {name+'_seconds':round((int(values[name+'_end']['ms'])-
                                   int(values[name+'_start']['ms']))/1000,3)
            for name in ('plain','scoped')}


def docker(*args, **kwargs):
    try:
        return subprocess.run(['docker',*args],check=True,text=True,stdout=subprocess.PIPE,
                              stderr=subprocess.PIPE,timeout=kwargs.pop('timeout',45),**kwargs).stdout.strip()
    except subprocess.CalledProcessError as exc:
        raise RuntimeError('Docker scratch command failed: exit='+str(exc.returncode)
                           +' stdout='+(exc.stdout or '')[-1200:]
                           +' stderr='+(exc.stderr or '')[-1200:]) from None


def main():
    if os.geteuid()!=0: raise ValueError('Run as root')
    now=datetime.now(ZoneInfo('Asia/Shanghai'))
    if (14,20)<=(now.hour,now.minute)<(18,0): raise ValueError('Daily priority window')
    for unit in ('hikyuu-market-daily-auto.service','hikyuu-daily-incremental.service'):
        state=subprocess.run(['systemctl','show',unit,'-p','ActiveState','--value'],
                             check=True,capture_output=True,text=True,timeout=10).stdout.strip()
        if state not in ('inactive','failed'): raise ValueError('Daily service busy')
    image=docker('inspect','quant-clickhouse','--format','{{.Image}}')
    if not re.fullmatch(r'sha256:[0-9a-f]{64}',image): raise ValueError('Invalid local image identity')
    cpus=sorted(os.sched_getaffinity(0))[:2]
    if not cpus: raise ValueError('No available CPUs')
    cid=docker('create','--network','none','--cpus','2','--cpuset-cpus',','.join(map(str,cpus)),
               '--memory','2g','--pids-limit','512','--read-only','--tmpfs','/tmp:rw,size=1g',
               '--cap-drop','ALL','--security-opt','no-new-privileges','--entrypoint','clickhouse',
               '-i',image,'local','--multiquery','--path=/tmp/clickhouse','--max_threads=2')
    if not re.fullmatch(r'[0-9a-f]{64}',cid): raise ValueError('Invalid disposable container identity')
    try:
        try:
            output=docker('start','--attach','--interactive',cid,input=sql(),timeout=300)
        except Exception:
            for label, args in (('state',('inspect',cid,'--format','{{json .State}}')),
                                ('logs',('logs','--tail','30',cid))):
                try: print('SCRATCH_'+label.upper(),docker(*args)[-3000:],flush=True)
                except Exception as exc: print('SCRATCH_'+label.upper()+'_ERROR',type(exc).__name__,flush=True)
            raise
        result=verify(output)
        print(json.dumps(dict(status='ISOLATED_PARTITION_MUTATION_REHEARSED',
                              synthetic_rows_per_table=300000,updates_per_table=5,
                              production_writes=False,**result)),flush=True)
    finally:
        docker('rm','-f','-v',cid)


if __name__=='__main__': main()
