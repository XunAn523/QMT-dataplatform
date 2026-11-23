"""One dated local launch waiter, not an OS task or a production controller."""
from datetime import datetime,timezone,timedelta
from pathlib import Path
import argparse,hashlib,json,os,subprocess,sys,time
import ntpath

TZ=timezone(timedelta(hours=8))


def windows_powershell_environment(environment=None):
    """Restore Windows PowerShell's modules when launched from an embedded host."""
    result=dict(os.environ if environment is None else environment)
    system_root=result.get('SystemRoot') or result.get('WINDIR')
    if not system_root:raise ValueError('Windows system root required')
    modules=ntpath.join(system_root,'System32','WindowsPowerShell','v1.0','Modules')
    key=next((key for key in result if key.lower()=='psmodulepath'),'PSModulePath')
    existing=result.get(key,'').split(';')
    result[key]=';'.join([modules]+[path for path in existing if path and ntpath.normcase(path)!=ntpath.normcase(modules)])
    return result


def windows_launcher_script(launcher):
    literal="'"+str(launcher).replace("'","''")+"'"
    return ("$ErrorActionPreference='Stop';"
        "Import-Module ([IO.Path]::Combine($PSHOME,'Modules/Microsoft.PowerShell.Management')) -ErrorAction Stop;"
        "Import-Module ([IO.Path]::Combine($PSHOME,'Modules/Microsoft.PowerShell.Utility')) -ErrorAction Stop;"
        "Import-Module ([IO.Path]::Combine($PSHOME,'Modules/CimCmdlets')) -ErrorAction Stop;"
        "& "+literal)


def phase(now,day):
    if now.tzinfo is None:raise ValueError('aware launch clock required')
    start=datetime.fromisoformat(day+'T08:55:00+08:00')
    end=datetime.fromisoformat(day+'T15:41:00+08:00')
    if now>=end:return 'MISSED_WINDOW'
    if now<start:return 'WAITING_FOR_DATED_LAUNCH'
    return 'LAUNCH_ONCE'


def write(path,value):
    tmp=path.with_suffix('.tmp')
    if path.is_symlink() or tmp.is_symlink():raise ValueError('waiter evidence symlink')
    tmp.write_text(json.dumps(value,ensure_ascii=False,indent=2),encoding='utf8');tmp.replace(path)


def main(argv=None):
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument('--control',type=Path,required=True);p.add_argument('--date',required=True)
    p.add_argument('--execute',action='store_true');args=p.parse_args(argv)
    control=args.control.resolve();prepared=control/'prepared.json';launcher=control/'launch_once.ps1'
    if not control.is_dir() or not prepared.is_file() or not launcher.is_file():raise ValueError('prepared control required')
    config=json.loads(prepared.read_text(encoding='utf8'))
    profile=json.loads(Path(config['profile']).read_text(encoding='utf8'))
    if args.date!=profile['trade_date']:raise ValueError('dated profile mismatch')
    now=datetime.now(TZ)
    if (datetime.fromisoformat(args.date+'T08:55:00+08:00')-now).total_seconds()>72*3600:
        raise ValueError('waiter horizon exceeds 72 hours')
    if not args.execute:
        print(json.dumps(dict(mode='DRY_RUN_NO_LAUNCH',state=phase(now,args.date),date=args.date)));return 0
    if os.name!='nt':raise ValueError('this operator launcher requires Windows')
    import msvcrt
    with (control/'launch-wait.lock').open('a+b') as lock:
        lock.seek(0,2)
        if not lock.tell():lock.write(b'0');lock.flush()
        lock.seek(0);msvcrt.locking(lock.fileno(),msvcrt.LK_NBLCK,1)
        started=control/'waiter-started.json'
        if started.exists():raise ValueError('waiter already attempted; never auto-restart')
        hashes={str(path):hashlib.sha256(path.read_bytes()).hexdigest() for path in (Path(__file__),prepared,launcher,Path(config['profile']))}
        metadata=dict(pid=os.getpid(),at=now.isoformat(),date=args.date,code_and_control_sha256=hashes,
            command=sys.argv,launch_at='08:55:00',capture_prestart='09:14:30',scheduled_end='15:41:00',
            stop_method='Create WAIT_STOP in control to cancel the waiter; after launch create STOP in run output',
            output=config['output'])
        with started.open('x',encoding='utf8') as handle:json.dump(metadata,handle,ensure_ascii=False,indent=2)
        state='WAITING_FOR_DATED_LAUNCH'
        try:
            while True:
                now=datetime.now(TZ);state=phase(now,args.date)
                if (control/'WAIT_STOP').exists():state='OPERATOR_CANCELLED'
                write(control/'waiter-status.json',dict(pid=os.getpid(),at=now.isoformat(),state=state,date=args.date))
                if state!='WAITING_FOR_DATED_LAUNCH':break
                time.sleep(30)
            if state=='LAUNCH_ONCE':
                if any(hashlib.sha256(Path(path).read_bytes()).hexdigest()!=digest for path,digest in hashes.items()):
                    raise ValueError('frozen dated launch inputs changed')
                command=['powershell.exe','-NoProfile','-ExecutionPolicy','Bypass','-Command',windows_launcher_script(launcher)]
                with (control/'waiter-launch.stdout.log').open('x',encoding='utf8') as out, (control/'waiter-launch.stderr.log').open('x',encoding='utf8') as err:
                    result=subprocess.run(command,stdout=out,stderr=err,timeout=60,creationflags=subprocess.CREATE_NO_WINDOW,
                        env=windows_powershell_environment())
                if result.returncode:raise RuntimeError('dated launcher failed; inspect exact error evidence, do not retry')
                state='LAUNCH_REQUEST_FINISHED'
        except Exception as error:
            state='FAILED_NO_RETRY'
            write(control/'waiter-error.json',dict(error_type=type(error).__name__,reason=str(error)))
            raise
        finally:write(control/'waiter-final.json',dict(pid=os.getpid(),at=datetime.now(TZ).isoformat(),state=state,market_acceptance='UNVERIFIED'))
    return 0


if __name__=='__main__':raise SystemExit(main())
