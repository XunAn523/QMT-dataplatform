"""Stdlib-only resource measurements for isolated acceptance, never runtime GC policy."""
import gc,json,os,re,sys
from pathlib import Path


def resident_bytes(pid=None):
    """Current resident/working-set bytes, not virtual memory or high-water RSS."""
    pid=os.getpid() if pid is None else pid
    if type(pid) is not int or pid<=0:raise ValueError('positive process PID required')
    if sys.platform=='win32':
        import ctypes
        from ctypes import wintypes
        class Counters(ctypes.Structure):
            _fields_=[('cb',wintypes.DWORD),('PageFaultCount',wintypes.DWORD)]+[
                (name,ctypes.c_size_t) for name in ('PeakWorkingSetSize','WorkingSetSize',
                'QuotaPeakPagedPoolUsage','QuotaPagedPoolUsage','QuotaPeakNonPagedPoolUsage',
                'QuotaNonPagedPoolUsage','PagefileUsage','PeakPagefileUsage','PrivateUsage')]
        kernel=ctypes.WinDLL('kernel32',use_last_error=True)
        psapi=ctypes.WinDLL('psapi',use_last_error=True)
        kernel.OpenProcess.argtypes=(wintypes.DWORD,wintypes.BOOL,wintypes.DWORD)
        kernel.OpenProcess.restype=wintypes.HANDLE
        kernel.CloseHandle.argtypes=(wintypes.HANDLE,)
        psapi.GetProcessMemoryInfo.argtypes=(wintypes.HANDLE,ctypes.POINTER(Counters),wintypes.DWORD)
        psapi.GetProcessMemoryInfo.restype=wintypes.BOOL
        handle=kernel.OpenProcess(0x1000|0x10,False,pid)
        if not handle:raise OSError(ctypes.get_last_error(),'OpenProcess failed')
        try:
            value=Counters();value.cb=ctypes.sizeof(value)
            if not psapi.GetProcessMemoryInfo(handle,ctypes.byref(value),value.cb):
                raise OSError(ctypes.get_last_error(),'GetProcessMemoryInfo failed')
            return int(value.WorkingSetSize)
        finally:kernel.CloseHandle(handle)
    if sys.platform.startswith('linux'):
        for line in (Path('/proc')/str(pid)/'status').read_text().splitlines():
            if line.startswith('VmRSS:'):
                _,number,unit=line.split()
                if unit!='kB':raise ValueError('unknown RSS unit')
                return int(number)*1024
        raise ValueError('resident memory unavailable')
    raise NotImplementedError('current RSS adapter required for this OS')


def resource_trend(rows,*,expected_cycles=20,warmup_cycles=5,
                   max_growth_bytes=8*1024**2,max_slope_bytes_per_cycle=256*1024):
    if len(rows)!=expected_cycles or not 0<=warmup_cycles<expected_cycles-1:
        raise ValueError('complete resource cycles required')
    fields=('cycle','rss_bytes','pending_items','pending_bytes','live_children','retained_operations','gc_uncollectable')
    if any(type(row.get(key)) is not int or row[key]<0 for row in rows for key in fields):
        raise ValueError('nonnegative resource measurements required')
    if [r['cycle'] for r in rows]!=list(range(expected_cycles)):raise ValueError('ordered unique cycles required')
    values=[r['rss_bytes'] for r in rows[warmup_cycles:]]
    count=len(values);mean_x=(count-1)/2;mean_y=sum(values)/count
    slope=sum((i-mean_x)*(value-mean_y) for i,value in enumerate(values))/sum((i-mean_x)**2 for i in range(count))
    growth=max(0,max(values)-values[0]);failures=[]
    if growth>max_growth_bytes:failures.append('rss_growth')
    if slope>max_slope_bytes_per_cycle:failures.append('rss_slope')
    for field in fields[2:]:
        if any(row[field]!=0 for row in rows):failures.append(field)
    return dict(schema='isolated-resource-trend.v1',observed_cycles=expected_cycles,evaluated_cycles=count,
        warmup_cycles=warmup_cycles,baseline_rss_bytes=values[0],maximum_sampled_rss_bytes=max(values),
        retained_growth_bytes=growth,slope_bytes_per_cycle=slope,
        limits=dict(max_growth_bytes=max_growth_bytes,max_slope_bytes_per_cycle=max_slope_bytes_per_cycle),
        failures=failures,**{'pass':not failures},scope='post_cleanup_before_forced_gc; sampled_not_continuous_peak; virtual_days_not_production_days')


def gc_state():
    return dict(enabled=gc.isenabled(),generation_counts=list(gc.get_count()),
        generation_stats=gc.get_stats(),garbage_objects=len(gc.garbage))


def write_test_evidence(name,value):
    directory=os.environ.get('DATA_PLATFORM_ACCEPTANCE_EVIDENCE_DIR')
    if not directory:return
    if not re.fullmatch(r'[a-z0-9_-]+\.json',name):raise ValueError('evidence filename')
    root=Path(directory)
    if not root.is_absolute() or not root.is_dir() or root.is_symlink():raise ValueError('existing isolated evidence directory required')
    with (root/name).open('x',encoding='utf8',newline='\n') as f:
        json.dump(value,f,allow_nan=False,ensure_ascii=False,indent=2);f.write('\n')
