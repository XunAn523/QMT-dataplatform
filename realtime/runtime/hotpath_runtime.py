"""Default-off binding for derived L2/book diagnostics only.

Explicit SHA-pinned private tmpfs profile; never imported by source binding or
legacy gateway. Diagnostic errors after startup are counters, not market errors.
Readers are fixed at startup: a later producer boot is missing until a controlled
book-only reload. There is deliberately no directory polling on the hot path.
"""
from contextlib import ExitStack,contextmanager
import json
import os
from pathlib import Path
from itertools import islice
import re
import stat
import tempfile
from time import monotonic,monotonic_ns,time_ns

from realtime.runtime.hotpath_probe import WorkerHotpathProbe,GatewayHotpathProbe
from realtime.runtime.hotpath_timing_ring import TimingRing


def load_profile(path,release):
    path=Path(path)
    if not path.is_absolute() or path.is_symlink() or path.stat().st_size>16384:
        raise ValueError("hotpath_profile_bounds")
    value=json.loads(path.read_text(encoding="utf-8"))
    if (set(value)!={"schema","release","root","capacity","producers"}
            or value["schema"]!="l2-hotpath-runtime.v1" or value["release"]!=release
            or re.fullmatch("[0-9a-f]{40}",release or "") is None
            or type(value["capacity"]) is not int or not 128<=value["capacity"]<=65536
            or not isinstance(value["producers"],dict) or not 1<=len(value["producers"])<=16
            or any(re.fullmatch(r"l2-s[0-9]+-r[01]",name) is None or sha!=release
                   for name,sha in value["producers"].items())): raise ValueError("hotpath_profile_identity")
    expected=Path("/dev/shm/data-platform-l2-hotpath")/release
    if Path(value["root"])!=expected: raise ValueError("hotpath_private_tmpfs_root")
    return value


def _active_profile():
    filename=os.environ.get("DATA_PLATFORM_L2_HOTPATH_PROFILE")
    if not filename: return None
    if os.name!="posix": raise ValueError("hotpath_linux_required")
    release=os.environ.get("DATA_PLATFORM_REALTIME_RELEASE_COMMIT","")
    # A declared env SHA alone cannot activate code from a different release.
    if Path(__file__).resolve().parents[2].name!=release:
        raise ValueError("hotpath_immutable_code_release_required")
    profile=load_profile(filename,release)
    root=Path(profile["root"])
    if root.parent.is_symlink() or root.is_symlink(): raise ValueError("hotpath_root_symlink")
    root.parent.mkdir(mode=0o700,exist_ok=True)
    root.mkdir(mode=0o700,exist_ok=True)
    for directory in (root.parent,root):
        info=directory.stat()
        if info.st_uid!=os.geteuid() or stat.S_IMODE(info.st_mode)&0o077:
            raise ValueError("hotpath_root_private_owner")
    # /dev/shm must really be tmpfs, not an operator-created disk bind mount.
    mounts=Path("/proc/self/mountinfo").read_text().splitlines()
    if not any(line.split()[4]=="/dev/shm" and line.split(" - ",1)[1].split()[0]=="tmpfs" for line in mounts):
        raise ValueError("hotpath_tmpfs_required")
    fs=os.statvfs(root)
    if fs.f_bavail*fs.f_frsize<64*1024**2: raise ValueError("hotpath_tmpfs_reserve")
    profile["boot_id"]=Path("/proc/sys/kernel/random/boot_id").read_text().strip()
    return profile


@contextmanager
def worker_timing(publisher,replica):
    profile=_active_profile()
    if profile is None:
        yield None
        return
    if replica not in profile["producers"]: raise ValueError("hotpath_worker_not_approved")
    identity=dict(boot_id=profile["boot_id"],producer_replica_id=replica,
                  producer_boot_epoch=publisher.producer_boot_epoch,release=profile["release"])
    path=Path(profile["root"])/(replica+"."+publisher.producer_boot_epoch+".timing")
    with TimingRing(path,identity=identity,capacity=profile["capacity"],writer=True) as ring:
        probe=WorkerHotpathProbe(replica=replica,timing_writer=ring)
        probe.snapshot_path=path.with_suffix(".stats.json")
        yield probe


@contextmanager
def gateway_timing():
    profile=_active_profile()
    if profile is None:
        yield None
        return
    paths=list(islice(Path(profile["root"]).glob("*.timing"),33))
    # At most 32 * 4 MiB plus small headers/detail; do not consume the entire
    # 256 MiB diagnostic envelope with mappings alone.
    if not 1<=len(paths)<=32: raise ValueError("hotpath_reader_startup_budget")
    with ExitStack() as stack:
        readers={}
        for path in paths:
            replica,epoch,suffix=path.name.rsplit(".",2)
            if replica not in profile["producers"] or re.fullmatch("[0-9a-f]{32}",epoch) is None:
                raise ValueError("hotpath_reader_unapproved_file")
            identity=dict(boot_id=profile["boot_id"],producer_replica_id=replica,
                          producer_boot_epoch=epoch,release=profile["release"])
            readers[(replica,epoch)]=stack.enter_context(TimingRing(path,identity=identity,capacity=profile["capacity"]))
        probe=GatewayHotpathProbe(timing_readers=readers)
        probe.snapshot_path=Path(profile["root"])/f"book-gateway-{os.getpid()}.stats.json"
        yield probe


def numeric_metrics(probe):
    if probe is None: return {}
    return {"hotpath_"+key:value for key,value in probe.snapshot().items() if type(value) is int}


def configure_worker_attribution(role,replica):
    # Preserve the deployed worker's separate callback contract/trace format.
    # Do NOT activate or import source binding changes via this integration.
    if role!="l2-worker": return None
    from realtime.runtime.latency_attribution import configure_from_env
    return configure_from_env(role,replica)


def persist_snapshot(probe):
    """Cold telemetry only. One bounded replaceable snapshot per process boot."""
    if probe is None: return
    now=monotonic()
    if now<getattr(probe,"_next_dump",0): return
    probe._next_dump=now+5
    temporary=None
    try:
        payload=json.dumps(dict(pid=os.getpid(),retention_scope="bounded_detail_not_full_event_archive",
                     snapshot_monotonic_ns=monotonic_ns(),snapshot_wall_ns=time_ns(),
                     **probe.snapshot()),ensure_ascii=True,separators=(",", ":")).encode()
        if len(payload)>256*1024: raise ValueError("hotpath_snapshot_budget")
        with tempfile.NamedTemporaryFile(dir=probe.snapshot_path.parent,delete=False) as handle:
            temporary=Path(handle.name)
            os.chmod(temporary,0o600)
            handle.write(payload)
        os.replace(temporary,probe.snapshot_path)
        temporary=None
    except (OSError,ValueError,TypeError):
        probe.persist_errors+=1
    finally:
        if temporary is not None: temporary.unlink(missing_ok=True)
