"""Single-host local-filesystem owner fencing, held for the process lifetime.

No timeout can evict a paused owner. A crash releases the OS lock. Distributed
leases/automatic hot migration are deliberately unsupported, not simulated.
Checkpoint metadata is written only on cold claim/seal, never per market event.
"""
import json
import os
import stat
from pathlib import Path
import re

from realtime.runtime.book_capacity import integer
from realtime.runtime.book_ledger import digest, text


class OwnerLease:
    def __init__(self, root, *, partition, owner, route, expected_previous_epoch,
                 recovered_cursor, required_cursor, expected_checkpoint_sha256=None):
        integer(partition,"partition"); integer(expected_previous_epoch,"epoch")
        integer(recovered_cursor,"recovered_cursor"); integer(required_cursor,"required_cursor")
        if partition >= 1024: raise ValueError("partition_bound")
        text(owner,64); digest(route)
        if expected_checkpoint_sha256 is not None: digest(expected_checkpoint_sha256)
        if re.fullmatch(r"[a-zA-Z0-9_-]+",owner) is None: raise ValueError("owner_name")
        root=Path(root).absolute()
        if root.is_symlink() or any(p.is_symlink() for p in root.parents):
            raise ValueError("ownership_symlink")
        root.mkdir(parents=True,exist_ok=True,mode=0o700)
        if os.name=="posix" and (root.stat().st_uid!=os.geteuid() or stat.S_IMODE(root.stat().st_mode)&0o077):
            raise ValueError("private_owner_directory_required")
        path=root/f"partition-{partition:04d}.lock"
        descriptor=os.open(path,os.O_RDWR|os.O_CREAT|getattr(os,"O_NOFOLLOW",0),0o600)
        self._file=os.fdopen(descriptor,"r+b")
        self._active=False
        self.pid=os.getpid()
        try:
            info=os.fstat(descriptor)
            if not stat.S_ISREG(info.st_mode) or info.st_nlink!=1:
                raise ValueError("owner_regular_single_link_file_required")
            if os.name == "posix":
                import fcntl
                fcntl.flock(self._file,fcntl.LOCK_EX|fcntl.LOCK_NB)
            elif os.name == "nt":
                import msvcrt
                msvcrt.locking(self._file.fileno(),msvcrt.LK_NBLCK,1)
            else: raise RuntimeError("owner_fencing_platform_unsupported")
            self._active=True
            raw=self._file.read(4097)
            if len(raw)>4096: raise ValueError("owner_metadata_budget")
            previous=json.loads(raw) if raw else None
            if previous is not None:
                if not isinstance(previous,dict) or set(previous)!={"epoch","owner","route","checkpoint_cursor","checkpoint_sha256"}:
                    raise ValueError("owner_metadata_corrupt")
                integer(previous["epoch"],"previous_epoch",minimum=1)
                integer(previous["checkpoint_cursor"],"previous_cursor")
                if previous["checkpoint_sha256"] is not None: digest(previous["checkpoint_sha256"])
                if previous["route"] != route: raise ValueError("cold_route_migration_requires_new_authority_root")
            if expected_checkpoint_sha256 is not None and (
                previous is None or previous["checkpoint_sha256"]!=expected_checkpoint_sha256):
                raise ValueError("owner_checkpoint_hash_mismatch")
            epoch=previous["epoch"] if previous else 0
            if epoch != expected_previous_epoch: raise ValueError("owner_epoch_mismatch")
            floor=max(required_cursor,previous["checkpoint_cursor"] if previous else 0)
            if recovered_cursor < floor: raise ValueError("recovery_cursor_not_caught_up")
            self.partition,self.owner,self.route,self.epoch=partition,owner,route,epoch+1
            self.checkpoint_cursor=recovered_cursor
            self.checkpoint_sha256=previous["checkpoint_sha256"] if previous else None
            self._write()
        except BaseException:
            self.close()
            raise

    def _write(self):
        body=json.dumps(dict(epoch=self.epoch,owner=self.owner,route=self.route,
                             checkpoint_cursor=self.checkpoint_cursor,
                             checkpoint_sha256=self.checkpoint_sha256),separators=(",",":")).encode()
        self._file.seek(0); self._file.write(body); self._file.truncate()
        self._file.flush(); os.fsync(self._file.fileno())

    def guard(self):
        if not self._active or self.pid != os.getpid() or self._file.closed:
            raise RuntimeError("owner_fenced")

    def seal(self, *, checkpoint_cursor, checkpoint_sha256):
        self.guard(); integer(checkpoint_cursor,"checkpoint_cursor"); digest(checkpoint_sha256)
        if checkpoint_cursor < self.checkpoint_cursor: raise ValueError("checkpoint_cursor_regression")
        self.checkpoint_cursor,self.checkpoint_sha256=checkpoint_cursor,checkpoint_sha256
        self._write()

    def close(self):
        self._active=False
        if not self._file.closed:
            self._file.close()  # OS lock release; never unlink the authority inode.

    def __enter__(self): return self
    def __exit__(self,*args): self.close()
