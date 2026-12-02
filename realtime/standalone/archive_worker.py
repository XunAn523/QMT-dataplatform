"""Isolate Parquet/ClickHouse CPU work from the source and required journal.

The child reads the existing durable catalog; IPC carries only configuration and
health. Closing stdin requests a drain AFTER the caller has closed its journal.
"""
import json
import os
from pathlib import Path
import subprocess
import sys
from threading import Event, Thread

from realtime.fit_archive.history import ClickHouse, History
from realtime.fit_archive.local import LocalArchive


class ArchiveWorker:
    def __init__(self, root, settings, *, timeout=30):
        self.last = {}
        self.error = None
        self.ready = Event()
        self.closed = False
        executable, environment = sys.executable, None
        if os.name == "nt" and sys.prefix != sys.base_prefix:
            # Match CPython multiprocessing.popen_spawn_win32: bypass the venv
            # redirector so the owned PID is the actual worker we can terminate.
            executable = sys._base_executable
            environment = dict(os.environ, __PYVENV_LAUNCHER__=sys.executable)
        self.child = subprocess.Popen(
            [executable, "-m", "realtime.standalone.archive_worker"], env=environment,
            cwd=Path(__file__).resolve().parents[2], stdin=subprocess.PIPE,
            stdout=subprocess.PIPE, stderr=subprocess.DEVNULL,
        )
        self.reader = Thread(target=self._read, name="qmt-archive-health", daemon=True)
        self.reader.start()
        try:
            # Credentials stay off argv, logs and process-wide environment.
            self.child.stdin.write(json.dumps(dict(root=str(root), settings=settings)).encode()+b"\n")
            self.child.stdin.flush()
            if not self.ready.wait(timeout):
                raise RuntimeError("archive worker initialization deadline")
            self.check()
            if self.last.get("status") not in {"ready", "running"}:
                raise RuntimeError("archive worker did not initialize")
        except BaseException:
            self.abort()
            raise

    def _read(self):
        try:
            for line in iter(lambda: self.child.stdout.readline(8193), b""):
                if len(line) > 8192 or not line.endswith(b"\n"):
                    raise ValueError("archive health bounds")
                value = json.loads(line)
                if value.get("pid") != self.child.pid:
                    raise ValueError("archive worker process identity mismatch")
                if value.get("status") not in {"ready", "running", "drained", "failed"}:
                    raise ValueError("archive health schema")
                self.last = value
                if value["status"] == "failed":
                    self.error = value.get("error", "archive worker failed")
                self.ready.set()
        except Exception as exc:
            self.error = type(exc).__name__
        finally:
            self.ready.set()

    def check(self):
        if self.error or (self.child.poll() is not None and not self.closed):
            raise RuntimeError("archive worker failed: " + str(self.error or self.child.returncode))
        return dict(self.last)

    def close(self, timeout=120):
        if self.closed:
            return
        self.closed = True
        try:
            self.child.stdin.close()
            self.child.wait(timeout=timeout)
            self.reader.join(5)
            if self.child.returncode or self.error or self.reader.is_alive() or self.last.get("status") != "drained":
                raise RuntimeError("archive worker did not drain: " + str(self.error or self.child.returncode))
        except BaseException:
            self.abort()
            raise
        finally:
            self.child.stdout.close()

    def abort(self):
        self.closed = True
        if self.child.poll() is None:
            self.child.kill()
        self.child.wait(timeout=5)
        self.reader.join(5)
        for pipe in (self.child.stdin, self.child.stdout):
            if pipe and not pipe.closed:
                try:
                    pipe.close()
                except OSError:
                    pass


def main():
    def emit(status, **values):
        print(json.dumps(dict(status=status, pid=os.getpid(), **values)), flush=True)
    target = None
    try:
        line = sys.stdin.buffer.readline(8193)
        if len(line) > 8192 or not line.endswith(b"\n"):
            raise ValueError("archive configuration bounds")
        config = json.loads(line)
        local = LocalArchive(Path(config["root"]))
        target = ClickHouse(**config["settings"])
        history = History(local, target)
        generation = history.initialize()
        stop = Event()
        def watch_parent():
            # No further input is allowed. EOF also bounds an orphan's lifetime.
            sys.stdin.buffer.read(1)
            stop.set()
        Thread(target=watch_parent, daemon=True).start()
        emit("ready", generation=generation)
        imported = 0
        while True:
            local.archive_pending()
            with local.connection() as db:
                pending = db.execute(
                    "SELECT b.id FROM batches b LEFT JOIN imports i ON i.batch=b.id AND i.generation=? "
                    "WHERE b.expired=0 AND b.parquet_sha IS NOT NULL "
                    "AND coalesce(i.status,'PENDING') IN ('PENDING','INGESTING','VERIFIED') "
                    "ORDER BY b.run,b.shard,b.first LIMIT 16", (generation,),
                ).fetchall()
            for row in pending:
                history.ingest(row["id"], generation)
                imported += 1
            if stop.is_set():
                with local.connection() as db:
                    remaining = db.execute(
                        "SELECT count(*) FROM batches b LEFT JOIN imports i ON i.batch=b.id AND i.generation=? "
                        "WHERE b.expired=0 AND (b.parquet_sha IS NULL OR coalesce(i.status,'PENDING')!='QUERYABLE')",
                        (generation,),
                    ).fetchone()[0]
                if not remaining:
                    emit("drained", imported_batches=imported, generation=generation)
                    return 0
                if not pending:
                    raise RuntimeError("archive contains an unqueryable or quarantined batch")
            emit("running", imported_batches=imported, generation=generation)
            if not pending:
                stop.wait(.1)
    except Exception as exc:
        # Do not echo credentials, SQL, or untrusted source payloads.
        emit("failed", error=type(exc).__name__)
        return 1
    finally:
        if target:
            target.close()


if __name__ == "__main__":
    raise SystemExit(main())
