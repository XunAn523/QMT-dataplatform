"""Compatibility facade used only by the existing HTTP I/O worker thread."""
import asyncio
from uuid import uuid4
from realtime.fit_archive.history import ClickHouse
from .archive import Archive


class HistoryConnection:
    def __init__(self,root,*,dll,dsn,deployment,profile,clickhouse):
        self.runner=asyncio.Runner()
        self.target=ClickHouse(**clickhouse)
        self.closed=False
        try:
            self.archive=self.runner.run(Archive.open(root,dll,dsn,deployment,profile,target=self.target,read_only=True))
        except BaseException:
            self.target.close();self.runner.close();raise

    def snapshot(self,*,profile,run=None,day=None,symbol=None,lease_seconds=300):
        token=uuid4().hex
        result=self.runner.run(self.archive.metadata.snapshot('snapshot:'+token,token,profile=profile,run=run,
            day=day,symbol=symbol,lease_seconds=lease_seconds)).value
        return dict(snapshot=token,generation=result['generation'],coverage=result['coverage'],expires=result['expires_ns']//10**9)

    def page(self,token,**kwargs):
        return self.runner.run(self.archive.page(token,**kwargs))

    def release(self,token):
        self.runner.run(self.archive.metadata.release_snapshot('release:'+token,token))

    def close(self):
        if self.closed:return
        self.closed=True
        try:self.runner.run(self.archive.close())
        finally:self.target.close();self.runner.close()
