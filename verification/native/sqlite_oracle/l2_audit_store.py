"""L2-only bounded audit segments; legacy originals survive realtime cleanup.

All calls belong to the SDK-free exception worker or the stopped-lane review
command. At most sixteen segments are searched by exact primary key. Capacity
exhaustion fails explicitly; no unreviewed row or original file is removed.
"""
from hashlib import sha256
import json,re,shutil,sqlite3,time,os
from uuid import uuid4

from realtime.split_runtime.infra import encode
from realtime.split_runtime.storage import ExceptionLog


class SegmentedL2Log:
    def __init__(self,owner,*,segment_bytes=64*1024*1024,max_total_bytes=1024*1024*1024,
                 max_segments=16,min_free_bytes=5*1024**3):
        owner.guard()
        if (owner.lane!='l2' or type(segment_bytes) is not int or segment_bytes<64*1024
                or type(max_total_bytes) is not int or max_total_bytes<segment_bytes
                or type(max_segments) is not int or not 1<=max_segments<=16
                or type(min_free_bytes) is not int or min_free_bytes<0):
            raise ValueError('invalid L2 audit capacity')
        self.owner,self.segment_bytes,self.max_total_bytes=owner,segment_bytes,max_total_bytes
        self.max_segments,self.min_free_bytes=max_segments,min_free_bytes
        self.handles={};self.segment_paths=[];self.active_path=None;self.rotations=0;self._sealed_clean=set()
        paths=sorted(owner.root.glob('l2-audit-[0-9][0-9][0-9][0-9][0-9][0-9].sqlite3'))
        if len(paths)>max_segments:raise RuntimeError('L2 audit segment capacity exceeded')
        order=owner.root/'l2-audit-order.json'
        if order.is_symlink():raise ValueError('L2 audit order symlink')
        if paths:
            if not order.is_file() or order.stat().st_size>4096:raise RuntimeError('L2 audit order missing/oversized')
            value=json.loads(order.read_bytes());names=value.get('segments',[])
            if (value.get('schema')!='l2-audit-order.v1' or len(names)!=len(set(names))
                    or set(names)-{p.name for p in paths}):raise RuntimeError('L2 audit order mismatch')
            ordered=[owner.root/n for n in names]
            for path in paths:
                if path not in ordered:
                    # A crash may leave a newly created empty file before its
                    # activation receipt, never an unrecorded financial write.
                    with sqlite3.connect(path.as_uri()+'?mode=ro',uri=True) as db:
                        if db.execute('SELECT 1 FROM incidents LIMIT 1').fetchone():
                            raise RuntimeError('unrecorded nonempty audit segment')
                    ordered.append(path)
            paths=ordered
        try:
            for name in ('l2-exceptions.sqlite3','l2-exception-aggregates.sqlite3'):
                path=owner.root/name
                if path.exists() or path.is_symlink():self._open(path,create=False)
            for path in paths:
                self._open(path,create=False);self.segment_paths.append(path)
            if paths:self.active_path=paths[-1]
            self._capacity(0)
        except BaseException:self.close();raise

    def _open(self,path,*,create):
        if path.is_symlink() or path.parent!=self.owner.root:
            raise ValueError('L2 audit symlink/path rejected')
        log=ExceptionLog.__new__(ExceptionLog)
        log.owner,log.path,log.max_bytes=self.owner,path,self.segment_bytes
        log.db=sqlite3.connect(path,isolation_level=None,timeout=1)
        try:
            log.db.execute('PRAGMA cache_size=-1024')
            if create:
                log.db.execute('PRAGMA journal_mode=DELETE');log.db.execute('PRAGMA synchronous=FULL')
                pages=self.segment_bytes//log.db.execute('PRAGMA page_size').fetchone()[0]
                log.db.execute(f'PRAGMA max_page_count={pages}')
                log.db.executescript('''CREATE TABLE IF NOT EXISTS incidents(
                  id TEXT PRIMARY KEY,v BLOB,reviewed INTEGER DEFAULT 0,synced INTEGER DEFAULT 0);
                  CREATE TABLE IF NOT EXISTS reviews(id TEXT,reviewer TEXT,action TEXT,at_ns INTEGER,content_sha256 TEXT);
                  CREATE INDEX IF NOT EXISTS incidents_unsynced ON incidents(synced);
                  CREATE INDEX IF NOT EXISTS reviews_exact ON reviews(id,action);''')
            elif path in self.segment_paths or path.name.startswith('l2-audit-'):
                pages=self.segment_bytes//log.db.execute('PRAGMA page_size').fetchone()[0]
                if log.db.execute(f'PRAGMA max_page_count={pages}').fetchone()[0]>pages:
                    raise RuntimeError('existing L2 audit segment exceeds capacity')
            self.handles[path]=log
            return log
        except BaseException:log.close();raise

    def _capacity(self,extra):
        owned=set(self.handles)|set(self.owner.root.glob('l2-audit-*.sqlite3'))
        if len(owned)>52 or any(p.is_symlink() for p in owned):raise RuntimeError('L2 audit namespace capacity/path')
        if sum(p.stat().st_size for p in owned)+extra>self.max_total_bytes:
            raise RuntimeError('L2 audit total capacity exhausted; review required')
        if shutil.disk_usage(self.owner.root).free<self.min_free_bytes+extra:
            raise RuntimeError('L2 audit disk reserve capacity exhausted')

    def _activate(self,path):
        order=[p for p in self.segment_paths if p!=path]+[path]
        target=self.owner.root/'l2-audit-order.json';temporary=target.with_name('.audit-order-'+uuid4().hex)
        fd=os.open(temporary,os.O_WRONLY|os.O_CREAT|os.O_EXCL|getattr(os,'O_NOFOLLOW',0),0o600)
        with os.fdopen(fd,'wb') as f:
            f.write(encode(dict(schema='l2-audit-order.v1',segments=[p.name for p in order])));f.flush();os.fsync(f.fileno())
        os.replace(temporary,target)
        if hasattr(os,'O_DIRECTORY'):
            fd=os.open(self.owner.root,os.O_RDONLY|os.O_DIRECTORY)
            try:os.fsync(fd)
            finally:os.close(fd)
        log=self.handles.pop(path);self.handles[path]=log
        self.segment_paths=order;self.active_path=path;self._sealed_clean.discard(path);self.rotations+=1

    def _room(self,path,size,maintenance=False):
        db=self.handles[path].db
        page=db.execute('PRAGMA page_size').fetchone()[0]
        used=(db.execute('PRAGMA page_count').fetchone()[0]-db.execute('PRAGMA freelist_count').fetchone()[0])*page
        reserve=0 if maintenance else max(16384,min(512*1024,self.segment_bytes//4))
        return used+size*2+reserve<=self.segment_bytes

    def _rotate(self,size=0):
        for path in self.segment_paths:
            if (path!=self.active_path and not self.handles[path].db.execute('SELECT 1 FROM incidents LIMIT 1').fetchone()
                    and self._room(path,size)):
                self._activate(path);return
        if len(self.segment_paths)>=self.max_segments:
            raise RuntimeError('L2 audit segment capacity exhausted; review required')
        self._capacity(self.segment_bytes)
        number=1+max((int(p.stem.rsplit('-',1)[1]) for p in self.segment_paths),default=0)
        path=self.owner.root/('l2-audit-%06d.sqlite3'%number)
        if path.exists() or path.is_symlink():raise RuntimeError('L2 audit segment collision')
        self._open(path,create=True);self._activate(path)

    def _write(self,operation,size,*,maintenance=False):
        self.owner.guard();self._capacity(0)
        if size*2+16384>self.segment_bytes:raise ValueError('L2 audit single row capacity exceeded')
        if self.active_path is None or not self._room(self.active_path,size,maintenance):
            self._rotate(size)
        for attempt in range(2):
            try:return operation(self.handles[self.active_path])
            except sqlite3.OperationalError as error:
                if (getattr(error,'sqlite_errorcode',0)&255)!=sqlite3.SQLITE_FULL or attempt:raise
                self._rotate(size)

    def _copies(self,identity):
        for path,log in reversed(tuple(self.handles.items())):
            row=log.db.execute('SELECT v,synced FROM incidents WHERE id=?',(identity,)).fetchone()
            if row is not None:yield log,json.loads(row[0]),row[1]

    def get(self,identity):
        self.owner.guard()
        if self.is_cleared(identity):return None
        return next((row for _,row,_ in self._copies(identity)),None)

    def contains(self,identity):return self.get(identity) is not None

    @staticmethod
    def _covers(new,old):
        a,b=json.loads(new['details']),json.loads(old['details'])
        return (all(new[k]==old[k] for k in ('incident_id','trading_date','symbol','code'))
            and a.get('first_at_utc_ns')==b.get('first_at_utc_ns')
            and a.get('first_details')==b.get('first_details')
            and a.get('occurrences',0)>=b.get('occurrences',0)
            and a.get('last_at_utc_ns',0)>=b.get('last_at_utc_ns',0))

    def record_aggregate(self,key,value,*,allow_covered=False):
        identity=sha256(key.encode()).hexdigest()[:32];old=self.get(identity)
        if old:
            if old['reviewed']:raise RuntimeError('reviewed incident cannot be overwritten')
            before=json.loads(old['details']);after=value['aggregate']
            if (before['first_at_utc_ns']!=after['first_at_utc_ns']
                    or before['first_details']!=after['first_details']):
                raise RuntimeError('audit cumulative prefix changed')
            if before['occurrences']>after['occurrences']:
                if allow_covered:return old
                raise RuntimeError('audit cumulative counter rollback')
        return self._write(lambda log:log.record_aggregate(key,value,allow_covered=allow_covered),len(encode(value))+512)

    def pending(self,limit=32):
        if not 1<=limit<=32:raise ValueError('bounded audit pending limit required')
        found={}
        for log in reversed(tuple(self.handles.values())):
            if log.path in self._sealed_clean:continue
            pending=log.pending(limit)
            if not pending and log.path!=self.active_path:self._sealed_clean.add(log.path)
            for row in pending:
                identity=row['incident_id']
                if self.is_cleared(identity):continue
                canonical=next(self._copies(identity),None)
                if canonical is None:continue
                _,current,synced=canonical
                if synced:
                    if self._covers(current,row):log.confirm(row)
                else:found[identity]=current
                if len(found)>=limit:return list(found.values())
        return list(found.values())

    def confirm(self,row):
        for log,old,_ in self._copies(row['incident_id']):
            if old['content_sha256']==row['content_sha256'] or self._covers(row,old):log.confirm(old)

    def is_cleared(self,identity):
        return any(log.db.execute("SELECT 1 FROM reviews WHERE id=? AND action='CLEAR' LIMIT 1",(identity,)).fetchone()
                   for log in reversed(tuple(self.handles.values())))

    def import_row(self,row):
        return self._write(lambda log:log.import_row(row),len(encode(row)))

    def review(self,identity,reviewer):
        row=self.get(identity)
        if row is None:raise ValueError('unknown incident')
        def apply(log):
            log.import_row(row)
            return log.review(identity,reviewer)
        return self._write(apply,len(encode(row))+2048,maintenance=True)

    def clear_reviewed(self,identity):
        row=self.get(identity)
        if row is None or row['reviewed']!=1:raise ValueError('review required before clearing exception')
        def tombstone(log):
            log.db.execute('INSERT INTO reviews VALUES(?,?,?,?,?)',
                (identity,row['reviewer'],'CLEAR',time.time_ns(),row['content_sha256']))
        self._write(tombstone,1024,maintenance=True)
        for log,_,_ in tuple(self._copies(identity)):
            log.db.execute('DELETE FROM incidents WHERE id=?',(identity,))

    def metrics(self):
        return dict(schema='l2-audit-segments.v1',segments=len(self.segment_paths),
            retained_files=len(self.handles),bytes=sum(p.stat().st_size for p in self.handles),
            segment_limit_bytes=self.segment_bytes,total_limit_bytes=self.max_total_bytes,
            max_segments=self.max_segments,rotations=self.rotations,unreviewed_auto_deleted=0,
            warning=sum(p.stat().st_size for p in self.handles)>=self.max_total_bytes*0.8)

    def close(self):
        for log in self.handles.values():log.close()
        self.handles.clear()
