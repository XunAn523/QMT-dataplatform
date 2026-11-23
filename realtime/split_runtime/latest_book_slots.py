"""Volatile per-symbol Book mailboxes. No blocking locks or Book history.

Linux production mappings are strictly inside /dev/shm. Range locks protect a
copy, never a WS send. Contention defers the newest owner-local value, not input
processing. Portable file mappings are available only to explicit offline tests.
"""
from contextlib import contextmanager
from collections import deque
from pathlib import Path
from hashlib import sha256
from uuid import uuid4
import errno,json,mmap,os,re,socket,stat,struct,sys,threading,time

SCHEMA='l2-latest-slots.v1';HEADER=4096;META=struct.Struct('!QIIQ')
MAX_TOTAL=16*1024**2;DEFAULT_CAPACITY=65536

def owner_start(pid):
    if sys.platform!='linux':return None
    try:return (Path('/proc')/str(pid)/'stat').read_text().rsplit(')',1)[1].split()[19]
    except FileNotFoundError:raise ProcessLookupError('Book owner exited') from None

def directory(test_root=None):
    if test_root is not None:root=Path(test_root).absolute()
    else:
        if sys.platform!='linux':raise RuntimeError('latest Book production IPC requires Linux tmpfs')
        if not any(p.split()[1:3]==['/dev/shm','tmpfs'] for p in Path('/proc/mounts').read_text().splitlines()):
            raise RuntimeError('Book mappings require /dev/shm tmpfs')
        root=Path('/dev/shm')/('data-platform-l2-latest-'+str(os.geteuid()))
    root.mkdir(mode=0o700,parents=True,exist_ok=True)
    if any(p.is_symlink() for p in (root,*root.parents)):raise ValueError('slot directory symlink')
    if hasattr(os,'geteuid') and root.stat().st_uid!=os.geteuid():raise ValueError('slot directory owner')
    if sys.platform=='linux' and root.stat().st_mode&0o077:raise ValueError('private slot directory required')
    return root

@contextmanager
def locked(fd,offset):
    acquired=False
    try:
        if os.name=='nt':
            import msvcrt
            os.lseek(fd,offset,0)
            try:msvcrt.locking(fd,msvcrt.LK_NBLCK,1);acquired=True
            except OSError as e:
                if e.errno not in (errno.EACCES,errno.EAGAIN,errno.EDEADLK):raise
        else:
            import fcntl
            try:fcntl.lockf(fd,fcntl.LOCK_EX|fcntl.LOCK_NB,1,offset);acquired=True
            except OSError as e:
                if e.errno not in (errno.EACCES,errno.EAGAIN):raise
        yield acquired
    finally:
        if acquired:
            if os.name=='nt':
                os.lseek(fd,offset,0);msvcrt.locking(fd,msvcrt.LK_UNLCK,1)
            else:fcntl.lockf(fd,fcntl.LOCK_UN,1,offset)

class ReaderClaim:
    def __init__(self,root,name='reader.lock'):
        self.fd=os.open(root/name,os.O_RDWR|os.O_CREAT|getattr(os,'O_NOFOLLOW',0),0o600)
        if os.fstat(self.fd).st_size==0:os.write(self.fd,b'0')
        self.guard=self._guard()
        if not self.guard.__enter__():
            self.guard.__exit__(None,None,None);os.close(self.fd);raise RuntimeError('one Book slot reader required')
    def close(self):
        if self.fd is not None:self.guard.__exit__(None,None,None);os.close(self.fd);self.fd=None
    @contextmanager
    def _guard(self):
        if os.name=='nt':
            with locked(self.fd,0) as acquired:yield acquired
        else:
            import fcntl
            try:fcntl.flock(self.fd,fcntl.LOCK_EX|fcntl.LOCK_NB)
            except BlockingIOError:yield False;return
            try:yield True
            finally:fcntl.flock(self.fd,fcntl.LOCK_UN)

class SlotWriter:
    def __init__(self,*,symbols,book_epoch,producer_boot_epoch,test_root=None,capacity=DEFAULT_CAPACITY,enable_notifications=None):
        self.root=directory(test_root);self.closed=False;self.thread=threading.get_ident()
        if not symbols or len(symbols)>100 or len(set(symbols))!=len(symbols):raise ValueError('slot symbol scope')
        if not 4096<=capacity<=2*1024**2:raise ValueError('slot capacity')
        size=HEADER+len(symbols)*(64+capacity)
        if size>MAX_TOTAL:raise ValueError('slot total budget')
        nonce=uuid4().hex;self.path=self.root/('book-'+nonce+'.shm')
        self.descriptor=dict(schema=SCHEMA,nonce=nonce,symbols=list(symbols),capacity=capacity,
            book_epoch=book_epoch,producer_boot_epoch=producer_boot_epoch,owner_pid=os.getpid(),
            owner_start=owner_start(os.getpid()),size=size)
        body=json.dumps(self.descriptor,separators=(',',':')).encode()
        self.notification_body=body
        if len(body)+4>HEADER:raise ValueError('slot descriptor budget')
        self.claim=ReaderClaim(self.root,'writer.lock')
        try:
            stale=list(self.root.glob('book-*.shm'))
            if len(stale)>8:raise ValueError('orphan slot inventory bound')
            for path in stale:
                info=path.lstat()
                if not re.fullmatch('book-[a-f0-9]{32}\\.shm',path.name) or not stat.S_ISREG(info.st_mode):raise ValueError('orphan slot identity')
                if hasattr(os,'geteuid') and info.st_uid!=os.geteuid():raise ValueError('orphan slot owner')
                with path.open('rb') as f:
                    n=struct.unpack('!I',f.read(4))[0]
                    if not 0<n<HEADER-4:raise ValueError('orphan header size')
                    old=json.loads(f.read(n))
                if old.get('schema')!=SCHEMA or old.get('nonce')!=path.stem[5:]:raise ValueError('orphan header identity')
                path.unlink()  # writer lease proves no other compliant writer; reader mappings remain valid until detach.
            self.fd=os.open(self.path,os.O_CREAT|os.O_EXCL|os.O_RDWR|getattr(os,'O_NOFOLLOW',0),0o600)
            os.ftruncate(self.fd,size);self.memory=mmap.mmap(self.fd,size)
            self.memory[:4]=struct.pack('!I',len(body));self.memory[4:4+len(body)]=body
        except BaseException:
            if hasattr(self,'fd'):os.close(self.fd)
            self.path.unlink(missing_ok=True);self.claim.close();raise
        self.capacity=capacity;self.offsets={s:HEADER+i*(64+capacity) for i,s in enumerate(symbols)}
        self.pending={};self.dirty=deque();self.dirty_set=set();self.last={}
        self.stats=dict(offered=0,committed=0,pending_replaced=0,contended=0,notifications=0,
            notification_coalesced=0,notification_unavailable=0,commit_max_ns=0,deferred_max_ns=0,unread_overwrites=0)
        self.notification=None
        if enable_notifications is None:enable_notifications=test_root is None
        if enable_notifications:
            if sys.platform!='linux':self.close();raise RuntimeError('Unix Book notifications require Linux')
            self.notification=socket.socket(socket.AF_UNIX,socket.SOCK_DGRAM);self.notification.setblocking(False)

    def _guard(self):
        if self.closed or threading.get_ident()!=self.thread:raise RuntimeError('single live Book writer required')

    def offer(self,symbol,sequence,header,body):
        self._guard()
        if symbol not in self.offsets or type(sequence) is not int or sequence<=self.last.get(symbol,0):
            raise ValueError('slot identity regression or unknown symbol')
        if not isinstance(header,bytes) or not isinstance(body,bytes) or not header or not body:
            raise ValueError('immutable Book wire required')
        if len(header)+len(body)>self.capacity:raise ValueError('slot wire capacity exceeded')
        self.last[symbol]=sequence;self.stats['offered']+=1
        self.stats['pending_replaced']+=int(symbol in self.pending)
        self.pending[symbol]=(sequence,header,body,time.monotonic_ns())
        if symbol not in self.dirty_set:self.dirty.append(symbol);self.dirty_set.add(symbol)
        return self._commit(symbol)

    def _commit(self,symbol):
        value=self.pending.get(symbol)
        if value is None:return True
        seq,header,body,queued=value;offset=self.offsets[symbol];started=time.monotonic_ns()
        with locked(self.fd,offset) as acquired:
            if not acquired:self.stats['contended']+=1;return False
            previous=struct.unpack_from('!Q',self.memory,offset)[0]
            acknowledged=struct.unpack_from('!Q',self.memory,offset+32)[0]
            self.stats['unread_overwrites']+=int(previous>acknowledged)
            pos=offset+64;self.memory[pos:pos+len(header)]=header
            self.memory[pos+len(header):pos+len(header)+len(body)]=body
            self.memory[offset:offset+META.size]=META.pack(seq,len(header),len(body),time.monotonic_ns())
        self.pending.pop(symbol);self.stats['committed']+=1
        ended=time.monotonic_ns();self.stats['commit_max_ns']=max(self.stats['commit_max_ns'],ended-started)
        self.stats['deferred_max_ns']=max(self.stats['deferred_max_ns'],ended-queued)
        if self.notification is not None:
            try:self.notification.sendto(self.notification_body,str(self.root/'notify.sock'));self.stats['notifications']+=1
            except BlockingIOError:self.stats['notification_coalesced']+=1
            except OSError as e:
                if e.errno not in (errno.ENOENT,errno.ECONNREFUSED):raise
                self.stats['notification_unavailable']+=1
        return True

    def flush(self,*,limit=4,budget_ns=100000):
        self._guard();start=time.monotonic_ns();count=0
        while self.dirty and count<limit and time.monotonic_ns()-start<budget_ns:
            symbol=self.dirty.popleft();self.dirty_set.remove(symbol);count+=1
            if not self._commit(symbol):self.dirty.append(symbol);self.dirty_set.add(symbol)
        return count

    def metrics(self):return dict(self.stats,pending=len(self.pending),mapping_bytes=len(self.memory),
        slots=len(self.offsets),capacity_per_slot=self.capacity,policy='nonblocking_copy_lock; latest_pending_per_symbol; no_history')

    def close(self):
        if self.closed:return
        self.closed=True;self.memory.close();os.close(self.fd)
        if self.notification is not None:self.notification.close()
        self.path.unlink(missing_ok=True);self.pending.clear();self.dirty.clear();self.dirty_set.clear()
        self.claim.close()

class SlotReader:
    def __init__(self,descriptor,*,symbols,producer_boot_epoch,test_root=None,claim=True):
        self.root=directory(test_root);self.claim=ReaderClaim(self.root) if claim else None
        self.fd=None;self.memory=None;self.thread=threading.get_ident();self.last={};self.cursor=0
        self.stats=dict(read=0,unchanged=0,contended=0)
        try:
            required={'schema','nonce','symbols','capacity','book_epoch','producer_boot_epoch','owner_pid','owner_start','size'}
            if (set(descriptor)!=required or descriptor['schema']!=SCHEMA or
                not isinstance(descriptor['nonce'],str) or not re.fullmatch('[a-f0-9]{32}',descriptor['nonce']) or
                tuple(descriptor['symbols'])!=tuple(symbols) or descriptor['producer_boot_epoch']!=producer_boot_epoch):
                raise ValueError('slot descriptor identity')
            cap=descriptor['capacity'];size=descriptor['size']
            if type(cap) is not int or not 4096<=cap<=2*1024**2 or type(size) is not int or not 0<size<=MAX_TOTAL:
                raise ValueError('slot descriptor capacity')
            if size!=HEADER+len(symbols)*(64+cap):raise ValueError('slot descriptor size')
            if type(descriptor['owner_pid']) is not int or descriptor['owner_pid']<=0:raise ValueError('slot owner PID')
            if sys.platform=='linux' and owner_start(descriptor['owner_pid'])!=descriptor['owner_start']:
                raise ProcessLookupError('Book owner generation changed')
            self.fd=os.open(self.root/('book-'+descriptor['nonce']+'.shm'),os.O_RDWR|getattr(os,'O_NOFOLLOW',0))
            info=os.fstat(self.fd)
            if not stat.S_ISREG(info.st_mode) or info.st_size!=size:raise ValueError('slot file type/size')
            if hasattr(os,'geteuid') and info.st_uid!=os.geteuid():raise ValueError('slot file owner')
            self.memory=mmap.mmap(self.fd,size)
            n=struct.unpack('!I',self.memory[:4])[0]
            if not 0<n<HEADER-4 or json.loads(self.memory[4:4+n])!=descriptor:raise ValueError('slot header identity')
            self.descriptor=dict(descriptor);self.symbols=tuple(symbols);self.capacity=cap
        except BaseException:self.close();raise

    def read(self,*,limit=64):return list(self.iter_read(limit=limit))

    def iter_read(self,*,limit=64):
        if self.memory is None or threading.get_ident()!=self.thread:raise RuntimeError('single live slot reader required')
        for _ in range(min(limit,len(self.symbols))):
            index=self.cursor;self.cursor=(index+1)%len(self.symbols);symbol=self.symbols[index]
            offset=HEADER+index*(64+self.capacity)
            with locked(self.fd,offset) as acquired:
                if not acquired:self.stats['contended']+=1;continue
                seq,h,b,committed=META.unpack(self.memory[offset:offset+META.size])
                if not seq or seq==self.last.get(symbol):self.stats['unchanged']+=1;continue
                if seq<self.last.get(symbol,0) or not h or not b or h+b>self.capacity:raise ValueError('invalid committed Book slot')
                start=offset+64;header=self.memory[start:start+h];body=self.memory[start+h:start+h+b]
                struct.pack_into('!Q',self.memory,offset+32,seq)
            previous=self.last.get(symbol,0);self.last[symbol]=seq;self.stats['read']+=1
            # Global publication sequence includes other symbols/status, so no guessed per-symbol skipped count.
            yield symbol,seq,header,body,committed,time.monotonic_ns()

    def close(self):
        if self.memory is not None:self.memory.close();self.memory=None
        if self.fd is not None:os.close(self.fd);self.fd=None
        if self.claim is not None:self.claim.close();self.claim=None

class SlotNotifications:
    def __init__(self,*,test_root=None):
        if sys.platform!='linux':raise RuntimeError('Unix Book notifications require Linux')
        self.root=directory(test_root);self.claim=ReaderClaim(self.root);self.path=self.root/'notify.sock'
        self.socket=None;self.drained=0
        try:
            if self.path.exists():
                if not stat.S_ISSOCK(self.path.lstat().st_mode):raise ValueError('notification path is not a socket')
                self.path.unlink()
            self.socket=socket.socket(socket.AF_UNIX,socket.SOCK_DGRAM)
            self.socket.setblocking(False);self.socket.bind(str(self.path));os.chmod(self.path,0o600)
        except BaseException:self.close();raise
    def drain(self,limit=64):
        count=0;descriptors=[];seen=set()
        while count<limit:
            try:
                body=self.socket.recv(HEADER);count+=1
                if body not in seen:
                    if len(seen)>=8:raise ValueError('notification descriptor budget')
                    descriptors.append(body);seen.add(body)
            except BlockingIOError:break
        self.drained+=count;return descriptors
    def close(self):
        if self.socket is not None:self.socket.close();self.socket=None;self.path.unlink(missing_ok=True)
        if self.claim is not None:self.claim.close();self.claim=None
