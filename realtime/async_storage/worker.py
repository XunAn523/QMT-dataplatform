"""Private storage process; no business Book publisher is present here."""
import asyncio
from dataclasses import asdict
from hashlib import sha256
import os
import json
import sys
import traceback

from realtime.fit_archive.records import canonical
from realtime.fit_archive.history import ClickHouse
from .archive import Archive
from .native import Configuration
from .transport import read_control,read_frame,write_control,PAYLOAD_BYTES


def failure(error):
    # No exception messages, SQL, configuration or credentials cross diagnostics.
    causes=[];current=error
    while current is not None and len(causes)<8:
        causes.append(dict(type=type(current).__name__,sqlstate=getattr(current,'sqlstate',None),errno=getattr(current,'errno',None)))
        current=current.__cause__
    return dict(kind='failed',error=type(error).__name__,causes=causes,frames=[dict(file=os.path.basename(f.filename),
        line=f.lineno,function=f.name) for f in traceback.extract_tb(error.__traceback__)[-8:]])


async def run():
    archive=target=None
    housekeeping=reader=None
    service_identity={}
    stopping=asyncio.Event();import_lock=asyncio.Lock();output_lock=asyncio.Lock()
    async def emit(value):
        async with output_lock:
            await asyncio.to_thread(write_control,sys.stdout.buffer,dict(value,pid=os.getpid(),**service_identity))
    try:
        config=await asyncio.to_thread(read_control,sys.stdin.buffer)
        if config is None or config.get('kind')!='configure':raise ValueError('storage configuration required')
        service_identity.update(epoch=config['native']['epoch'],deployment=config['deployment'])
        target=await asyncio.to_thread(ClickHouse,**config['clickhouse'])
        archive=await Archive.open(config['root'],config['dll'],config['dsn'],config['deployment'],config['profile'],
                                   target=target,config=Configuration(**config['native']))
        await archive.initialize_history()
        await emit(dict(kind='ready',generation=archive.generation))

        async def import_loop():
            while not stopping.is_set():
                async with import_lock:
                    batches=await archive.metadata.archive_work(archive.generation,limit=4)
                    for batch in batches:await archive.ingest(batch['batch_id'])
                    await archive.collect_journals(limit=4)
                try:await asyncio.wait_for(stopping.wait(),.05)
                except TimeoutError:pass
        housekeeping=asyncio.create_task(import_loop())
        def import_done(task):
            if not task.cancelled() and task.exception() is not None:
                asyncio.create_task(emit(failure(task.exception())))
        housekeeping.add_done_callback(import_done)
        inbox=asyncio.Queue(maxsize=64)
        def read_message():
            header=read_control(sys.stdin.buffer)
            payload=read_frame(sys.stdin.buffer,PAYLOAD_BYTES) if header and header.get('kind')=='append' else None
            return header,payload
        async def receive():
            while True:
                message=await asyncio.to_thread(read_message)
                await inbox.put(message)
                if message[0] is None:return
        reader=asyncio.create_task(receive())
        reader.add_done_callback(import_done)
        deferred=None
        while True:
            if deferred is None:command,payload=await inbox.get()
            else:command,payload=deferred;deferred=None
            if command is None:raise EOFError('storage owner disappeared before close')
            if command.get('epoch')!=service_identity['epoch']:raise ValueError('obsolete storage request epoch')
            if housekeeping.done():await housekeeping
            kind=command['kind']
            if kind=='append':
                commands=[];bodies=[];count=0;used=2
                deadline=asyncio.get_running_loop().time()+.02
                while True:
                    if command.get('epoch')!=service_identity['epoch']:raise ValueError('obsolete grouped request epoch')
                    if payload is None or sha256(payload).hexdigest()!=command['sha256']:
                        raise ValueError('storage payload checksum differs')
                    rows=json.loads(payload)
                    if rows[0]['seq']!=command['first'] or rows[-1]['end']!=command['last'] or rows[0]['stream']!=command['meta']:
                        raise ValueError('storage payload identity differs')
                    if commands and (commands[-1]['last']+1!=command['first'] or commands[-1]['meta']!=command['meta']
                                     or count+len(rows)>1024 or used+len(payload)>PAYLOAD_BYTES):
                        deferred=(command,payload);break
                    commands.append(command);bodies.append(payload[1:-1]);count+=len(rows);used+=len(payload)-1
                    remaining=deadline-asyncio.get_running_loop().time()
                    if len(commands)==64 or remaining<=0:break
                    try:command,payload=await asyncio.wait_for(inbox.get(),remaining)
                    except TimeoutError:break
                    if command is None or command.get('kind')!='append':deferred=(command,payload);break
                await archive.append_payload(b'['+b','.join(bodies)+b']')
                for acknowledged in commands:
                    await emit(dict(kind='ack',id=acknowledged['id'],sha256=acknowledged['sha256'],last=acknowledged['last']))
                continue
            else:
                expected=sha256(canonical({k:v for k,v in command.items() if k!='sha256'})).hexdigest()
                if expected!=command['sha256']:raise ValueError('storage control checksum differs')
                if kind=='open':await archive.start_stream(command['meta'])
                elif kind=='seal':await archive.seal(command['meta'],command['prefix'])
                elif kind=='close':
                    stopping.set();await housekeeping
                    async with import_lock:await archive.drain_history()
                    await emit(dict(kind='closed',id=command['id'],sha256=command['sha256'],metrics=archive.metrics))
                    return 0
                else:raise ValueError('unsupported private storage command')
            await emit(dict(kind='ack',id=command['id'],sha256=command['sha256'],last=command.get('last')))
    except Exception as exc:
        await emit(failure(exc))
        return 1
    finally:
        stopping.set()
        if housekeeping:
            housekeeping.cancel();await asyncio.gather(housekeeping,return_exceptions=True)
        if reader:
            reader.cancel();await asyncio.gather(reader,return_exceptions=True)
        if archive:await archive.close()
        if target:await asyncio.to_thread(target.close)


if __name__=='__main__':raise SystemExit(asyncio.run(run()))
