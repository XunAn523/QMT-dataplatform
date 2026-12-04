"""Daily diagnostic quota shares the durable audit owner's transaction."""


def reserve_once(root,day,size,identity,*,max_bytes=64*1024*1024,max_records=16384,log=None):
    if log is None:raise ValueError('explicit asynchronous audit owner required for reservation')
    return log.reserve_once(day,size,identity,max_bytes=max_bytes,max_records=max_records)


def reserve(*args,**kwargs):
    raise RuntimeError('legacy JSON-only reservation retired; use reserve_once with the async audit owner')
