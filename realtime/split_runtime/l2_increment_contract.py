"""Pinned user-approved execution rules, separate from quantity/proof policy."""
from dataclasses import replace
from hashlib import sha256
import json,os,re,stat
from pathlib import Path

MODE='USER_APPROVED_WORKING_V1'


def bind_document(policy,document):
    fields={'schema','mode','symbols','quantity_policy_sha256','price_key','snapshot_rule',
            'reference_handling','approval_ref','approval_sha256'}
    if not isinstance(document,dict) or set(document)!=fields:
        raise ValueError('exact working increment execution schema required')
    if (document['schema']!='l2-increment-execution.v1' or document['mode']!=MODE
            or policy.schema!='l2-book-policy.v2' or not policy.quantity_compatible
            or policy.snapshot_profile!='event-time-quote-priority/v1'
            or document['quantity_policy_sha256']!=policy.sha256
            or not isinstance(document['symbols'],list)
            or sorted(document['symbols'])!=list(policy.symbols)
            or document['price_key']!='FINITE_NATIVE_VALUE_EXACT_V1'
            or document['snapshot_rule']!='SOURCE_TIME_QUOTE_PRIORITY_V1'
            or document['reference_handling']!='KNOWN_ORDER_ONLY_V1'
            or not isinstance(document['approval_ref'],str) or not 1<=len(document['approval_ref'].strip())<=512
            or not isinstance(document['approval_sha256'],str)
            or not re.fullmatch('[0-9a-f]{64}',document['approval_sha256'])):
        raise ValueError('unapproved working increment contract')
    body=json.dumps(document,sort_keys=True,separators=(',',':'),allow_nan=False).encode()
    return replace(policy,execution_mode=MODE,execution_contract_sha256=sha256(body).hexdigest())


def load_execution(policy,*,env,allowed_root):
    name=env.get('DATA_PLATFORM_L2_INCREMENT_CONTRACT')
    expected=env.get('DATA_PLATFORM_L2_INCREMENT_CONTRACT_SHA256')
    if not name:
        if expected:raise ValueError('increment contract hash requires a file')
        return policy
    path=Path(name)
    if (not path.is_absolute() or path.parent!=allowed_root or path.is_symlink()
            or any(p.is_symlink() for p in path.parents) or not re.fullmatch('[0-9a-f]{64}',expected or '')):
        raise ValueError('pinned working increment contract path required')
    fd=os.open(path,os.O_RDONLY|getattr(os,'O_NOFOLLOW',0))
    with os.fdopen(fd,'rb') as stream:
        info=os.fstat(stream.fileno())
        if not stat.S_ISREG(info.st_mode) or os.name=='posix' and info.st_mode&0o022:
            raise ValueError('unsafe working increment contract permissions')
        body=stream.read(65537)
    if len(body)>65536 or sha256(body).hexdigest()!=expected:
        raise ValueError('working increment contract size or hash mismatch')
    return bind_document(policy,json.loads(body))
