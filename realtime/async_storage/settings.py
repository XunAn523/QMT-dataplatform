"""Explicit identities for auxiliary and stopped-lane administration."""
from hashlib import sha256
import os
from pathlib import Path


def audit_settings(config,root,lane,*,component='audit'):
    value=config.get('async_storage',{})
    if value.get('enabled') is not True:raise ValueError('async_storage.enabled=true required for audit')
    dsn=os.environ.get('QMT_STORAGE_DSN')
    if not dsn:raise ValueError('QMT_STORAGE_DSN required for audit')
    return dict(root=Path(root)/(component+'-'+lane),dll=value['library'],dsn=dsn,
        deployment=value['deployment']+':'+component+'-'+lane,
        profile=value.get('profile',sha256(b'qmt.audit.v1:'+lane.encode()).hexdigest()))
