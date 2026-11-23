"""Independent, root-owned ClickHouse connection configuration for Hikyuu."""
import json
import os
from pathlib import Path
import stat
from urllib.parse import urlsplit


CONFIG = Path('/etc/data-platform/hikyuu/clickhouse.json')
MAX_CONFIG_BYTES = 16384
READER = r'''
import json, sys
sys.dont_write_bytecode = True
sys.path.insert(0, '/data/projects/test_home/data-platform/historical/hikyuu/migration')
from hikyuu_clickhouse_auth import load_auth
print(json.dumps(load_auth()))
'''


def validate_auth(value):
    if (not isinstance(value, dict) or set(value) != {'url', 'usr', 'pwd'}
            or any(not isinstance(value[name], str) or not value[name]
                   for name in ('url', 'usr', 'pwd'))
            or any('\r' in value[name] or '\n' in value[name]
                   for name in ('usr', 'pwd'))):
        raise ValueError('Invalid Hikyuu ClickHouse connection configuration')
    try:
        endpoint = urlsplit(value['url'])
        valid = (endpoint.scheme in ('http', 'https')
                 and endpoint.hostname in ('localhost', '127.0.0.1', '::1')
                 and not endpoint.username and not endpoint.password
                 and not endpoint.query and not endpoint.fragment)
    except ValueError:
        valid = False
    if not valid:
        raise ValueError('Hikyuu ClickHouse endpoint must be local and credential-free')
    return value


def load_auth(path=None):
    path = CONFIG if path is None else Path(path)
    try:
        descriptor = os.open(path, os.O_RDONLY | getattr(os, 'O_NOFOLLOW', 0))
    except OSError:
        raise ValueError('Hikyuu ClickHouse configuration is missing or unreadable') from None
    with os.fdopen(descriptor, 'r', encoding='utf-8') as stream:
        details = os.fstat(stream.fileno())
        if (not stat.S_ISREG(details.st_mode) or details.st_uid != 0
                or details.st_gid != 0 or stat.S_IMODE(details.st_mode) != 0o600):
            raise ValueError('Hikyuu ClickHouse configuration must be root:root mode 600')
        if details.st_size > MAX_CONFIG_BYTES:
            raise ValueError('Hikyuu ClickHouse configuration is too large')
        try:
            raw = stream.read(MAX_CONFIG_BYTES + 1)
            if len(raw.encode('utf-8')) > MAX_CONFIG_BYTES:
                raise ValueError('Configuration grew while reading')
            value = json.loads(raw)
        except (ValueError, UnicodeError):
            raise ValueError('Invalid Hikyuu ClickHouse configuration JSON') from None
    return validate_auth(value)
