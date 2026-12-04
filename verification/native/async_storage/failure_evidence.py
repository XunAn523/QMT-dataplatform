"""Persist a failed case immediately, before a suite deadline can hide its trace."""
import json
from pathlib import Path
import re


def pytest_addoption(parser):
    parser.addoption('--as4-failures',help='append bounded failure evidence as JSONL')


def pytest_configure(config):
    path=config.getoption('--as4-failures')
    if path:config.pluginmanager.register(Writer(Path(path)))


class Writer:
    def __init__(self,path):self.path=path
    def pytest_runtest_logreport(self,report):
        if not report.failed:return
        detail=report.longreprtext
        detail=re.sub(r'([a-z][a-z0-9+.-]*://)[^\s/@]+:[^\s/@]+@',r'\1<redacted>@',detail,flags=re.I)
        detail=re.sub(r'(?i)((?:password|secret|token|dsn)\s*[:=]\s*)[^\s,;]+',r'\1<redacted>',detail)
        value=dict(nodeid=report.nodeid[:1024],phase=report.when,duration_seconds=report.duration,
            detail=detail[:65536],detail_truncated=len(detail)>65536)
        with self.path.open('a',encoding='utf8') as handle:
            handle.write(json.dumps(value,ensure_ascii=True)+'\n');handle.flush()
