"""Independent Hikyuu auth, including the actual subprocess reader contract."""
import io
import json
import os
from pathlib import Path
import stat
from tempfile import TemporaryDirectory
from types import SimpleNamespace
import unittest
from unittest.mock import patch
from urllib.error import HTTPError

import hikyuu_clickhouse_auth as target
from import_first_minute_day import MinuteDB
from prepare_hikyuu_daily_incremental import market_watermark
from probe_qmt_920680 import READER


class CredentialReaderTests(unittest.TestCase):
    def setUp(self):
        directory = TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.path = Path(directory.name) / 'clickhouse.json'
        self.auth = dict(url='http://127.0.0.1:8123', usr='hkyuu_admin',
                         pwd='fixture-secret')
        self.path.write_text(json.dumps(self.auth), encoding='utf-8')
        self.addCleanup(patch.stopall)
        patch.object(target, 'CONFIG', self.path).start()
        real_fstat = os.fstat

        def secure_stat(descriptor):
            details = real_fstat(descriptor)
            return SimpleNamespace(st_uid=0, st_gid=0,
                                   st_mode=stat.S_IFREG | 0o600,
                                   st_size=details.st_size)

        self.fstat = patch.object(target.os, 'fstat', side_effect=secure_stat).start()

    def test_reader_authenticates_without_qmt_service_or_process_environment(self):
        stream = io.StringIO()
        with patch('subprocess.check_output',
                   side_effect=AssertionError('QMT service must not be queried')), \
                patch('sys.stdout', stream):
            exec(READER, {})
        auth = json.loads(stream.getvalue())

        class Response:
            def __enter__(self):
                return self

            def __exit__(self, *_args):
                return False

            def read(self):
                return b''.join(json.dumps(dict(
                    market=market, lastDate=20261016)).encode() + b'\n'
                    for market in ('BJ', 'SH', 'SZ'))

        class AuthenticatedOpener:
            def open(self, request, timeout):
                if request.get_header('X-clickhouse-key') != 'fixture-secret':
                    raise HTTPError(request.full_url, 401, 'Unauthorized', {}, None)
                return Response()

        with patch('urllib.request.build_opener',
                   return_value=AuthenticatedOpener()):
            values, watermark = market_watermark(MinuteDB(auth))
        self.assertEqual(watermark, 20261016)
        self.assertEqual(set(values), {'BJ', 'SH', 'SZ'})

    def test_missing_config_never_falls_back_to_another_service(self):
        self.path.unlink()
        with patch('subprocess.check_output') as command:
            with self.assertRaisesRegex(ValueError, 'missing or unreadable'):
                target.load_auth()
        command.assert_not_called()

    def test_unsafe_owner_or_permissions_are_rejected(self):
        self.fstat.side_effect = None
        for uid, gid, mode in ((1000, 0, 0o600), (0, 1000, 0o600), (0, 0, 0o644)):
            with self.subTest(uid=uid, gid=gid, mode=mode):
                self.fstat.return_value = SimpleNamespace(
                    st_uid=uid, st_gid=gid, st_mode=stat.S_IFREG | mode, st_size=1)
                with self.assertRaisesRegex(ValueError, 'root:root mode 600'):
                    target.load_auth()

    def test_empty_password_and_remote_or_embedded_credentials_are_rejected(self):
        for change in ({'pwd': ''}, {'url': 'http://remote.example:8123'},
                       {'url': 'http://user:password@127.0.0.1:8123'},
                       {'pwd': 'secret\r\ninvalid-header'}):
            self.path.write_text(json.dumps({**self.auth, **change}), encoding='utf-8')
            with self.assertRaises(ValueError):
                target.load_auth()

    def test_invalid_json_does_not_disclose_file_contents(self):
        self.path.write_text('sensitive-invalid-json', encoding='utf-8')
        with self.assertRaisesRegex(ValueError,
                                    '^Invalid Hikyuu ClickHouse configuration JSON$'):
            target.load_auth()


if __name__ == '__main__':
    unittest.main()
