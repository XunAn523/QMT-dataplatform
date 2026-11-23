"""Integrity checks for pinned official historical-finance archives."""
import hashlib
import io
import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch
import zipfile

import download_official_history_finance as download
from probe_official_history_finance_manifest import DEFAULT_TDX_HOST, GUI_SHA256, parse_manifest


def archive_bytes(member='gpcw20240331.dat'):
    buffer = io.BytesIO()
    with zipfile.ZipFile(buffer, 'w', zipfile.ZIP_DEFLATED) as archive:
        archive.writestr(member, b'finance data')
    return buffer.getvalue()


class DownloadIntegrityTests(unittest.TestCase):
    def test_archive_requires_manifest_size_md5_and_exact_dat_member(self):
        data = archive_bytes()
        entry = dict(filename='gpcw20240331.zip', bytes=len(data),
                     md5=hashlib.md5(data).hexdigest())
        self.assertEqual(download.validate_archive(bytearray(data), entry), data)
        with self.assertRaisesRegex(ValueError, 'MD5 mismatch'):
            download.validate_archive(data, {**entry, 'md5': '0' * 32})
        other = archive_bytes('../gpcw20240331.dat')
        with self.assertRaisesRegex(ValueError, 'member list'):
            download.validate_archive(other, {**entry, 'bytes': len(other),
                                               'md5': hashlib.md5(other).hexdigest()})

    def test_manifest_and_receipt_must_match_pinned_catalogue(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            folder = root / 'catalogue'
            folder.mkdir()
            raw = b'gpcw20240331.zip,0123456789abcdef0123456789abcdef,123\n'
            entries = parse_manifest(raw)
            (folder / 'gpcw.txt').write_bytes(raw)
            (folder / 'manifest.json').write_text(json.dumps(entries), encoding='utf-8')
            receipt = dict(status='OFFICIAL_HISTORY_MANIFEST_ONLY', gui_sha256=GUI_SHA256,
                           manifest_sha256=hashlib.sha256(raw).hexdigest(), archive_count=1,
                           total_archive_bytes=123, tdx_host=DEFAULT_TDX_HOST, tdx_port=7709)
            (folder / 'report.json').write_text(json.dumps(receipt), encoding='utf-8')
            with patch.object(download, 'BASE', root), patch.object(
                    download, 'MANIFEST_SHA256', hashlib.sha256(raw).hexdigest()):
                self.assertEqual(download.load_pinned_manifest(folder)[0], entries)
                (folder / 'gpcw.txt').write_bytes(raw + b'\n')
                with self.assertRaisesRegex(ValueError, 'changed'):
                    download.load_pinned_manifest(folder)


if __name__ == '__main__':
    unittest.main()
