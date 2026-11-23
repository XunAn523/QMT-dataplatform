"""Frozen official SH weight candidate gate tests."""
import hashlib
import datetime
import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

import import_official_weight_gap as importer


class WeightGapTests(unittest.TestCase):
    def test_candidate_snapshot_rejects_tampering(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            audit_dir = root / 'run_sh_pinned'
            audit_dir.mkdir()
            rows = [dict(zip(importer.FIELDS,
                             ['SH', '520550', int((datetime.date(2024, 1, 1)
                                                   + datetime.timedelta(days=i)).strftime('%Y%m%d')),
                              0.0, 0.0, 0.0,
                              0.0, 0.0, 1.0, 1.0, 0.0]))
                    for i in range(importer.EXPECTED_MISSING)]
            payload = ''.join(json.dumps(row, sort_keys=True) + '\n' for row in rows).encode()
            candidate_file = audit_dir / 'missing-candidates.jsonl'
            candidate_file.write_bytes(payload)
            receipt = dict(status='SOURCE_TARGET_GAP_REVIEW_REQUIRED', market='SH',
                           official_module_sha256=importer.OFFICIAL_SHA256,
                           source_rows=importer.EXPECTED_BEFORE + importer.EXPECTED_MISSING,
                           target_rows=importer.EXPECTED_BEFORE,
                           missing_target_rows=importer.EXPECTED_MISSING,
                           candidate_rows=importer.EXPECTED_MISSING,
                           extra_target_rows=0, changed_value_rows=0,
                           candidate_sha256=hashlib.sha256(payload).hexdigest(),
                           missing_by_code=[dict(code='520550', rows=importer.EXPECTED_MISSING)])
            (audit_dir / 'report.json').write_text(json.dumps(receipt))
            with patch.object(importer, 'AUDIT_ROOT', root):
                _, candidates, _ = importer.load_candidates(audit_dir)
                self.assertEqual(len(candidates), importer.EXPECTED_MISSING)
                candidate_file.write_bytes(payload + b'\n')
                with self.assertRaisesRegex(ValueError, 'candidate file changed'):
                    importer.load_candidates(audit_dir)


if __name__ == '__main__':
    unittest.main()
