import hashlib
import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import Mock, patch

import inspect_finance_refresh as m


def row(**changes):
    return dict(dict(market='SH', code='600097', updated_date=20261030,
                     gudongrenshu=100, baoliu2=6, zongzichan=1000), **changes)


class FinanceEvidenceTests(unittest.TestCase):
    def test_period_like_transition_is_not_approval(self):
        events = m.classify([row(baoliu2=9, zongzichan=900)], [row()])
        self.assertEqual(events[0]['category'], 'OTHER_FIELDS')
        self.assertEqual(events[0]['changes']['baoliu2'], [6, 9])

    def test_duplicate_and_missing_keys_rejected(self):
        for candidates, target in [([row(), row()], [row()]), ([row()], []),
                                   ([row()], [row(), row()])]:
            with self.assertRaises(ValueError):
                m.classify(candidates, target)

    def capture(self, tmp, *, drift=False, unstable=False, tamper=False):
        p = Path(tmp)
        candidate = row(baoliu2=9)
        data = (json.dumps(candidate) + '\n').encode()
        (p / 'rows.jsonl').write_bytes(data)
        audit = p / 'audit.json'
        audit.write_text(json.dumps(dict(changed_valid_candidate_file=str(p / 'rows.jsonl'),
            changed_valid_candidate_sha256='bad' if tamper else hashlib.sha256(data).hexdigest())))
        db = Mock()
        db.rows.side_effect = [[row()], [row(baoliu2=9)] if drift else [row()]]
        raw = {k: v for k, v in candidate.items() if k != 'market'}
        fetch = Mock(side_effect=[{'SH.600097': raw},
                                  {'SH.600097': dict(raw, baoliu2=3) if unstable else raw}])
        with patch.object(m, 'durable_json', side_effect=lambda path, value:
                          path.write_text(json.dumps(value))):
            result = m.capture(db, fetch, audit, p / 'out', {'converter.py': b'# fixture'})
        db.request.assert_not_called()
        self.assertEqual(fetch.call_count, 2)
        return result

    def test_stable_capture_has_hashes_and_no_approval(self):
        with tempfile.TemporaryDirectory() as tmp:
            result = self.capture(tmp)
            self.assertEqual(result['stable_symbols'], 1)
            self.assertEqual(result['raw_candidate_exact_rows'], 1)
            self.assertFalse(result['approval'])
            self.assertFalse(result['production_writes'])
            for name, digest in result['files'].items():
                self.assertEqual(hashlib.sha256((Path(result['report_directory']) / name).read_bytes()).hexdigest(), digest)

    def test_unstable_source_recorded_not_approved(self):
        with tempfile.TemporaryDirectory() as tmp:
            result = self.capture(tmp, unstable=True)
            self.assertEqual(result['stable_symbols'], 0)
            self.assertEqual(result['raw_candidate_exact_rows'], 0)

    def test_target_drift_stops(self):
        with tempfile.TemporaryDirectory() as tmp:
            with self.assertRaisesRegex(ValueError, 'target changed'):
                self.capture(tmp, drift=True)

    def test_candidate_tampering_rejected(self):
        with tempfile.TemporaryDirectory() as tmp:
            with self.assertRaisesRegex(ValueError, 'hash changed'):
                self.capture(tmp, tamper=True)


if __name__ == '__main__':
    unittest.main()
