import gzip
import hashlib
import json
from pathlib import Path
import tempfile
import unittest
from summarize_hikyuu_detail_feasibility import load_verified, metrics, summarize


class SummaryTests(unittest.TestCase):
    def fixture(self, root):
        rows = []
        for dataset in ('TIMELINE','TRANSACTION'):
            raw = json.dumps([{}]*240 if dataset=='TIMELINE' else [{}]).encode()
            packed = gzip.compress(raw)
            filename = f'SH600030-20261023-{dataset}.json.gz'
            (root/filename).write_bytes(packed)
            rows.append(dict(kind='EQUITY',market='SH',code='600030',day=20261023,dataset=dataset,
                             status='EXPECTED_240' if dataset=='TIMELINE' else 'EMPTY_END_OBSERVED',
                             rows=len(json.loads(raw)),pages=1,seconds=.2,payload_file=filename,
                             sha256=hashlib.sha256(packed).hexdigest(),gzip_bytes=len(packed),json_bytes=len(raw)))
        report = dict(status='TDX_DETAIL_FEASIBILITY_SAMPLED_NO_WRITES',through='2026-10-23',
                      dates=[20261023],sample_identities=1,
                      datasets={r['dataset']:{k:r[k] for k in ('rows','gzip_bytes')} for r in rows})
        (root/'report.json').write_text(json.dumps(report))
        (root/'details.jsonl').write_text('\n'.join(map(json.dumps, rows)))
        return rows

    def test_valid_and_recent(self):
        with tempfile.TemporaryDirectory() as directory:
            root=Path(directory)
            self.fixture(root)
            report, rows=load_verified(root)
            result=summarize(report, rows)
            self.assertEqual(result['identities'][0]['TIMELINE']['recent']['nonempty'],1)
            self.assertEqual(len(result['groups']),4)

    def test_tampered_payload(self):
        with tempfile.TemporaryDirectory() as directory:
            root=Path(directory)
            rows=self.fixture(root)
            (root/rows[0]['payload_file']).write_bytes(b'bad')
            with self.assertRaisesRegex(ValueError,'hash'):
                load_verified(root)

    def test_incomplete_grid(self):
        with tempfile.TemporaryDirectory() as directory:
            root=Path(directory)
            rows=self.fixture(root)
            (root/'details.jsonl').write_text(json.dumps(rows[0]))
            with self.assertRaisesRegex(ValueError,'grid'):
                load_verified(root)

    def test_empty_cost_not_used_as_nonempty_cost(self):
        result=metrics([dict(status='EMPTY',rows=0,seconds=.1),
                        dict(status='EMPTY_END_OBSERVED',rows=100,pages=1,seconds=2,gzip_bytes=50)])
        self.assertEqual(result['nonempty_mean_seconds'],2)


if __name__=='__main__':
    unittest.main()
