import hashlib
import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from historical.hikyuu.ingest.publish_market_asset_pilot import check_target, publish_one, validate_receipt


def write_json(path, value):
    path.write_text(json.dumps(value), encoding='utf-8')


class DB:
    def __init__(self, fail=False):
        self.fail, self.writes = fail, []
    def request(self, sql, *, write, query_id):
        self.writes.append(sql)
        if self.fail:
            raise TimeoutError('Unknown write outcome')
    def rows(self, sql):
        return [dict(type=2)]


class AssetPublishTests(unittest.TestCase):
    def sample(self, folder):
        raw = (b'source_index,time,open,high,low,close,volume,amount\n'
               b'20240306093000,1709688600000,1,1,1,1,123,12300\n')
        (folder / '1m-raw.csv').write_bytes(raw)
        source = dict(market='SH', code='000001', date=1709688600,
                      open=1000, high=1000, low=1000, close=1000, amount=12300, volume=123000)
        return dict(code='000001.SH', category='index', digest='a'*64, folder=folder,
                    bundle=dict(code='000001.SH', day='20240306',
                        files={'1m-raw.csv': dict(sha256=hashlib.sha256(raw).hexdigest())}),
                    rows=[source], source_rows=[source],
                    target_bundle=dict(code='000001.SH', start='20240306', end='20240306'))

    @patch('historical.hikyuu.ingest.publish_market_asset_pilot.durable_json', side_effect=write_json)
    @patch('historical.hikyuu.ingest.publish_market_asset_pilot.load_bundle')
    @patch('historical.hikyuu.ingest.publish_market_asset_pilot.check_target')
    def test_index_volume_remains_source_value_and_client_reads_it(self, check, load, _durable):
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp)
            folder = root / 'source'
            folder.mkdir()
            sample = self.sample(folder)
            load.return_value = ({}, {'min_k': sample['source_rows']})
            before = dict(table=dict(uuid='live'), columns=[], rows=[])
            after = dict(table=dict(uuid='live'), columns=[], rows=sample['rows'])
            missing = dict(conflicts=[], target_only_rows=0, missing=sample['rows'], identical_rows=0)
            complete = dict(conflicts=[], target_only_rows=0, missing=[], identical_rows=1)
            check.side_effect = [(before, missing), (before, missing), (after, complete)]
            db, received = DB(), []
            with patch('historical.hikyuu.ingest.publish_market_asset_pilot.CONTROL', root):
                receipt = publish_one(db, {}, sample, root / 'control',
                                      read_client=lambda auth, bundle, rows, out: received.extend(rows))
            self.assertEqual(len(db.writes), 1)
            stored = json.loads(db.writes[0].split('\n', 1)[1])
            self.assertEqual(stored['volume'], 123000)
            self.assertEqual(received[0]['volume'] / 1000, 123)
            self.assertEqual(receipt['inserted_this_run'], 1)
            self.assertEqual(receipt['volume_policy'], 'SOURCE_UNCHANGED')
            self.assertEqual(json.loads((root / 'control/insert-attempt.json').read_text())['status'], 'VERIFIED')

    @patch('historical.hikyuu.ingest.publish_market_asset_pilot.durable_json', side_effect=write_json)
    @patch('historical.hikyuu.ingest.publish_market_asset_pilot.load_bundle')
    @patch('historical.hikyuu.ingest.publish_market_asset_pilot.check_target')
    def test_unknown_write_outcome_leaves_marker_and_refuses_retry(self, check, load, _durable):
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp)
            folder = root / 'source'
            folder.mkdir()
            sample = self.sample(folder)
            load.return_value = ({}, {'min_k': sample['source_rows']})
            before = dict(table={}, columns=[], rows=[])
            missing = dict(conflicts=[], target_only_rows=0, missing=sample['rows'], identical_rows=0)
            check.return_value = (before, missing)
            db = DB(fail=True)
            with patch('historical.hikyuu.ingest.publish_market_asset_pilot.CONTROL', root):
                with self.assertRaises(TimeoutError):
                    publish_one(db, {}, sample, root / 'control', read_client=lambda *args: None)
                marker = json.loads((root / 'control/insert-attempt.json').read_text())
                self.assertEqual(marker['status'], 'INSERT_PENDING_OR_ATTEMPTED')
                with self.assertRaises(ValueError):
                    publish_one(db, {}, sample, root / 'control', read_client=lambda *args: None)
            self.assertEqual(len(db.writes), 1)

    @patch('historical.hikyuu.ingest.publish_market_asset_pilot.target_snapshot')
    def test_conflicting_existing_key_stops_before_write(self, snapshot):
        row = dict(market='SH', code='000001', date=1, open=1, high=1,
                   low=1, close=1, amount=1, volume=100)
        snapshot.return_value = dict(rows=[dict(row, volume=101)])
        sample = dict(code='000001.SH', category='index', rows=[row], target_bundle={})
        with self.assertRaises(ValueError):
            check_target(DB(), sample)

    def test_index_requires_original_value_readback_not_scaled_trial(self):
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp)
            directory = root / 'artifacts/historical/hikyuu/terminal_acceptance/roundtrip'
            directory.mkdir(parents=True)
            proof_path = directory / 'report.json'
            proof = dict(status='SAMPLE_NO_RECOVER_ROUNDTRIP_PASSED', bundle_sha256='a'*64,
                         production_writes=False, scratch_removed=True, rows=241,
                         rows_by_table={'min_k': 241})
            report = dict(status='ASSET_SAMPLES_RECORDED_NO_WRITES', production_writes=False,
                          samples=[dict(code='000001.SH', category='index',
                              status='ISOLATED_READBACK_AND_PREFLIGHT_PASSED',
                              bundle_sha256='a'*64, encoding_loss_rows=0, rehearsal=str(proof_path))])
            with patch('historical.hikyuu.ingest.publish_market_asset_pilot.ROOT', root):
                write_json(proof_path, proof)
                validate_receipt(report, '000001.SH', 'a'*64, 'index')
                write_json(proof_path, dict(proof, status='INDEX_VOLUME_UNIT_TRIAL_PASSED', index_volume_divisor=100))
                with self.assertRaises(ValueError):
                    validate_receipt(report, '000001.SH', 'a'*64, 'index')


if __name__ == '__main__':
    unittest.main()
