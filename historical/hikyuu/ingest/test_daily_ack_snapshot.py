import gzip
import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from historical.hikyuu.ingest.daily_ack_snapshot import SnapshotPublisher, SnapshotReader, NAME, compact
from historical.hikyuu.ingest.daily_market_backpressure import DeliveryWindow
from historical.hikyuu.ingest.market_daily_schedule import PERIODS
from historical.hikyuu.ingest.run_terminal_minute_worker import atomic_notice
from historical.hikyuu.ingest.test_daily_packed_delivery import LocalSFTP


def receipt(index=1, status='SYMBOL_VERIFIED'):
    return dict(schema='terminal-daily-symbol-result-v1',plan_sha256='a'*64,trade_day='2026-11-05',
        code=f'{index:06}.SZ',bundle_sha256=f'{index:064x}',status=status,cache_cleanup_authorized=False,
        production_writes=True,periods=[dict(table=t,status='VERIFIED',extra_evidence='retained in original')
                                      for t,_ in PERIODS])


class SnapshotTests(unittest.TestCase):
    def test_compact_preserves_closed_period_identity_without_changing_daily_entries(self):
        value = receipt()
        self.assertNotIn('period_end', compact(value)['periods'][0])
        value['periods'] = [dict(table='week_k', status='PERIOD_VERIFIED', period_end='2026-10-25')]
        self.assertEqual(compact(value)['periods'][0]['period_end'], '2026-10-25')

    def test_compact_preserves_reconciled_write_evidence(self):
        from historical.hikyuu.ingest.daily_market_backpressure import validate_result
        value=receipt()
        value['production_writes']='UNKNOWN'
        value['periods'][0]['recovered_from_unknown_outcome']=True
        compacted=compact(value)
        self.assertTrue(compacted['periods'][0]['recovered_from_unknown_outcome'])
        validate_result(compacted,value['plan_sha256'],value['trade_day'],value['code'],value['bundle_sha256'])

    def setUp(self):
        self.tmp=tempfile.TemporaryDirectory(dir=Path.cwd())
        self.addCleanup(self.tmp.cleanup)
        self.root=Path(self.tmp.name).resolve()

    def test_bootstrap_from_authoritative_acks_one_network_read_for_many(self):
        for i in range(1,65):
            value=receipt(i)
            atomic_notice(self.root,value['bundle_sha256'],value)
        publisher=SnapshotPublisher(self.root,'a'*64,'2026-11-05')
        sftp=LocalSFTP()
        reader=SnapshotReader(sftp,self.root.as_posix(),'a'*64,'2026-11-05')
        window=DeliveryWindow('a'*64,'2026-11-05',64,reader.get,lambda:None,lambda x:None,refresh=reader.refresh)
        for i in range(1,65): window.add(receipt(i)['code'],receipt(i)['bundle_sha256'])
        self.assertEqual(window.poll(),64)
        self.assertEqual(window.counts['ACK_VERIFIED'],64)
        self.assertEqual(sftp.opens,1)
        self.assertEqual(len(publisher.entries),64)

    def test_confirmation_flush_is_time_bounded_not_batch_bounded(self):
        publisher=SnapshotPublisher(self.root,'a'*64,'2026-11-05')
        original=(self.root/NAME).read_bytes()
        value=receipt()
        publisher.add(value['bundle_sha256'],value)
        with patch('historical.hikyuu.ingest.daily_ack_snapshot.time.monotonic',return_value=publisher.last_flush+0.5):
            publisher.flush_if_due()
        self.assertEqual((self.root/NAME).read_bytes(),original)
        with patch('historical.hikyuu.ingest.daily_ack_snapshot.time.monotonic',return_value=publisher.last_flush+1.1):
            publisher.flush_if_due()
        reader=SnapshotReader(LocalSFTP(),self.root.as_posix(),'a'*64,'2026-11-05')
        reader.refresh()
        self.assertEqual(reader.get(value['bundle_sha256'])['status'],'SYMBOL_VERIFIED')

    def test_restart_recovers_ack_not_yet_flushed_and_preserves_partial(self):
        p=SnapshotPublisher(self.root,'a'*64,'2026-11-05')
        value=receipt(status='SYMBOL_PARTIAL_REQUIRES_REVIEW')
        atomic_notice(self.root,value['bundle_sha256'],value)
        # Simulate crash between atomic_notice and snapshot publication.
        p=SnapshotPublisher(self.root,'a'*64,'2026-11-05')
        reader=SnapshotReader(LocalSFTP(),self.root.as_posix(),'a'*64,'2026-11-05')
        reader.refresh()
        self.assertEqual(reader.get(value['bundle_sha256'])['status'],'SYMBOL_PARTIAL_REQUIRES_REVIEW')
        p.add(value['bundle_sha256'],value)
        self.assertFalse(p.dirty)

    def test_atomic_replacement_failure_leaves_old_snapshot_readable(self):
        p=SnapshotPublisher(self.root,'a'*64,'2026-11-05')
        old=(self.root/NAME).read_bytes()
        value=receipt()
        p.add(value['bundle_sha256'],value)
        with patch('historical.hikyuu.ingest.daily_ack_snapshot.os.replace',side_effect=OSError('crash')):
            with self.assertRaises(OSError): p.flush()
        self.assertEqual((self.root/NAME).read_bytes(),old)
        self.assertTrue(p.dirty)
        p.flush()
        self.assertNotEqual((self.root/NAME).read_bytes(),old)

    def test_wrong_plan_incomplete_verified_and_changed_receipt_rejected(self):
        value=receipt()
        p=SnapshotPublisher(self.root,'a'*64,'2026-11-05')
        with self.assertRaises(ValueError): p.add(value['bundle_sha256'],dict(value,plan_sha256='b'*64))
        with self.assertRaises(ValueError): p.add(value['bundle_sha256'],dict(value,periods=[]))
        p.add(value['bundle_sha256'],value)
        with self.assertRaises(ValueError): p.add(value['bundle_sha256'],dict(value,production_writes=False))
        p.flush()
        reader=SnapshotReader(LocalSFTP(),self.root.as_posix(),'b'*64,'2026-11-05')
        with self.assertRaises(ValueError): reader.refresh()

    def test_reader_bounds_decompression_and_never_acknowledges_bad_hash_identity(self):
        p=SnapshotPublisher(self.root,'a'*64,'2026-11-05')
        reader=SnapshotReader(LocalSFTP(),self.root.as_posix(),'a'*64,'2026-11-05')
        (self.root/NAME).write_bytes(gzip.compress(b' ' * 100))
        with patch('historical.hikyuu.ingest.daily_ack_snapshot.EXPANDED_LIMIT',50):
            with self.assertRaisesRegex(ValueError,'too large'): reader.refresh()
        value=receipt()
        body=dict(schema='daily-ack-snapshot-v1',plan_sha256='a'*64,trade_day='2026-11-05',entries={'b'*64:value})
        (self.root/NAME).write_bytes(gzip.compress(json.dumps(body).encode()))
        with self.assertRaises(ValueError): reader.refresh()
        self.assertEqual(reader.entries,{})


if __name__=='__main__': unittest.main()
