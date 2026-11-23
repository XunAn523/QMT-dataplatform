from contextlib import contextmanager, redirect_stdout
import copy
import hashlib
import io
import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import Mock, patch
from urllib.parse import parse_qs, urlsplit

import prepare_hikyuu_tdx_extended_stage as task
from hikyuu_daily_incremental import encode_rowbinary, epoch_from_stamp


def save(path, value):
    path.write_text(json.dumps(value), encoding='utf-8')


def fixture(root):
    identity = dict(market='SH', code='600001', kind='EQUITY', name='test', type=1)
    def value(stamp, price):
        return (epoch_from_stamp(stamp), price, price+1, price-1, price, 10000, 100000)
    old, current, different = value(199201020000, 1000), value(202610210000, 1200), value(202610210000, 1201)
    def binary(payload):
        return encode_rowbinary(dict(zip(task.FIELDS, ('SH','600001',*payload))), 'DAY')
    sources = root/'source/day'
    sources.mkdir(parents=True)
    (sources/'sh600001.rowbinary').write_bytes(binary(old)+binary(current))
    candidate = root/'candidates'
    candidate.mkdir()
    path = candidate/'day-sh.rowbinary'
    path.write_bytes(binary(old))
    comparison = task.additions.compare_identity({old[0]:old,current[0]:current}, [different], identity,
                                                 'DAY', io.StringIO(), io.BytesIO())
    batch = dict(period='DAY', target_table='day_k', market='SH', file='candidates/day-sh.rowbinary',
                 bytes=44, sha256=hashlib.sha256(binary(old)).hexdigest(), missing=1,
                 identities=[{key:comparison[key] for key in ('market','code','live_rows','live_before_sha256')}])
    plan = dict(scope=[identity], batches=[batch], captured_through='2026-10-21',
                source_directory=str(root/'source'), schema={}, metadata_before=[])
    receipts = {'DAY':{('SH','600001'):dict(rows=2,first=199201020000,last=202610210000)}}
    return plan, batch, receipts, different, binary(old)


class StageTests(unittest.TestCase):
    def test_recheck_reconstructs_missing_source_bytes_and_preserves_conflicting_live_values(self):
        with tempfile.TemporaryDirectory(dir=Path.cwd()) as directory:
            root = Path(directory)
            plan, batch, receipts, different, data = fixture(root)
            untouched = copy.deepcopy(different)
            with patch.object(task.additions, 'read_live', return_value=[dict(code='600001',payloads=[different])]):
                result = task.recheck_candidates(Mock(), root, plan, receipts)
            self.assertEqual(result['DAY']['SH'], dict(bytes=len(data),sha256=hashlib.sha256(data).hexdigest()))
            self.assertEqual(result['DAY']['BJ']['bytes'], 0)
            self.assertEqual(different, untouched)
            self.assertEqual((root/batch['file']).read_bytes(), data)

    def test_recheck_rejects_changed_live_or_changed_candidate_proof(self):
        with tempfile.TemporaryDirectory(dir=Path.cwd()) as directory:
            root = Path(directory)
            plan, batch, receipts, different, _ = fixture(root)
            with patch.object(task.additions, 'read_live', return_value=[dict(code='600001',payloads=[])]):
                with self.assertRaisesRegex(ValueError, 'Formal payload changed'):
                    task.recheck_candidates(Mock(), root, plan, receipts)
            batch['sha256'] = 'tampered'
            with patch.object(task.additions, 'read_live', return_value=[dict(code='600001',payloads=[different])]):
                with self.assertRaisesRegex(ValueError, 'Missing-key bytes'):
                    task.recheck_candidates(Mock(), root, plan, receipts)

    def test_partial_or_uncertain_stage_insert_is_never_resent(self):
        batch = dict(bytes=44,sha256='right')
        self.assertFalse(task.may_send(batch, batch, True))
        empty = dict(bytes=0,sha256=hashlib.sha256(b'').hexdigest())
        self.assertTrue(task.may_send(empty, batch, False))
        with self.assertRaisesRegex(ValueError, 'uncertain'):
            task.may_send(empty, batch, True)
        with self.assertRaisesRegex(ValueError, 'partial'):
            task.may_send(dict(bytes=22,sha256='partial'), batch, False)

    def test_stage_sql_is_strictly_confined_to_our_names_and_identities(self):
        batch = dict(period='DAY',market='SH',identities=[dict(market='SH',code='600001')])
        query = task.stage_query('DAY', batch=batch)
        self.assertIn('FROM hku_data.tdx_extended_day_stage_20261022', query)
        self.assertIn("PREWHERE market='SH' AND code IN ('600001')", query)
        self.assertNotIn('FROM hku_data.day_k ', query)
        for name, changed in (('factor_day',batch), ('DAY',dict(batch,market="SH' OR 1")),
                              ('DAY',dict(batch,identities=[dict(market='SH',code="x' OR 1")]))):
            with self.subTest(name=name, changed=changed):
                with self.assertRaises(ValueError):
                    task.stage_query(name, batch=changed)

    def test_stage_http_writes_only_create_or_insert_exact_owned_tables(self):
        db = Mock(auth=dict(url='http://localhost:8123',usr='test',pwd='secret'))
        response = Mock()
        response.__enter__ = Mock(return_value=response)
        response.__exit__ = Mock(return_value=False)
        response.read.return_value = b''
        opener = Mock(open=Mock(return_value=response))
        with tempfile.TemporaryDirectory(dir=Path.cwd()) as directory:
            path = Path(directory)/'candidate'
            path.write_bytes(b'exact native bytes')
            with patch.object(task.urllib.request, 'build_opener', return_value=opener):
                task.post_stage(db, 'DAY', 'create')
                request = opener.open.call_args.args[0]
                self.assertEqual(request.data, b'CREATE TABLE hku_data.tdx_extended_day_stage_20261022 AS hku_data.day_k')
                task.post_stage(db, 'DAY', 'insert', path)
                request = opener.open.call_args.args[0]
                settings = parse_qs(urlsplit(request.full_url).query)
                self.assertEqual(settings['async_insert'], ['0'])
                self.assertIn('INSERT INTO hku_data.tdx_extended_day_stage_20261022 ', settings['query'][0])
                self.assertEqual(request.data, path.read_bytes())
                with self.assertRaises(ValueError):
                    task.post_stage(db, 'day_k', 'forbidden', path)

    def test_build_reuses_exact_owned_batches_and_never_takes_over_existing_table(self):
        with tempfile.TemporaryDirectory(dir=Path.cwd()) as directory:
            root = Path(directory)
            plan, batch, _, _, _ = fixture(root)
            owned = {task.STAGES['DAY']:'ours'}
            proof = {field:batch[field] for field in ('bytes','sha256')}
            proofs = {'DAY':{market:proof if market=='SH' else dict(bytes=0,sha256=hashlib.sha256(b'').hexdigest())
                             for market in task.additions.MARKETS}}
            journal = dict(plan_sha256=task.PLAN_SHA256,tables={task.STAGES['DAY']:dict(uuid='ours')},batches={})
            save(root/'build-attempt.json',journal)
            def digest(_db, query, **_kwargs):
                return proofs['DAY']['SH'] if "market='SH'" in query else proofs['DAY']['BJ']
            with patch.object(task,'CONTROL',root), patch.object(task,'TARGETS',{'DAY':'day_k'}), \
                    patch.object(task,'stage_metadata',return_value=owned), patch.object(task,'stage_columns'), \
                    patch.object(task,'rowbinary_query',side_effect=digest), \
                    patch.object(task,'post_stage') as post, patch.object(task.additions,'durable_json',side_effect=save), \
                    redirect_stdout(io.StringIO()):
                result = task.build(Mock(rows=Mock(return_value=[dict(rows=1)])),root,plan,proofs)
                self.assertEqual(result['reused_batches'],1)
                self.assertFalse(result['database_writes_this_run'])
                post.assert_not_called()
                (root/'build-attempt.json').unlink()
                with self.assertRaisesRegex(ValueError,'never adopt'):
                    task.build(Mock(),root,plan,proofs)
                post.assert_not_called()

    def test_missing_owned_table_is_not_silently_recreated(self):
        with tempfile.TemporaryDirectory(dir=Path.cwd()) as directory:
            root = Path(directory)
            journal = dict(plan_sha256=task.PLAN_SHA256,tables={task.STAGES['DAY']:dict(uuid='gone')},batches={})
            save(root/'build-attempt.json',journal)
            with patch.object(task,'CONTROL',root), patch.object(task,'stage_metadata',return_value={}), \
                    patch.object(task,'post_stage') as post:
                with self.assertRaisesRegex(ValueError,'disappeared'):
                    task.build(Mock(),root,dict(batches=[]),{})
                post.assert_not_called()

    def test_new_stage_is_journaled_before_write_and_exact_rerun_is_idempotent(self):
        with tempfile.TemporaryDirectory(dir=Path.cwd()) as directory:
            root = Path(directory)
            plan,batch,_,_,data = fixture(root)
            empty = dict(bytes=0,sha256=hashlib.sha256(b'').hexdigest())
            proof = {field:batch[field] for field in ('bytes','sha256')}
            proofs = {'DAY':{market:proof if market=='SH' else empty for market in task.additions.MARKETS}}
            owned, stored = {}, bytearray()
            def post(_db,name,_query_id,path=None):
                journal = task.review.read(root/'build-attempt.json')
                if path is None:
                    self.assertEqual(journal['tables'][task.STAGES[name]]['state'],'MAYBE')
                    owned[task.STAGES[name]] = 'created-by-us'
                else:
                    self.assertEqual(journal['batches'][batch['file']]['state'],'MAYBE')
                    stored.extend(path.read_bytes())
            def digest(_db,query,**_kwargs):
                value = bytes(stored) if "market='SH'" in query else b''
                return dict(bytes=len(value),sha256=hashlib.sha256(value).hexdigest())
            with patch.object(task,'CONTROL',root),patch.object(task,'TARGETS',{'DAY':'day_k'}), \
                    patch.object(task,'stage_metadata',side_effect=lambda _db:dict(owned)), \
                    patch.object(task,'stage_columns'),patch.object(task,'post_stage',side_effect=post) as write, \
                    patch.object(task,'rowbinary_query',side_effect=digest), \
                    patch.object(task.additions,'durable_json',side_effect=save),redirect_stdout(io.StringIO()):
                db = Mock(rows=Mock(return_value=[dict(rows=1)]))
                first = task.build(db,root,plan,proofs)
                second = task.build(db,root,plan,proofs)
            self.assertEqual(first['created_tables'],1)
            self.assertEqual(first['inserted_batches'],1)
            self.assertEqual(write.call_count,2)
            self.assertFalse(second['database_writes_this_run'])
            self.assertEqual(bytes(stored),data)

    def test_foreign_uuid_and_uncertain_create_cannot_be_adopted(self):
        with tempfile.TemporaryDirectory(dir=Path.cwd()) as directory:
            root = Path(directory)
            for marker in (dict(uuid='other'),dict(state='MAYBE')):
                save(root/'build-attempt.json',dict(plan_sha256=task.PLAN_SHA256,
                    tables={task.STAGES['DAY']:marker},batches={}))
                with patch.object(task,'CONTROL',root), patch.object(task,'stage_metadata',
                        return_value={task.STAGES['DAY']:'actual'}),patch.object(task,'post_stage') as post:
                    with self.assertRaisesRegex(ValueError,'never adopt'):
                        task.build(Mock(),root,dict(batches=[]),{})
                    post.assert_not_called()

    def test_schema_metadata_or_mutation_conflicts_fail_before_stage_write(self):
        row = dict(market='SH',code='600001',name='test',type=1,valid=1,startDate=20240307,endDate=99999999)
        plan = dict(schema={'pinned':True},metadata_before=[row])
        db = Mock(rows=Mock(side_effect=[[dict(row,valid=0)]]))
        with patch.object(task.additions,'schema_snapshot',return_value=plan['schema']):
            with self.assertRaisesRegex(ValueError,'metadata changed'):
                task.formal_snapshot(db,plan)
            db.rows.side_effect = [[row],[dict(database='hku_data',table='day_k',mutation_id='pending')]]
            with self.assertRaisesRegex(ValueError,'unfinished mutations'):
                task.formal_snapshot(db,plan)
        with patch.object(task.additions,'schema_snapshot',return_value={'changed':True}):
            with self.assertRaisesRegex(ValueError,'schema or UUID'):
                task.formal_snapshot(db,plan)

    def test_preflight_has_no_database_write_and_no_build_before_capacity_check(self):
        with tempfile.TemporaryDirectory(dir=Path.cwd()) as directory:
            root = Path(directory)
            plan,batch,receipts,_,_ = fixture(root)
            report = dict(missing_rows=1)
            db = Mock(rows=Mock(return_value=[dict(free_space=1000)]))
            with patch.object(task,'pinned_inputs',return_value=(root,plan,report,[],receipts)), \
                    patch.object(task,'formal_snapshot',return_value={'same':True}), \
                    patch.object(task,'recheck_candidates',return_value={}), patch.object(task,'build') as build, \
                    patch.object(task.additions,'durable_json',side_effect=save), redirect_stdout(io.StringIO()):
                result = task.run(db,root,root,False)
                self.assertFalse(result['production_writes'])
                self.assertFalse(result['formal_kline_writes'])
                build.assert_not_called()
                db.rows.return_value = [dict(free_space=1)]
                with self.assertRaisesRegex(ValueError,'headroom'):
                    task.run(db,root,root,True)
                build.assert_not_called()

    def test_review_path_and_nonaccepted_report_are_rejected(self):
        with tempfile.TemporaryDirectory(dir=Path.cwd()) as directory:
            root = Path(directory)
            output = root/'run_test'
            output.mkdir()
            save(output/'report.json',dict(status=task.review.SUCCESS,production_writes=True))
            with patch.object(task.review,'CONTROL',root):
                with self.assertRaisesRegex(ValueError,'accepted read-only'):
                    task.pinned_inputs(output)
                with self.assertRaisesRegex(ValueError,'evidence root'):
                    task.pinned_inputs(root)

    def test_busy_daily_lock_defers_without_loading_credentials_or_writing_tables(self):
        @contextmanager
        def busy():
            raise BlockingIOError('busy')
            yield
        with tempfile.TemporaryDirectory(dir=Path.cwd()) as directory:
            root = Path(directory)
            with patch.object(task,'CONTROL',root),patch.object(task,'locks',busy), \
                    patch.object(task.additions,'load_auth') as auth, \
                    patch.object(task.additions,'durable_json',side_effect=save), \
                    patch.object(task.argparse.ArgumentParser,'parse_args',
                        return_value=Mock(review_directory='unused',build=True)),redirect_stdout(io.StringIO()) as out:
                self.assertEqual(task.main(),75)
            auth.assert_not_called()
            result = json.loads(out.getvalue())
            self.assertIn('DEFERRED_DAILY_BUSY',result['status'])
            self.assertFalse(result['database_writes_this_run'])


if __name__=='__main__':
    unittest.main()
