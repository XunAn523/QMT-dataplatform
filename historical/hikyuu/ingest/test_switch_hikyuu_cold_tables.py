import json
import tempfile
from pathlib import Path
import unittest
from unittest.mock import patch

from historical.hikyuu.ingest.switch_hikyuu_cold_tables import check_layout, exchange_one, pair_matches, quiet_table, view_references


class SwitchSafetyTests(unittest.TestCase):
    def test_pair_checks_identity_and_disk_in_both_directions(self):
        state = dict(source=dict(uuid='hot'), target_uuid='cold')
        hot = dict(uuid='hot', data_paths=['/var/lib/clickhouse/store/1/'])
        cold = dict(uuid='cold', data_paths=['/cold/clickhouse/store/store/2/'])
        pair_matches(state, hot, cold, False)
        pair_matches(state, cold, hot, True)
        with self.assertRaises(ValueError):
            pair_matches(state, hot, cold, True)
        with self.assertRaises(ValueError):
            pair_matches(state, hot, dict(cold, data_paths=['/var/lib/clickhouse/store/2/']), False)

    def test_view_references_recognizes_qualified_and_unqualified_sources(self):
        views = [dict(database='hku_base', name='a', create_table_query='SELECT * FROM `hku_base`.`historyfinance`'),
                 dict(database='hku_base', name='b', create_table_query='SELECT * FROM historyfinance'),
                 dict(database='other', name='c', create_table_query='SELECT * FROM other.historyfinance'),
                 dict(database='other', name='d', create_table_query='SELECT historyfinance_value FROM other.table')]
        self.assertEqual(view_references('hku_base', 'historyfinance', views), ['hku_base.a', 'hku_base.b'])

    def test_copy_engine_must_only_add_cold_disk_setting(self):
        source = dict(engine='MergeTree', partition_key='market', sorting_key='code',
                      primary_key='code', engine_full='MergeTree ORDER BY code SETTINGS index_granularity = 2048')
        target = dict(source, engine_full=source['engine_full'] + ", disk = 'cold_hdd'")
        check_layout(source, target)
        with self.assertRaises(ValueError):
            check_layout(source, dict(target, engine_full=target['engine_full'] + ', min_rows_for_wide_part=1'))
        with self.assertRaises(ValueError):
            check_layout(source, dict(target, sorting_key='date'))

    def test_current_target_writer_stops_exchange(self):
        class FakeDB:
            def __init__(self, query, database='default'):
                self.query, self.database = query, database
            def rows(self, sql):
                if 'system.processes' in sql:
                    return [dict(current_database=self.database, query_prefix=self.query)]
                return []
        quiet_table(FakeDB('SELECT * FROM hku_data.min_k'), 'hku_data', 'min_k', 'min_k_cold_copy_20261102')
        for query, database in [('INSERT INTO `hku_data`.`min_k` SELECT 1', 'default'),
                                ('ALTER TABLE min_k DELETE WHERE 1', 'hku_data')]:
            with self.subTest(query=query), self.assertRaises(ValueError):
                quiet_table(FakeDB(query, database), 'hku_data', 'min_k', 'min_k_cold_copy_20261102')

    def test_completed_and_uncertain_exchanges_are_never_resent(self):
        source = dict(database='hku_data', name='week_k', uuid='old', engine='MergeTree',
                      engine_full='MergeTree', partition_key='market', sorting_key='code',
                      primary_key='code',
                      create_table_query='CREATE TABLE hku_data.week_k ...',
                      data_paths=['/var/lib/clickhouse/store/old/'])
        copy = dict(source, name='week_k_cold_copy_20261102', uuid='new',
                    engine_full="MergeTree SETTINGS disk = 'cold_hdd'",
                    data_paths=['/cold/clickhouse/store/store/new/'])
        digest = dict(rows=2, city_sum='a', sip_sum='b')
        state = dict(status='COLD_COPY_FINGERPRINT_VERIFIED', switched=False, deleted=False,
                     source=source, target_uuid='new', source_before=digest, source_after=digest, copy=digest)
        parts_old, parts_new = [dict(name='old')], [dict(name='new')]

        class FakeDB:
            def __init__(self, fail=False):
                self.swapped, self.fail, self.writes = False, fail, []
            def request(self, sql, *, write, query_id):
                self.writes.append(sql)
                self.swapped = True
                if self.fail:
                    raise TimeoutError('response lost')

        for fail in (False, True):
            with self.subTest(fail=fail), tempfile.TemporaryDirectory() as tmp:
                root = Path(tmp)
                run = root / 'run'
                switch = root / 'switch'
                (run / 'hku_data.week_k').mkdir(parents=True)
                (run / 'hku_data.week_k' / 'state.json').write_text(json.dumps(state), encoding='utf-8')
                switch.mkdir()
                db = FakeDB(fail)
                class Review:
                    def check_references(self, refs):
                        if refs != ['hku_base.reviewed_view']:
                            raise ValueError('Unexpected references')
                    def snapshot(self, _db):
                        return {'hku_base.reviewed_view': 'same-data'}
                review = Review()
                def table_info(_db, _database, name):
                    is_live = name == 'week_k'
                    return (copy if db.swapped else source) if is_live else (source if db.swapped else copy)
                def active_parts(_db, _database, name):
                    is_live = name == 'week_k'
                    return (parts_new if db.swapped else parts_old) if is_live else (parts_old if db.swapped else parts_new)
                module = 'historical.hikyuu.ingest.switch_hikyuu_cold_tables.'
                with patch(module + 'RUN', run), patch(module + 'SWITCH', switch), \
                     patch(module + 'dependent_views', return_value=['hku_base.reviewed_view']), patch(module + 'table_info', side_effect=table_info), \
                     patch(module + 'table_columns', return_value=[dict(name='code', type='String')]), \
                     patch(module + 'active_parts', side_effect=active_parts), patch(module + 'no_mutation'), \
                     patch(module + 'service_status', return_value={'api': True}), patch(module + 'fingerprint', return_value=digest), \
                     patch(module + 'table_parts', return_value=[dict(disk_name='cold_hdd', rows=2)]), \
                     patch(module + 'take_locks'), patch(module + 'quiet_table'), \
                     patch(module + 'durable_json', side_effect=lambda p, v: p.write_text(json.dumps(v), encoding='utf-8')):
                    if fail:
                        with self.assertRaises(TimeoutError):
                            exchange_one({}, db, 'hku_data', 'week_k', view_review=review)
                        with self.assertRaises(ValueError):
                            exchange_one({}, db, 'hku_data', 'week_k', view_review=review)
                    else:
                        result = exchange_one({}, db, 'hku_data', 'week_k', view_review=review)
                        self.assertEqual(result['status'], 'COLD_TABLE_SWITCH_VERIFIED')
                        receipt = json.loads((switch / 'hku_data.week_k' / 'state.json').read_text())
                        self.assertEqual(receipt['reviewed_views_before'], receipt['reviewed_views_after'])
                        result = exchange_one({}, db, 'hku_data', 'week_k', view_review=review)
                        self.assertEqual(result['status'], 'ALREADY_SWITCHED_VERIFIED')
                    self.assertEqual(len(db.writes), 1)
                    self.assertTrue(db.writes[0].startswith('EXCHANGE TABLES'))


if __name__ == '__main__':
    unittest.main()
