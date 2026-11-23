import json
import tempfile
from pathlib import Path
import unittest
from unittest.mock import patch

from historical.hikyuu.ingest.copy_hikyuu_tables_to_cold import (
    check_contents, check_contract, copy_one, make_copy_ddl,
)


class ColdCopyTests(unittest.TestCase):
    def source(self):
        return dict(database='hku_data', name='min_k', engine='MergeTree', uuid='source',
                    engine_full='MergeTree ORDER BY code SETTINGS index_granularity = 2048',
                    partition_key='market', sorting_key='code',
                    create_table_query=('CREATE TABLE hku_data.min_k (`code` String) '
                                        'ENGINE = MergeTree ORDER BY code SETTINGS index_granularity = 2048'))

    def test_ddl_preserves_definition_and_uses_cold_disk(self):
        ddl = make_copy_ddl(self.source(), 'min_k_cold_copy_20261102')
        self.assertEqual(ddl, "CREATE TABLE hku_data.min_k_cold_copy_20261102 (`code` String) "
                              "ENGINE = MergeTree ORDER BY code SETTINGS index_granularity = 2048, disk = 'cold_hdd'")
        source = dict(self.source(), engine_full='MergeTree ORDER BY code',
                      create_table_query='CREATE TABLE hku_data.min_k (`code` String) ENGINE = MergeTree ORDER BY code')
        self.assertTrue(make_copy_ddl(source, 'target').endswith("SETTINGS disk = 'cold_hdd'"))

    def test_refuses_unknown_source_and_existing_disk_policy(self):
        for source in (dict(self.source(), name='someone_elses_table'),
                       dict(self.source(), create_table_query=self.source()['create_table_query'] + ", disk='default'")):
            with self.assertRaises(ValueError):
                make_copy_ddl(source, 'target')

    def test_fingerprint_schema_and_disk_guards(self):
        sample = dict(rows='2', city_sum='a', sip_sum='b')
        columns = [dict(name='code', type='String')]
        parts = [dict(disk_name='cold_hdd', rows='2')]
        paths = ['/cold/clickhouse/store/store/uuid/']
        check_contents(sample, sample, sample, columns, columns, paths, parts)
        for after, candidate, path, part in [
            (dict(sample, rows='3'), sample, paths, parts),
            (sample, dict(sample, sip_sum='c'), paths, parts),
            (sample, sample, ['/var/lib/clickhouse/'], parts),
            (sample, sample, paths, [dict(disk_name='default', rows='2')]),
        ]:
            with self.assertRaises(ValueError):
                check_contents(sample, after, candidate, columns, columns, path, part)

    def test_source_table_identity_is_pinned(self):
        source = self.source()
        check_contract(source, source)
        with self.assertRaises(ValueError):
            check_contract(source, dict(source, uuid='recreated'))

    @patch('historical.hikyuu.ingest.copy_hikyuu_tables_to_cold.durable_json',
           side_effect=lambda path, value: path.write_text(json.dumps(value), encoding='utf-8'))
    def test_copy_journals_success_and_does_not_retry_uncertain_insert(self, _):
        source = dict(self.source(), primary_key='code')
        target = dict(source, name='min_k_cold_copy_20261102', uuid='target',
                      data_paths=['/cold/clickhouse/store/store/target/'])
        cols = [dict(name='code', type='String', default_kind='', default_expression='', compression_codec='')]

        class FakeDB:
            def __init__(self, fail_insert=False):
                self.created = False
                self.fail_insert = fail_insert
                self.writes = []

            def rows(self, sql):
                if 'FROM system.mutations' in sql:
                    return []
                if 'FROM system.disks' in sql:
                    return [dict(name='cold_hdd', path='/cold/clickhouse/store/', unreserved_space=20 * 1024**3)]
                if 'FROM system.columns' in sql:
                    return cols
                if 'FROM system.parts' in sql:
                    disk = 'cold_hdd' if 'min_k_cold_copy_20261102' in sql else 'default'
                    return [dict(disk_name=disk, rows=2, bytes=10)]
                if 'FROM system.tables' in sql:
                    if 'min_k_cold_copy_20261102' in sql:
                        return [target] if self.created else []
                    return [source]
                if sql.startswith('SELECT count()'):
                    return [dict(rows=2, city_sum='1', sip_sum='2')]
                raise AssertionError(sql)

            def request(self, sql, *, write, query_id):
                self.writes.append(sql)
                if sql.startswith('CREATE TABLE'):
                    self.created = True
                elif self.fail_insert:
                    raise RuntimeError('uncertain insert')

        with tempfile.TemporaryDirectory() as tmp:
            db = FakeDB()
            result = copy_one(db, source, Path(tmp))
            self.assertEqual(result['status'], 'COLD_COPY_FINGERPRINT_VERIFIED')
            self.assertEqual(len(db.writes), 2)
            self.assertEqual(copy_one(db, source, Path(tmp))['status'], 'ALREADY_VERIFIED_SNAPSHOT')
            self.assertEqual(len(db.writes), 2)

        with tempfile.TemporaryDirectory() as tmp:
            db = FakeDB(fail_insert=True)
            with self.assertRaises(RuntimeError):
                copy_one(db, source, Path(tmp))
            with self.assertRaises(ValueError):
                copy_one(db, source, Path(tmp))
            self.assertEqual(len(db.writes), 2)


if __name__ == '__main__':
    unittest.main()
