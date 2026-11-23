import unittest

from historical.hikyuu.ingest.switch_cold_day_k import check_pair, known_recent_writes, quiet_writers


class SwitchChecks(unittest.TestCase):
    def setUp(self):
        self.state = dict(source=dict(uuid='old'), copy_uuid='new',
                          create_query_id='create', insert_query_id='insert')
        self.hot = dict(uuid='old', data_paths=['/var/lib/clickhouse/store/old/'])
        self.cold = dict(uuid='new', data_paths=['/cold/clickhouse/store/store/new/'])

    def test_checks_table_identity_and_disk_before_and_after(self):
        check_pair(self.state, self.hot, self.cold, switched=False)
        check_pair(self.state, self.cold, self.hot, switched=True)
        with self.assertRaises(ValueError):
            check_pair(self.state, self.hot, self.cold, switched=True)
        with self.assertRaises(ValueError):
            check_pair(self.state, self.hot, dict(self.cold, data_paths=['/var/lib/clickhouse/']), switched=False)

    def test_rejects_active_qualified_or_unqualified_writer(self):
        class FakeDB:
            def __init__(self, query, database='default'):
                self.query, self.database = query, database
            def rows(self, sql, **kwargs):
                if 'system.processes' in sql:
                    return [dict(current_database=self.database, query_prefix=self.query)]
                return []

        quiet_writers(FakeDB('SELECT * FROM hku_data.day_k'))
        for query, database in [('INSERT INTO `hku_data`.`day_k` SELECT 1', 'default'),
                                ('ALTER TABLE day_k DELETE WHERE 1', 'hku_data')]:
            with self.subTest(query=query), self.assertRaises(ValueError):
                quiet_writers(FakeDB(query, database))

    def test_unknown_recent_write_is_rejected(self):
        class FakeDB:
            def __init__(self, ids): self.ids = ids
            def rows(self, sql, **kwargs):
                return [dict(query_kind='Insert', query_id=x) for x in self.ids]
        self.assertEqual(known_recent_writes(FakeDB(['insert', 'create']), self.state), 2)
        with self.assertRaises(ValueError):
            known_recent_writes(FakeDB(['insert', 'unknown']), self.state)


if __name__ == '__main__':
    unittest.main()
