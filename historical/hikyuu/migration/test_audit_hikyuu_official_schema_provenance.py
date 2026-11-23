import unittest

from audit_hikyuu_official_schema_provenance import (
    REVIEWED_SQL_SHA256S, auxiliary_inventory, classify_auxiliary, compare_columns,
    parse_official_columns,
)


SQL = '''
CREATE DATABASE IF NOT EXISTS hku_data;
CREATE table if not exists hku_data.day_k (
    `market` String,
    `code` String,
    `date` DateTime,
    PRIMARY KEY (market, code, date)
) ENGINE = MergeTree()
PARTITION BY market;
CREATE TABLE IF NOT EXISTS hku_base.version (
    id Int32,
    version Int32,
    PRIMARY KEY (id)
);
'''


class OfficialSchemaProvenanceTest(unittest.TestCase):
    def test_accepts_both_reviewed_hikyuu_283_sql_packages(self):
        self.assertIn(
            'e27ced4b90ced6495f358128bda97969144a1f8bf7a2026f57596bbe7c3b207f',
            REVIEWED_SQL_SHA256S)

    def test_parses_ordered_official_columns(self):
        parsed = parse_official_columns(SQL)
        self.assertEqual(parsed['hku_data.day_k'], [
            {'name': 'market', 'type': 'String', 'position': 1},
            {'name': 'code', 'type': 'String', 'position': 2},
            {'name': 'date', 'type': 'DateTime', 'position': 3},
        ])
        self.assertEqual(len(parsed), 2)

    def test_documented_day_types_are_not_unreviewed_drift(self):
        official = parse_official_columns(SQL)
        actual = {
            **official,
            'hku_data.day_k': [
                {'name': 'market', 'type': 'FixedString(2)', 'position': 1},
                {'name': 'code', 'type': 'FixedString(6)', 'position': 2},
                {'name': 'date', 'type': 'DateTime', 'position': 3},
            ],
        }
        differences = compare_columns(official, actual)['hku_data.day_k']['differences']
        self.assertEqual(len(differences), 2)
        self.assertTrue(all(
            item['provenance'] == 'DOCUMENTED_PREEXISTING_COMPATIBILITY_TYPE'
            for item in differences))

    def test_unexpected_column_change_requires_review(self):
        official = parse_official_columns(SQL)
        actual = {**official, 'hku_base.version': [
            {'name': 'id', 'type': 'UInt32', 'position': 1},
            {'name': 'version', 'type': 'Int32', 'position': 2},
        ]}
        item = compare_columns(official, actual)['hku_base.version']['differences'][0]
        self.assertEqual(item['provenance'], 'UNREVIEWED_SCHEMA_DIFFERENCE')

    def test_classifies_our_and_external_objects(self):
        self.assertEqual(classify_auxiliary(
            'hku_data.index_min1_stage_20261016')['origin'],
            'THIS_MIGRATION_STAGE')
        self.assertEqual(classify_auxiliary(
            'hku_data.day_k_restore_20261016')['cleanup'],
            'RETAIN_UNTIL_FINAL_ACCEPTANCE_AND_RETENTION_COMPLETE')
        self.assertEqual(classify_auxiliary(
            'hku_data._qdc_stage_day_abc')['created_by_this_migration'], False)
        self.assertEqual(classify_auxiliary(
            'hku_data.factor_day_repair_20261016')['cleanup'],
            'RETAIN_UNTIL_FACTOR_OWNER_REVIEW_AND_FINAL_CLEANUP')

    def test_inventory_only_includes_nonofficial_objects(self):
        tables = {
            'hku_data.day_k': {'engine': 'MergeTree', 'uuid': '1',
                               'rows': 3, 'bytes': 4},
            'hku_data.index_min5_stage_20261016': {
                'engine': 'MergeTree', 'uuid': '2', 'rows': 5, 'bytes': 6},
        }
        rows = auxiliary_inventory(tables, {'hku_data.day_k'})
        self.assertEqual([row['table'] for row in rows], [
            'hku_data.index_min5_stage_20261016'])

    def test_fund_stage_whitelist_does_not_claim_factors_or_similar_names(self):
        self.assertTrue(classify_auxiliary('hku_data.fund_day_stage_20261021')['created_by_this_migration'])
        self.assertFalse(classify_auxiliary('hku_data.factor_day')['created_by_this_migration'])
        self.assertIsNone(classify_auxiliary('hku_data.fund_day_stage_other')['created_by_this_migration'])


if __name__ == '__main__':
    unittest.main()
