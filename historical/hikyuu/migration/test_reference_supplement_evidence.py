import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import Mock, patch

import reference_supplement_evidence as module
from hikyuu_daily_stock_discovery import POLICY, registry_hash


class SupplementEvidenceTests(unittest.TestCase):
    def test_no_write_discovery_is_auditable_but_not_an_authorized_addition(self):
        report=dict(self.report,production_writes=False,inserted_rows=0)
        report.pop('publication_directory')
        self.save(self.discovery/'report.json',report)
        with patch.object(module,'load_plan',return_value=(self.plan_data,dict(plan_sha256='abc'))), \
             patch.object(module,'stock_state',return_value=[dict(state='EXACT')]):
            self.assertEqual(module.verified_existing_observations(self.control,self.discovery,Mock()),self.approvals)
            with self.assertRaises(KeyError): module.verified_additions(self.control,self.discovery,Mock())
        with patch.object(module,'load_plan',return_value=(self.plan_data,dict(plan_sha256='abc'))), \
             patch.object(module,'stock_state',return_value=[dict(state='CONFLICT')]):
            with self.assertRaisesRegex(ValueError,'does not match'):
                module.verified_existing_observations(self.control,self.discovery,Mock())

    def test_no_write_observation_in_plan_still_requires_original_ack(self):
        from historical.hikyuu.ingest.prepare_daily_market_supplements import plan_day,SupplementNeedsReview
        from historical.hikyuu.ingest.test_daily_market_supplement_manifest import SupplementManifestTests,sha
        report=dict(self.report,production_writes=False,inserted_rows=0);report.pop('publication_directory')
        self.save(self.discovery/'report.json',report)
        with patch.object(module,'load_plan',return_value=(self.plan_data,dict(plan_sha256='abc'))), \
             patch.object(module,'stock_state',return_value=[dict(state='EXACT')]):
            observed=module.verified_existing_observations(self.control,self.discovery,Mock())
        fixture=SupplementManifestTests();fixture.setUp()
        plans=self.control/'daily-plans';plans.mkdir()
        digest=sha(fixture.new)
        (plans/('plan_'+digest+'.json')).write_bytes(fixture.new)
        (plans/'reference_2026-11-06.json').write_text(json.dumps(dict(
            schema='terminal-daily-plan-reference-v1',trade_day='2026-11-06',plan_sha256=digest)))
        with self.assertRaises(SupplementNeedsReview) as caught:
            plan_day('2026-11-06',observed,plan_root=plans,calendar_root=self.control/'calendars',
                     run_root=self.control/'runs',manifest_root=self.control/'manifests',audit_only=True)
        self.assertEqual(caught.exception.code,'ORIGINAL_ACK_UNAVAILABLE')
        self.assertEqual(caught.exception.symbols,['920085.BJ'])

    def setUp(self):
        self.tmp=tempfile.TemporaryDirectory(dir=Path.cwd())
        self.addCleanup(self.tmp.cleanup)
        self.control=Path(self.tmp.name).resolve()
        self.discovery=self.control/'stock-discovery'/'run_1'
        self.plan=self.control/'stock-metadata-plans'/'run_1'
        self.publish=self.control/'stock-metadata-publishes'/'run_1'
        for path in (self.discovery,self.plan,self.publish,self.control/'stock-metadata-attempts'):
            path.mkdir(parents=True)
        self.registry=dict(schema_version=3, policy=POLICY, watermark=20261027,
                           reviewed_at='2026-11-09', entries=[dict(
                               market='BJ', code='920085', name='N森峰', type=11,
                               valid=1, startDate=20261106, endDate=99999999,
                               official_names=['N森峰'])])
        self.approvals=[{field:row[field] for field in module.FIELDS} for row in self.registry['entries']]
        self.plan_data=dict(automatic_registry=self.registry, approvals=self.approvals,
                            approvals_sha256=registry_hash(self.registry),
                            source_policy='TDX_ROUND2_NATIVE_BARS_V1')
        self.report=dict(status='STOCK_DISCOVERY_VERIFIED', report_directory=str(self.discovery),
                         candidates=1, inserted_rows=1, plan_directory=str(self.plan),
                         publication_directory=str(self.publish))
        self.published=dict(status='HIKYUU_DAILY_STOCK_METADATA_PUBLISHED_AND_EXACTLY_VERIFIED',
                            report_directory=str(self.publish), plan_sha256='abc', inserted_rows=1)
        self.save(self.discovery/'report.json', self.report)
        self.save(self.discovery/'discovery.json', dict(registry=self.registry, held=[]))
        self.save(self.plan/'plan.json', {})
        self.save(self.plan/'report.json', {})
        self.save(self.publish/'report.json', self.published)
        self.marker=self.control/'stock-metadata-attempts'/(registry_hash(self.registry)+'.json')
        self.save(self.marker, dict(status='INSERT_SQL_VERIFIED', approvals_sha256=registry_hash(self.registry)))

    @staticmethod
    def save(path, value):
        path.write_text(json.dumps(value,ensure_ascii=False),encoding='utf-8')

    def check(self, state='EXACT'):
        with patch.object(module, 'load_plan', return_value=(self.plan_data,dict(plan_sha256='abc'))), \
             patch.object(module, 'stock_state', return_value=[dict(state=state)]):
            return module.verified_additions(self.control, self.discovery, Mock())

    def test_only_verified_publication_and_exact_database_rows_are_used(self):
        self.assertEqual(self.check(),self.approvals)
        with self.assertRaisesRegex(ValueError,'differs from verified'):
            self.check('CONFLICT')

    def test_missing_ack_or_different_insert_count_prevents_supplement(self):
        self.save(self.marker, dict(status='SEND_PENDING_OR_ATTEMPTED'))
        with self.assertRaisesRegex(ValueError,'unresolved'):
            self.check()
        self.save(self.marker, dict(status='INSERT_SQL_VERIFIED', approvals_sha256=registry_hash(self.registry)))
        self.save(self.publish/'report.json',dict(self.published,inserted_rows=0))
        with self.assertRaisesRegex(ValueError,'count differs'):
            self.check()

    def test_wrong_source_plan_cannot_authorize_supplement(self):
        self.plan_data['source_policy']='UNVERIFIED'
        with self.assertRaisesRegex(ValueError,'approved plan differ'):
            self.check()


if __name__=='__main__':
    unittest.main()
