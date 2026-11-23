from pathlib import Path
import tempfile
import unittest

import hikyuu_detail_daily_notify as n


class NotifyTests(unittest.TestCase):
    def test_success_message_reports_held_units_and_no_false_full_coverage(self):
        report=dict(status='TDX_DETAIL_DAILY_PIPELINE_PUBLISHED_AND_VERIFIED',day=20261027,candidate_units=3,
                    screening_groups={'INDEX:TIMELINE':{'HELD_UNRESOLVED':2},'FUND:TRANSACTION':{'HELD_UNRESOLVED':1}},
                    publication_counts={'INSERTED':3,'REUSED':0})
        text=n.message_for(report)
        self.assertIn('交易日期：2026-10-27',text)
        self.assertIn('暂缓单位：3',text)
        self.assertIn('暂缓单位不视为完成',text)
        self.assertNotIn('全市场完成',text)

    def test_failure_does_not_include_exception_or_secrets(self):
        report=dict(status='TDX_DETAIL_DAILY_PIPELINE_STOPPED_REQUIRES_REVIEW',day=20261027,
                    error='secret URL credential',production_writes=None,do_not_rerun=True,failed_stage='publication')
        text=n.message_for(report)
        self.assertIn('本次数据库写入：未知',text)
        self.assertIn('禁止直接重跑',text)
        self.assertNotIn('secret',text)

    def test_notification_uses_credential_without_altering_business_result(self):
        with tempfile.TemporaryDirectory() as folder:
            root=Path(folder)
            (root/'wecom_webhook').write_text('https://qyapi.weixin.qq.com/cgi-bin/webhook/send?key=test',encoding='utf-8')
            sent=[]
            result=n.notify(dict(status='TDX_DETAIL_DAILY_PIPELINE_PUBLISHED_AND_VERIFIED',day=20261027),
                            {'CREDENTIALS_DIRECTORY':str(root)},lambda url,msg:sent.append((url,msg)))
            self.assertEqual(result,{'wecom_notification':'SENT'})
            self.assertEqual(len(sent),1)
            failed=n.notify(dict(day=20261027),{'CREDENTIALS_DIRECTORY':str(root)},lambda *_:(_ for _ in ()).throw(TimeoutError()))
            self.assertEqual(failed,{'wecom_notification':'FAILED','wecom_notification_error_type':'TimeoutError'})
            self.assertEqual(n.notify({},{}),{'wecom_notification':'NOT_CONFIGURED'})


if __name__=='__main__': unittest.main()
