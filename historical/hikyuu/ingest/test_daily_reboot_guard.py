from datetime import datetime
import unittest

from historical.hikyuu.ingest.run_daily_reboot_guard import action


class DailyRebootGuardTests(unittest.TestCase):
    def test_only_restarts_unfinished_same_day_market_window(self):
        self.assertEqual(action(datetime(2026,11,16,15,29),'inactive',False),'OUTSIDE_SAME_DAY_WINDOW')
        self.assertEqual(action(datetime(2026,11,16,15,30),'inactive',False),'CHECK_DEPENDENCIES')
        self.assertEqual(action(datetime(2026,11,16,16,0),'failed',False),'CHECK_DEPENDENCIES')
        self.assertEqual(action(datetime(2026,11,16,16,0),'active',False),'ALREADY_RUNNING')
        self.assertEqual(action(datetime(2026,11,16,16,0),'inactive',True),'ALREADY_FINISHED')
        self.assertEqual(action(datetime(2026,11,16,16,0),'deactivating',False),'STATE_UNCERTAIN')
        self.assertEqual(action(datetime(2026,11,16,23,30),'inactive',False),'OUTSIDE_SAME_DAY_WINDOW')
        self.assertEqual(action(datetime(2026,11,15,16,0),'inactive',False),'OUTSIDE_SAME_DAY_WINDOW')
