import unittest

from historical.hikyuu.ingest.daily_run_result import capture_exit_code, run_outcome


class RunResultTests(unittest.TestCase):
    def test_stopped_capture_never_reports_success(self):
        self.assertNotEqual(capture_exit_code(dict(status='DAILY_CAPTURE_STOPPED'), 26, True), 0)

    def test_all_deliveries_need_final_ack_but_review_is_a_final_result(self):
        result = dict(status='DAILY_CAPTURE_FINISHED_NOT_PUBLICATION_CONFIRMATION',
                      counts={'delivered': 26}, ack_counts={'ACK_VERIFIED': 25, 'ACK_REQUIRES_REVIEW': 1}, ack_pending=0)
        self.assertEqual(capture_exit_code(result, 26, True), 0)
        result['ack_counts']['ACK_VERIFIED'] = 24
        self.assertNotEqual(capture_exit_code(result, 26, True), 0)

    def test_missing_capture_and_upload_failures_are_not_success(self):
        for counts in ({'DELIVERED_NOT_PUBLISHED': 25, 'CAPTURE_REQUIRES_REVIEW': 1},
                       {'delivered': 25, 'UPLOAD_REQUIRES_REVIEW': 1}):
            self.assertNotEqual(capture_exit_code(dict(
                status='DAILY_CAPTURE_FINISHED_NOT_PUBLICATION_CONFIRMATION', counts=counts,
                ack_counts={'ACK_VERIFIED': 25}, ack_pending=0), 26, True), 0)

    def test_incomplete_run_is_resumable_not_finished(self):
        self.assertEqual(run_outcome(dict(missing=1, review=0)), 'INCOMPLETE')
        self.assertEqual(run_outcome(dict(missing=0, review=1)), 'COMPLETED_WITH_REVIEW')
        self.assertEqual(run_outcome(dict(missing=0, review=0)), 'VERIFIED')
        self.assertEqual(run_outcome(dict(missing=0, review=0, reference_status='REFERENCE_RUN_FAILED')),
                         'COMPLETED_WITH_REVIEW')
        self.assertEqual(run_outcome(dict(missing=0, review=0, reference_status='REFERENCE_RUN_FINISHED')),
                         'VERIFIED')
        self.assertEqual(run_outcome(dict(missing=0, review=0, reference_status='REFERENCE_RUN_FINISHED',
                                          reference_observed='REFERENCE_RUN_FAILED')), 'COMPLETED_WITH_REVIEW')


if __name__ == '__main__':
    unittest.main()
