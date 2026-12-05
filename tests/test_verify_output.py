import unittest

from scripts.verify_output import verify


class OutputTest(unittest.TestCase):
    def setUp(self):
        self.old = {"run_id": "previous", "generated_at": "old-time", "status": "COMPLETE"}
        self.new = {"run_id": "new", "generated_at": "new-time", "status": "COMPLETE"}

    def test_accepts_current_output(self):
        verify(self.old, self.new, [self.new], 0)

    def test_accepts_fresh_failure_only_as_failure(self):
        failed = dict(self.new, status="FAILED")
        verify(self.old, failed, [failed], 1)
        with self.assertRaises(ValueError):
            verify(self.old, failed, [failed], 0)

    def test_rejects_stale_output_on_zero_or_nonzero_exit(self):
        for code in (0, 1):
            with self.assertRaises(ValueError):
                verify(self.old, self.old, [self.old], code)

    def test_rejects_partial_or_mismatched_write(self):
        for log in ([self.old], [dict(self.new, generated_at="other")]):
            with self.assertRaises(ValueError):
                verify(self.old, self.new, log, 0)
