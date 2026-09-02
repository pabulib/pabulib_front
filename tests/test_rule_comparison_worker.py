import unittest
from unittest.mock import patch

from scripts import rule_comparison_worker as worker


class RuleComparisonWorkerTests(unittest.TestCase):
    @patch.object(worker.Base.metadata, "create_all")
    @patch.object(worker, "ensure_runtime_schema")
    @patch.object(worker, "_process_job")
    @patch.object(worker, "_claim_next_job", return_value=42)
    def test_recycles_after_configured_job_count(
        self, claim, process, ensure_schema, create_all
    ):
        worker.run(
            once=False,
            poll_seconds=1,
            stale_after_seconds=60,
            max_jobs_per_process=1,
        )

        claim.assert_called_once_with(60)
        process.assert_called_once_with(42, timeout_seconds=0)

    @patch.object(worker.time, "sleep")
    @patch.object(worker.Base.metadata, "create_all")
    @patch.object(worker, "ensure_runtime_schema")
    @patch.object(worker, "_process_job")
    @patch.object(worker, "_claim_next_job", side_effect=[None, 42])
    def test_waits_for_a_job_instead_of_exiting_when_queue_is_empty(
        self, claim, process, ensure_schema, create_all, sleep
    ):
        worker.run(
            once=False,
            poll_seconds=2,
            stale_after_seconds=60,
            max_jobs_per_process=1,
        )

        sleep.assert_called_once_with(2)
        process.assert_called_once_with(42, timeout_seconds=0)


if __name__ == "__main__":
    unittest.main()
