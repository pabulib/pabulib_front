import unittest
import tempfile
from contextlib import contextmanager
from datetime import datetime
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock, patch

from scripts import rule_comparison_worker as worker


class RuleComparisonWorkerTests(unittest.TestCase):
    def test_shutdown_returns_owned_job_to_queue(self):
        now = datetime.utcnow()
        job = SimpleNamespace(status="running", engine_version=worker.RULE_ENGINE_VERSION,
                              started_at=now, file_id=1, file_mtime=now, alternative_rule="greedy")
        with tempfile.NamedTemporaryFile() as source:
            file = SimpleNamespace(id=1, is_current=True, file_mtime=now,
                                   path=source.name, file_name="fixture.pb")
            session = Mock()
            job_query, file_query = Mock(), Mock()
            session.query.side_effect = lambda model: job_query if model is worker.PBRuleComparisonJob else file_query
            job_query.filter_by.return_value.one.return_value = job
            job_query.filter_by.return_value.with_for_update.return_value.one_or_none.return_value = job
            file_query.filter_by.return_value.one_or_none.return_value = file

            @contextmanager
            def get_session():
                yield session

            with patch.object(worker, "get_session", get_session), patch.object(
                worker, "_compute_with_timeout", side_effect=worker.WorkerShutdown
            ), self.assertRaises(worker.WorkerShutdown):
                worker._process_job(42)
        self.assertEqual(job.status, "pending")
        self.assertIsNone(job.started_at)

    def test_cannot_disable_computation_timeout(self):
        with self.assertRaises(ValueError):
            worker._compute_with_timeout("fixture.pb", Path("/tmp/fixture.pb"), "greedy", 0)

    @patch.object(worker.multiprocessing, "get_context")
    def test_timeout_terminates_child_and_removes_temporary_result(self, context):
        process = Mock()
        process.is_alive.side_effect = [True, True, False]
        context.return_value.Process.return_value = process
        with self.assertRaises(TimeoutError):
            worker._compute_with_timeout("fixture.pb", Path("/tmp/fixture.pb"), "greedy", 1)
        process.terminate.assert_called_once()
        process.kill.assert_called_once()
        result_path = context.return_value.Process.call_args.kwargs["args"][-1]
        self.assertFalse(Path(result_path).exists())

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

        claim.assert_called_once_with(960)
        process.assert_called_once_with(42, timeout_seconds=900)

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
        process.assert_called_once_with(42, timeout_seconds=900)


if __name__ == "__main__":
    unittest.main()
