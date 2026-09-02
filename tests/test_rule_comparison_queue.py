import unittest
from datetime import datetime, timedelta

from sqlalchemy import create_engine
from sqlalchemy.dialects.mysql import MEDIUMTEXT
from sqlalchemy.ext.compiler import compiles
from sqlalchemy.orm import sessionmaker

from app.db import Base
from app.models import PBFile, PBRuleComparisonJob
from app.services.rule_comparison_queue import (
    enqueue_rule_comparison,
    find_rule_comparison_job,
    job_payload,
    queue_capacity_message,
)


@compiles(MEDIUMTEXT, "sqlite")
def _compile_mediumtext_for_sqlite(_type, _compiler, **_kwargs):
    return "TEXT"


class RuleComparisonQueueTests(unittest.TestCase):
    def setUp(self):
        self.engine = create_engine("sqlite:///:memory:")
        Base.metadata.create_all(
            self.engine,
            tables=[PBFile.__table__, PBRuleComparisonJob.__table__],
        )
        self.Session = sessionmaker(bind=self.engine, expire_on_commit=False)
        now = datetime.utcnow()
        with self.Session.begin() as session:
            pb_file = PBFile(
                file_name="fixture.pb",
                path="/tmp/fixture.pb",
                file_mtime=now,
                ingested_at=now,
                is_current=True,
                group_key="fixture",
            )
            session.add(pb_file)
            session.flush()
            self.file_id = pb_file.id

    def tearDown(self):
        self.engine.dispose()

    def test_enqueue_is_idempotent_while_job_is_active(self):
        with self.Session.begin() as session:
            pb_file = session.query(PBFile).filter_by(id=self.file_id).one()
            first = enqueue_rule_comparison(
                session=session, pb_file=pb_file, alternative_rule="equalshares/add1"
            )
            first_id = first.id
            second = enqueue_rule_comparison(
                session=session, pb_file=pb_file, alternative_rule="equalshares/add1"
            )
            self.assertEqual(second.id, first_id)
            self.assertEqual(second.status, "pending")

    def test_failed_job_can_be_retried(self):
        with self.Session.begin() as session:
            pb_file = session.query(PBFile).filter_by(id=self.file_id).one()
            job = enqueue_rule_comparison(
                session=session, pb_file=pb_file, alternative_rule="equalshares/add1"
            )
            job.status = "failed"
            job.last_error = "boom"

        with self.Session.begin() as session:
            pb_file = session.query(PBFile).filter_by(id=self.file_id).one()
            job = enqueue_rule_comparison(
                session=session, pb_file=pb_file, alternative_rule="equalshares/add1"
            )
            self.assertEqual(job.status, "pending")
            self.assertIsNone(job.last_error)

    def test_new_file_version_resets_the_job(self):
        with self.Session.begin() as session:
            pb_file = session.query(PBFile).filter_by(id=self.file_id).one()
            job = enqueue_rule_comparison(
                session=session, pb_file=pb_file, alternative_rule="greedy"
            )
            job.status = "complete"
            job.attempts = 2

        with self.Session.begin() as session:
            pb_file = session.query(PBFile).filter_by(id=self.file_id).one()
            pb_file.file_mtime += timedelta(seconds=1)
            job = enqueue_rule_comparison(
                session=session, pb_file=pb_file, alternative_rule="greedy"
            )
            self.assertEqual(job.status, "pending")
            self.assertEqual(job.attempts, 0)

    def test_payload_exposes_pollable_status(self):
        with self.Session.begin() as session:
            pb_file = session.query(PBFile).filter_by(id=self.file_id).one()
            job = enqueue_rule_comparison(
                session=session, pb_file=pb_file, alternative_rule="phragmen"
            )
            payload = job_payload(job)
            self.assertTrue(payload["cache_pending"])
            self.assertEqual(payload["job_status"], "pending")
            self.assertIsNotNone(
                find_rule_comparison_job(
                    session=session,
                    file_id=self.file_id,
                    alternative_rule="phragmen",
                )
            )

    def test_queue_capacity_limits_active_jobs_per_file(self):
        with self.Session.begin() as session:
            pb_file = session.query(PBFile).filter_by(id=self.file_id).one()
            enqueue_rule_comparison(
                session=session, pb_file=pb_file, alternative_rule="phragmen"
            )
            enqueue_rule_comparison(
                session=session, pb_file=pb_file, alternative_rule="equalshares"
            )
            self.assertIsNotNone(
                queue_capacity_message(session=session, file_id=self.file_id)
            )

    def test_timeout_failure_is_not_offered_for_automatic_retry(self):
        with self.Session.begin() as session:
            pb_file = session.query(PBFile).filter_by(id=self.file_id).one()
            job = enqueue_rule_comparison(
                session=session, pb_file=pb_file, alternative_rule="phragmen"
            )
            job.status = "failed"
            job.last_error = (
                "This comparison is too expensive to compute safely on this "
                "server (time limit: 15 minutes)."
            )
            payload = job_payload(job)
            self.assertTrue(payload["too_expensive"])
            self.assertFalse(payload["retryable"])
            self.assertEqual(payload["message"], job.last_error)


if __name__ == "__main__":
    unittest.main()
