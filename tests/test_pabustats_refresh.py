from contextlib import contextmanager
from datetime import datetime
import unittest
from unittest.mock import patch

from sqlalchemy import create_engine
from sqlalchemy.orm import sessionmaker

from app.db import Base
from app.models import PBFile, PBRuleComparison, PBRuleComparisonJob, PabustatsAnalysis
from app.pabustats.service import ANALYSIS_SCHEMA_VERSION
from scripts import pabustats_refresh as refresh
# Register SQLite compilation for MEDIUMTEXT.
from test_rule_comparison_queue import _compile_mediumtext_for_sqlite


class PabustatsRefreshTests(unittest.TestCase):
    def setUp(self):
        self.engine = create_engine('sqlite:///:memory:')
        Base.metadata.create_all(self.engine, tables=[PBFile.__table__, PBRuleComparison.__table__,
            PBRuleComparisonJob.__table__, PabustatsAnalysis.__table__])
        self.Session = sessionmaker(bind=self.engine, expire_on_commit=False)
        now = datetime.utcnow()
        with self.Session.begin() as session:
            for i in range(4):
                file = PBFile(file_name=f'{i}.pb', path=f'/tmp/{i}.pb', group_key=str(i),
                    rule_raw='greedy', vote_type='approval', num_votes=10+i,
                    num_projects=3, num_selected_projects=1, is_current=True,
                    file_mtime=now, ingested_at=now)
                session.add(file)
                session.flush()
                session.add(PabustatsAnalysis(file_id=file.id, file_name=file.file_name,
                    file_mtime=now, schema_version=ANALYSIS_SCHEMA_VERSION, status='ready', data='{}'))

    def tearDown(self):
        self.engine.dispose()

    @contextmanager
    def session(self):
        with self.Session.begin() as session:
            yield session

    def test_batch_only_queues_bounded_work_and_does_not_retry_failures(self):
        with patch.object(refresh, 'get_session', self.session), patch(
            'app.services.rule_comparison_service._compute_rule_comparison'
        ) as compute:
            counts = refresh.queue_missing_comparisons(rule='equalshares/add1', max_jobs=2)
            self.assertEqual(counts['queued'], 2)
            compute.assert_not_called()
            with self.Session.begin() as session:
                job = session.query(PBRuleComparisonJob).order_by(PBRuleComparisonJob.id).first()
                job.status = 'failed'
            counts = refresh.queue_missing_comparisons(rule='equalshares/add1', max_jobs=1)
            self.assertEqual(counts['failed'], 1)
            self.assertEqual(counts['pending'], 1)
            self.assertEqual(counts['queued'], 1)
