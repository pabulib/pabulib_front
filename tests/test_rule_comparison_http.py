import tempfile
import unittest
from contextlib import contextmanager
from datetime import datetime
from types import SimpleNamespace
from unittest.mock import Mock, patch

from flask import Flask
from app import routes


class RuleComparisonHttpTests(unittest.TestCase):
    def setUp(self):
        self.file = tempfile.NamedTemporaryFile(suffix='.pb')
        self.pb_file = SimpleNamespace(id=1, path=self.file.name, file_mtime=datetime.utcnow(),
            file_name='fixture.pb', rule_raw='greedy', vote_type='approval', num_selected_projects=1)
        self.session = Mock()
        self.session.query.return_value.filter.return_value.first.return_value = self.pb_file
        self.app = Flask(__name__)
        self.app.testing = True
        self.app.config['RATELIMIT_ENABLED'] = False
        self.app.register_blueprint(routes.bp)

    def tearDown(self):
        self.file.close()

    @contextmanager
    def get_session(self):
        yield self.session

    def test_get_cache_miss_never_admits_work(self):
        with patch.object(routes, 'get_session', self.get_session), patch.object(
            routes, 'get_or_compute_rule_comparison', return_value={'cache_pending': True, 'ok': False}
        ) as compute, patch.object(routes, 'find_rule_comparison_job', return_value=None), patch.object(
            routes, 'enqueue_rule_comparison'
        ) as enqueue:
            response = self.app.test_client().get('/preview/fixture.pb/rule-comparison?rule=phragmen')
            self.assertEqual(response.status_code, 200)
            enqueue.assert_not_called()
            self.assertFalse(compute.call_args.kwargs['allow_compute'])

    def test_post_enqueues_once_and_returns_pollable_status(self):
        with patch.object(routes, 'get_session', self.get_session), patch.object(
            routes, 'get_or_compute_rule_comparison', return_value={'cache_pending': True, 'ok': False}
        ), patch.object(routes, 'find_rule_comparison_job', return_value=None), patch.object(
            routes, 'enqueue_rule_comparison', return_value=SimpleNamespace(
                status='pending', last_error=None, alternative_rule='phragmen')
        ) as enqueue:
            response = self.app.test_client().post('/preview/fixture.pb/rule-comparison?rule=phragmen')
            self.assertEqual(response.status_code, 202)
            self.assertEqual(response.json['job_status'], 'pending')
            enqueue.assert_called_once()
