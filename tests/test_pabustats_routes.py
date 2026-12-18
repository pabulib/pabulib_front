import csv
import io
import unittest
from contextlib import contextmanager
from datetime import datetime, timedelta
from pathlib import Path
from unittest.mock import patch

from flask import Flask
from jinja2 import ChoiceLoader, DictLoader, FileSystemLoader
from sqlalchemy import create_engine
from sqlalchemy.dialects.mysql import MEDIUMTEXT
from sqlalchemy.ext.compiler import compiles
from sqlalchemy.orm import sessionmaker

from app.db import Base
from app.models import PBFile, PBRuleComparison, PabustatsAnalysis
from app.pabustats import routes
from app.pabustats.service import ANALYSIS_SCHEMA_VERSION
from app.services.rule_comparison_service import RULE_ENGINE_VERSION


@compiles(MEDIUMTEXT, 'sqlite')
def mediumtext_sqlite(_type, _compiler, **_kwargs):
    return 'TEXT'


class PabustatsRoutesTests(unittest.TestCase):
    def setUp(self):
        self.engine = create_engine('sqlite:///:memory:')
        Base.metadata.create_all(self.engine, tables=[
            PBFile.__table__, PBRuleComparison.__table__, PabustatsAnalysis.__table__,
        ])
        self.Session = sessionmaker(bind=self.engine, expire_on_commit=False)
        self.now = datetime.utcnow()
        self.app = Flask(__name__)
        self.app.testing = True
        self.app.jinja_loader = ChoiceLoader([
            DictLoader({'base.html': '{% block body %}{% endblock %}'}),
            FileSystemLoader(str(Path(__file__).resolve().parents[1] / 'app/templates')),
        ])
        self.app.add_url_rule('/preview/<path:filename>', endpoint='main.preview_file', view_func=lambda filename: '')
        self.app.add_url_rule('/contact', endpoint='main.contact_page', view_func=lambda: '')
        self.app.add_url_rule('/preview/<path:filename>/rule-comparison', endpoint='main.preview_rule_comparison', view_func=lambda filename: '')
        self.app.register_blueprint(routes.bp)
        self.client = self.app.test_client()
        self.patcher = patch.object(routes, 'get_session', self.session)
        self.patcher.start()

    def tearDown(self):
        self.patcher.stop()
        self.engine.dispose()

    @contextmanager
    def session(self):
        with self.Session.begin() as session:
            yield session

    def add_file(self, name, similarity=None, rule='greedy', stale=False):
        with self.Session.begin() as session:
            file = PBFile(file_name=name, path='/tmp/' + name, group_key=name,
                          file_mtime=self.now, ingested_at=self.now, is_current=True,
                          unit=name, vote_type='approval', rule_raw=rule,
                          num_selected_projects=1, num_projects=3, num_votes=4)
            session.add(file)
            session.flush()
            session.add(PabustatsAnalysis(
                file_id=file.id, file_name=name, file_mtime=self.now - timedelta(days=1) if stale else self.now,
                schema_version=ANALYSIS_SCHEMA_VERSION, status='ready', data='{}',
                analysed_voters=4, represented_voters=2, unrepresented_voters=2,
                representation_rate=.5, budget_utilisation=1,
            ))
            if similarity is not None:
                session.add(PBRuleComparison(
                    file_id=file.id, alternative_rule='equalshares/add1', file_mtime=self.now,
                    engine_version=RULE_ENGINE_VERSION, data='{}', winner_jaccard=similarity,
                    comparison_selected='equalshares/add1', alternative_representation_rate=.75,
                    representation_rate_change=.25,
                ))

    def test_hides_identical_outcomes_and_displays_before_after(self):
        self.add_file('changed.pb', .5)
        self.add_file('identical.pb', 1)
        response = self.client.get('/pabustats?tab=sensitivity')
        self.assertEqual(response.status_code, 200)
        html = response.get_data(as_text=True)
        self.assertIn('2 of 2 eligible datasets calculated', html)
        self.assertIn('Showing 1 of 1 comparisons with different winners', html)
        self.assertIn('50.00%', html)
        self.assertIn('75.00%', html)
        self.assertIn('+25.00 pp', html)
        self.assertIn('Show identical outcomes (1)', html)
        html = self.client.get('/pabustats?tab=sensitivity&show_identical=1').get_data(as_text=True)
        self.assertIn('Showing 2 of 2 comparisons', html)

    def test_csv_uses_the_same_filters_and_exposes_before_after(self):
        self.add_file('changed.pb', .5)
        self.add_file('identical.pb', 1)
        self.add_file('same-rule.pb', .5, rule='equalshares/add1')
        self.add_file('unknown-rule.pb', .5, rule='unknown')
        response = self.client.get('/pabustats/rules/export.csv')
        self.assertEqual(response.status_code, 200)
        rows = list(csv.DictReader(io.StringIO(response.get_data(as_text=True))))
        self.assertEqual([row['filename'] for row in rows], ['changed.pb'])
        self.assertEqual(float(rows[0]['recorded_representation_rate']), .5)
        self.assertEqual(float(rows[0]['alternative_representation_rate']), .75)
        response = self.client.get('/pabustats/rules/export.csv?show_identical=1')
        self.assertEqual(len(list(csv.DictReader(io.StringIO(response.get_data(as_text=True))))), 2)

    def test_excludes_stale_analyses_and_unknown_rules_from_eligibility(self):
        self.add_file('current.pb')
        self.add_file('stale.pb', stale=True)
        self.add_file('unknown.pb', rule='unknown')
        html = self.client.get('/pabustats?tab=sensitivity').get_data(as_text=True)
        self.assertIn('0 of 1 eligible datasets calculated', html)

    def test_filter_is_applied_before_pagination(self):
        for i in range(102):
            self.add_file(f'changed-{i:03}.pb', .5)
        for i in range(3):
            self.add_file(f'identical-{i}.pb', 1)
        html = self.client.get('/pabustats?tab=sensitivity&page=2').get_data(as_text=True)
        self.assertIn('Showing 2 of 102 comparisons with different winners', html)
        self.assertIn('Page 2 of 2', html)
