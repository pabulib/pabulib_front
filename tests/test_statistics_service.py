import unittest
from contextlib import contextmanager
from datetime import datetime
from decimal import Decimal
from types import SimpleNamespace
from unittest.mock import patch

from sqlalchemy import create_engine
from sqlalchemy.orm import sessionmaker

from app.models import PBFile
from app.services.pb_service import aggregate_statistics_cached
from app.utils.formatting import format_compact_eur
from app.services.statistics_service import budget_in_eur, build_statistics, _ECB_RATES, _ECB_LATEST_YEAR


def dataset(**overrides):
    fields = dict(
        file_name="Example.pb", country="Poland", unit="Example", year=2025,
        num_projects=10, num_votes=100, num_selected_projects=2, budget=1000,
        currency="PLN", vote_type="approval", rule_raw="greedy",
        first_ingested_at=datetime(2025, 6, 1), ingested_at=datetime(2026, 12, 1),
        has_category=True, has_beneficiaries=False, has_geo=False,
    )
    return SimpleNamespace(**(fields | overrides))


class StatisticsTests(unittest.TestCase):
    def test_budget_conversion_and_coverage(self):
        pln = Decimal(1000) / _ECB_RATES[2025]["PLN"]
        huf = Decimal(1000) / _ECB_RATES[2025]["HUF"]
        files = [
            dataset(),
            dataset(country="Hungary", currency="HUF"),
            dataset(country="Germany", currency="EUR", budget=500),
            dataset(currency="XYZ"),
            dataset(budget=None),
            dataset(currency="PLN", year=_ECB_LATEST_YEAR + 1),
        ]
        totals, series = build_statistics(files)
        fallback = Decimal(1000) / _ECB_RATES[_ECB_LATEST_YEAR]["PLN"]
        self.assertAlmostEqual(totals["total_budget_eur"], float(pln + huf + 500 + fallback))
        self.assertEqual(totals["converted_files"], 4)
        self.assertEqual(totals["missing_budget_files"], 1)
        self.assertEqual(totals["missing_rate_files"], 1)
        self.assertEqual(totals["fallback_rate_files"], 1)
        country = {row["label"]: row["value"] for row in series["budget_per_country_eur"]}
        self.assertAlmostEqual(country["Hungary"], float(huf))
        self.assertAlmostEqual(country["Poland"], float(pln + fallback))
        self.assertEqual(country["Germany"], 500)
        self.assertIsNone(budget_in_eur(1000, "PLN", 1990))
        self.assertEqual(budget_in_eur(1000, "EUR", None), Decimal(1000))
        self.assertEqual(series["library_growth"][-1]["value"], 6)
        self.assertEqual(totals["total_votes"], 600)
        self.assertEqual(totals["latest_file_update"], datetime(2026, 12, 1))
        flags = {row["label"]: row["flag_code"] for row in series["countries_summary"]}
        self.assertEqual(flags, {"Poland": "pl", "Hungary": "hu", "Germany": "de"})
        self.assertEqual(format_compact_eur(655722105.23), "€655.7M")

    def test_current_versions_and_fresh_data(self):
        engine = create_engine("sqlite:///:memory:")
        PBFile.__table__.create(engine)
        Session = sessionmaker(bind=engine)

        @contextmanager
        def get_session():
            with Session.begin() as session:
                yield session

        def insert(name, current=True, votes=100, ingested_at=datetime(2026, 12, 1)):
            data = vars(dataset(file_name=name, num_votes=votes, ingested_at=ingested_at))
            with Session.begin() as session:
                session.add(PBFile(**data, path=name, group_key=name, file_mtime=datetime(2026, 12, 1), is_current=current))

        try:
            insert("current.pb")
            insert("old.pb", False, 999, datetime(2026, 12, 22))
            with patch("app.services.pb_service.get_session", get_session):
                totals, _ = aggregate_statistics_cached()
                self.assertEqual((totals["total_files"], totals["total_votes"]), (1, 100))
                self.assertEqual(totals["latest_file_update"], datetime(2026, 12, 1))
                insert("new.pb", votes=200, ingested_at=datetime(2026, 12, 2))
                totals, _ = aggregate_statistics_cached()
                self.assertEqual((totals["total_files"], totals["total_votes"]), (2, 300))
                self.assertEqual(totals["latest_file_update"], datetime(2026, 12, 2))
        finally:
            engine.dispose()


if __name__ == "__main__":
    unittest.main()
