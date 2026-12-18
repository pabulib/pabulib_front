import tempfile
import unittest
from datetime import datetime
from pathlib import Path

from app.models import PBFile
from app.pabustats.service import _compare_voter_representation, _compute_recorded_analysis


class RecordedOutcomeAnalysisTests(unittest.TestCase):
    FIXTURE = """META
key;value
budget;100
vote_type;approval
PROJECTS
project_id;name;cost;selected
1;A;60;1
2;B;40;0
3;C;40;1
VOTES
voter_id;vote
v1;1,2
v2;2
v3;3
"""

    def _analyse(self, content: str, vote_type: str = "approval") -> dict:
        with tempfile.NamedTemporaryFile(
            "w", suffix=".pb", encoding="utf-8", delete=False
        ) as source:
            source.write(content)
            path = Path(source.name)
        try:
            row = PBFile(
                id=1,
                file_name="fixture.pb",
                path=str(path),
                vote_type=vote_type,
                file_mtime=datetime.now(),
                ingested_at=datetime.now(),
                group_key="fixture",
            )
            return _compute_recorded_analysis(row)
        finally:
            path.unlink(missing_ok=True)

    def test_computes_recorded_outcome_metrics(self):
        result = self._analyse(self.FIXTURE)

        self.assertTrue(result["ok"])
        summary = result["summary"]
        self.assertEqual(summary["selected_cost"], 100)
        self.assertEqual(summary["budget_utilisation"], 1)
        self.assertEqual(summary["represented_voters"], 2)
        self.assertEqual(summary["unrepresented_voters"], 1)
        self.assertAlmostEqual(summary["representation_rate"], 2 / 3)
        self.assertAlmostEqual(summary["mean_approved_winners"], 2 / 3)
        self.assertEqual(summary["captured_approval_share"], 0.5)
        self.assertEqual(
            summary["approved_winners_distribution"],
            {"0": 1, "1": 2, "2": 0, "3+": 0},
        )

    def test_compares_voter_representation_between_outcomes(self):
        with tempfile.NamedTemporaryFile(
            "w", suffix=".pb", encoding="utf-8", delete=False
        ) as source:
            source.write(self.FIXTURE)
            path = Path(source.name)
        try:
            row = PBFile(id=1, file_name="fixture.pb", path=str(path))
            result = _compare_voter_representation(row, {"1", "3"}, {"2", "3"})
        finally:
            path.unlink(missing_ok=True)

        self.assertEqual(result["alternative_representation_rate"], 1)
        self.assertAlmostEqual(result["representation_rate_change"], 1 / 3)
        self.assertEqual(result["voters_gaining_representation"], 1)
        self.assertEqual(result["voters_losing_representation"], 0)
        self.assertAlmostEqual(result["mean_funded_choices_change"], 1 / 3)

    def test_rejects_non_approval_ballots(self):
        result = self._analyse("", vote_type="score")

        self.assertFalse(result["ok"])

    def test_preserves_fractional_spend_and_counts_empty_ballots(self):
        result = self._analyse(self.FIXTURE.replace("A;60", "A;59.25") + "v4;\n")
        self.assertEqual(result["summary"]["selected_cost"], 99.25)
        self.assertEqual(result["summary"]["budget_utilisation"], .9925)
        self.assertEqual(result["summary"]["representation_rate"], .5)

    def test_rejects_nonfinite_budget(self):
        result = self._analyse(self.FIXTURE.replace("budget;100", "budget;NaN"))
        self.assertFalse(result["ok"])
        self.assertEqual(result["status"], "unavailable")

    def test_requires_cost_for_each_selected_project(self):
        result = self._analyse(
            """META
key;value
budget;100
PROJECTS
project_id;name;cost;selected
1;A;;1
VOTES
voter_id;vote
v1;1
"""
        )

        self.assertFalse(result["ok"])
        self.assertIn("cost", result["message"].lower())


if __name__ == "__main__":
    unittest.main()
