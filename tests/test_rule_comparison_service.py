import tempfile
import unittest
from pathlib import Path

from app.services.rule_comparison_service import (
    RULE_CATALOG,
    RULE_ENGINE_VERSION,
    _compute_rule_comparison,
    _sync_comparison_summary,
)
from app.models import PBRuleComparison


class RuleComparisonTests(unittest.TestCase):
    FIXTURE = """META
key;value
budget;100
vote_type;approval
rule;official-rule
PROJECTS
project_id;name;cost;selected
1;Popular;80;1
2;Efficient;20;0
3;Broad;40;0
4;Niche;20;1
VOTES
voter_id;vote
v1;1,2
v2;1,2
v3;1,3
v4;3
v5;4
"""

    def setUp(self):
        source = tempfile.NamedTemporaryFile(
            "w", suffix=".pb", encoding="utf-8", delete=False
        )
        source.write(self.FIXTURE)
        source.close()
        self.path = Path(source.name)

    def tearDown(self):
        self.path.unlink(missing_ok=True)

    def test_every_catalogued_rule_returns_a_feasible_comparison(self):
        for rule_id in RULE_CATALOG:
            with self.subTest(rule=rule_id):
                result = _compute_rule_comparison(
                    "fixture.pb", self.path, rule_id
                )
                self.assertTrue(result["ok"])
                self.assertLessEqual(result["summary"]["alternative_cost"], 100)
                self.assertEqual(
                    result["comparison_details"]["engine_version"],
                    RULE_ENGINE_VERSION,
                )
                self.assertIn("sensitivity", result)

    def test_standard_greedy_and_score_per_cost_are_distinct_variants(self):
        standard = _compute_rule_comparison("fixture.pb", self.path, "greedy")
        per_cost = _compute_rule_comparison(
            "fixture.pb", self.path, "greedy-cost-ratio"
        )

        self.assertNotEqual(
            standard["winners"]["alternative"],
            per_cost["winners"]["alternative"],
        )

    def test_rejects_unknown_rule(self):
        from app.services.rule_comparison_service import (
            get_or_compute_rule_comparison,
        )

        # Validation happens before database access.
        result = get_or_compute_rule_comparison(
            file_id=1,
            filename="fixture.pb",
            file_path=self.path,
            file_mtime=None,
            session=None,
            alternative_rule="not-a-rule",
        )
        self.assertFalse(result["supported"])

    def test_rejects_comparing_a_recorded_rule_with_itself(self):
        source = self.path.read_text(encoding="utf-8").replace(
            "rule;official-rule", "rule;greedy"
        )
        self.path.write_text(source, encoding="utf-8")
        result = _compute_rule_comparison("fixture.pb", self.path, "greedy")
        self.assertFalse(result["supported"])
        self.assertTrue(result["same_rule"])

    def test_rejects_comparison_when_recorded_rule_is_unknown(self):
        source = self.path.read_text(encoding="utf-8").replace(
            "rule;official-rule", "rule;unknown"
        )
        self.path.write_text(source, encoding="utf-8")
        result = _compute_rule_comparison(
            "fixture.pb", self.path, "equalshares/add1"
        )
        self.assertFalse(result["supported"])
        self.assertTrue(result["recorded_rule_unknown"])

    def test_copies_list_metrics_into_queryable_cache_columns(self):
        cache = PBRuleComparison(
            file_id=1,
            alternative_rule="equalshares/add1-comparison",
            engine_version=RULE_ENGINE_VERSION,
            data="{}",
            file_mtime=None,
        )
        payload = {
            "ok": True,
            "comparison_details": {"comparison_selected": "greedy"},
            "sensitivity": {
                "winner_jaccard": 0.5,
                "official_winner_churn": 0.25,
                "removed_budget_share": 0.1,
                "added_budget_share": 0.2,
                "alternative_representation_rate": 0.75,
                "representation_rate_change": 0.05,
                "voters_gaining_representation": 3,
                "voters_losing_representation": 1,
                "mean_funded_choices_change": 0.125,
            },
        }

        self.assertTrue(_sync_comparison_summary(cache, payload))
        self.assertEqual(cache.comparison_selected, "greedy")
        self.assertEqual(cache.winner_jaccard, 0.5)
        self.assertEqual(cache.voters_gaining_representation, 3)
        self.assertEqual(cache.mean_funded_choices_change, 0.125)
        self.assertFalse(_sync_comparison_summary(cache, payload))


if __name__ == "__main__":
    unittest.main()
