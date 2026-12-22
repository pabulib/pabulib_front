import json
import tempfile
import unittest
from datetime import datetime, timezone
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

from app.services.ballot_statistics_service import get_behavior_statistics
from scripts.blog_library_insights import inspect_file


class BallotStatisticsTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.root = Path(self.temp.name)
        self.cache = self.root / "cache"

    def tearDown(self):
        self.temp.cleanup()

    def make_file(self, name, identifier, votes, experimental=False):
        path = self.root / name
        path.write_text(
            f"META\nkey;value\nunit;Gdańsk\ndistrict;Młyniska\ninstance;2027\nnum_projects;2\nnum_votes;{len(votes)}\n"
            f"vote_type;cumulative\nmax_sum_points;5\nexperimental;{int(experimental)}\n"
            "PROJECTS\nproject_id;cost;selected\n1;100;1\n2;200;0\n"
            "VOTES\nvoter_id;vote;points;age;sex;voting_method\n" + "\n".join(votes) + "\n",
            encoding="utf-8",
        )
        timestamp = datetime.fromtimestamp(path.stat().st_mtime, timezone.utc).replace(tzinfo=None)
        return SimpleNamespace(id=identifier, file_name=name, path=str(path), file_mtime=timestamp, ingested_at=timestamp, num_votes=len(votes))

    def test_seed_verified_and_only_new_versions_scanned(self):
        first = self.make_file("Gdansk.pb", 1, ["1;1;2;15;F;internet", "2;1,2;2,3;30;M;paper"])
        audit = inspect_file(Path(first.path))
        snapshot = self.root / "snapshot.json"
        snapshot.write_text(json.dumps({"files": [audit]}), encoding="utf-8")
        with patch("app.services.ballot_statistics_service.inspect_file", side_effect=AssertionError("seed should be reused")) as scan:
            result = get_behavior_statistics([first], self.cache, snapshot_path=snapshot)
            scan.assert_not_called()
            self.assertEqual(result["behavior_records"], 2)
            self.assertEqual(result["point_caps"][0]["at"], 1)
            self.assertEqual(result["point_caps"][0]["below"], 1)
            self.assertEqual(result["point_caps"][0]["shared_district"], 2)
            self.assertEqual(result["one_project_point_records"], 1)
            self.assertEqual(result["point_totals"][0]["rows"], [{"label": "2", "value": 1}, {"label": "5", "value": 1}])
            same = get_behavior_statistics([first], self.cache)
            scan.assert_not_called()
            self.assertEqual(result, same)

        second = self.make_file("Experimental.pb", 2, ["1;1;5;35;F;paper"], experimental=True)
        with patch("app.services.ballot_statistics_service.inspect_file", wraps=inspect_file) as scan:
            result = get_behavior_statistics([first, second], self.cache)
            scan.assert_called_once_with(Path(second.path))
            self.assertEqual(result["records_total"], 3)
            self.assertEqual(result["behavior_records"], 2)
            self.assertEqual(result["excluded_records"], 1)
            updated = self.make_file("Gdansk.pb", 3, ["1;1;5;15;F;internet", "2;2;5;30;M;paper"])
            result = get_behavior_statistics([updated, second], self.cache, snapshot_path=snapshot)
            self.assertEqual(scan.call_count, 2)
            self.assertEqual(result["point_caps"][0]["at"], 2)
            self.assertEqual(result["point_caps"][0]["below"], 0)
            self.assertEqual(result["one_project_point_records"], 2)
            self.assertEqual(result["outcomes"][0]["at"], 1)

        removed = get_behavior_statistics([second], self.cache)
        self.assertEqual(removed["behavior_records"], 0)
        self.assertEqual(removed["point_caps"], [])

    def test_mismatching_catalog_counts_not_included(self):
        first = self.make_file("Mismatch.pb", 1, ["1;1;5;15;F;internet"])
        first.num_votes = 2
        result = get_behavior_statistics([first], self.cache)
        self.assertEqual(result["files_analyzed"], 0)
        self.assertEqual(result["files_total"], 1)
        self.assertEqual(result["behavior_records"], 0)


if __name__ == "__main__":
    unittest.main()
