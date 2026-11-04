import tempfile
import unittest
import unicodedata
from datetime import date
from pathlib import Path

import bibtexparser

from app.services.citation_service import load_citation_groups


class CitationServiceTests(unittest.TestCase):
    def test_sorts_by_first_submission_and_preserves_order_when_dates_tie(self):
        bibliography = """
@misc{shared,
  title={Shared work},
  author={de Keijzer, Bart and Yang, Joshua C. and others},
  year={2026},
  submitted={2025-03-20},
  pabulib_cites={2023, 2020}
}
@misc{early,
  title={Earlier paper only},
  author={Rey, Simon},
  year={2026},
  submitted={2026-02-01},
  pabulib_cites={2020}
}
@misc{undated,
  title={Undated main-paper citation},
  author={Maly, Jan},
  pabulib_cites={2023}
}
@misc{latest,
  title={Z: latest submission},
  year={2026},
  submitted={2026-10-11},
  pabulib_cites={2023}
}
@misc{same_day,
  title={A: same day, later in the bibliography},
  year={2026},
  submitted={2026-10-11},
  pabulib_cites={2023}
}
@misc{older_submission,
  title={A: later journal publication, earlier submission},
  year={2026},
  submitted={2024-04-24},
  pabulib_cites={2023}
}
@misc{month_only,
  title={Month known},
  year={2026},
  date={2026-05},
  pabulib_cites={2023}
}
@misc{year_only_z,
  title={Z: year known},
  year={2023},
  pabulib_cites={2023}
}
@misc{year_only_a,
  title={A: same year, later in the bibliography},
  year={2023},
  pabulib_cites={2023}
}
"""
        with tempfile.TemporaryDirectory() as directory:
            bib_path = Path(directory) / "citations.bib"
            bib_path.write_text(bibliography, encoding="utf-8")
            main, early = load_citation_groups(bib_path)

        self.assertEqual(
            [pub["id"] for pub in main["publications"]],
            ["latest", "same_day", "month_only", "shared", "older_submission",
             "year_only_z", "year_only_a", "undated"],
        )
        self.assertEqual([pub["id"] for pub in early["publications"]], ["early", "shared"])
        self.assertTrue(main["publications"][3]["shared"])
        self.assertFalse(early["publications"][0]["shared"])
        self.assertEqual(main["publications"][3]["authors"], "B. de Keijzer, J. C. Yang, et al.")
        # Scholar's reported totals are independent of the curated list length.
        self.assertEqual((main["reported_count"], early["reported_count"]), (78, 32))

    def test_scholar_snapshot_has_no_duplicate_or_unassigned_entries(self):
        bib_path = Path(__file__).resolve().parents[1] / "docs" / "bib.bib"
        with bib_path.open(encoding="utf-8") as source:
            entries = bibtexparser.load(source).entries
        titles = {
            "".join(
                character for character in unicodedata.normalize("NFKD", entry["title"]).casefold()
                if character.isalnum()
            )
            for entry in entries
        }
        self.assertEqual(len(entries), 100)
        self.assertEqual(len(titles), 100)
        self.assertEqual(len({entry["ID"] for entry in entries}), 100)
        for entry in entries:
            self.assertIn(entry["pabulib_cites"], {"2023", "2020", "2023, 2020"})
            self.assertNotEqual(entry["title"].casefold(), "participatory budgeting: data, tools, and analysis")

        main, early = load_citation_groups(bib_path)
        main_ids = {pub["id"] for pub in main["publications"]}
        early_ids = {pub["id"] for pub in early["publications"]}
        self.assertEqual((len(main_ids), len(early_ids)), (73, 32))
        self.assertEqual(len(main_ids & early_ids), 5)
        self.assertEqual(main_ids | early_ids, {entry["ID"] for entry in entries})
        self.assertEqual(sum(pub["shared"] for pub in early["publications"]), 5)

    def test_snapshot_uses_original_submission_dates_not_publication_or_revision_dates(self):
        main, _ = load_citation_groups()
        publications = {pub["id"]: pub for pub in main["publications"]}
        expected_submissions = {
            "skowron2026robust": "2026-10-11",
            "flanigan2026the": "2026-08-17",
            "skowron2026a": "2026-02-09",
            "kroer2025computing": "2025-03-20",
            "zambrano2025leveraging": "2025-08-07",
            "kananian2024asymptotically": "2024-04-24",
            "faliszewski2024strategic": "2024-07-25",
        }
        for publication_id, submitted in expected_submissions.items():
            self.assertEqual(publications[publication_id]["submitted"], submitted)
        self.assertEqual(
            [pub["id"] for pub in main["publications"][:2]],
            ["skowron2026robust", "flanigan2026the"],
        )
        # HAL's fourth version was deposited in October; the work was already
        # available in March and must not move to the top on a later revision.
        self.assertEqual(publications["grandi2026social"]["date"], "2026-03-03")
        self.assertEqual(
            [pub["id"] for pub in main["publications"] if not pub["year"]],
            ["tangincorporating"],
        )
        self.assertEqual(main["publications"][-1]["id"], "tangincorporating")

        with (Path(__file__).resolve().parents[1] / "docs" / "bib.bib").open(encoding="utf-8") as source:
            entries = bibtexparser.load(source).entries
        for entry in entries:
            if entry.get("submitted"):
                date.fromisoformat(entry["submitted"])
                self.assertTrue(entry["submitted_source"].endswith("v1"))
            if entry.get("date"):
                date.fromisoformat(entry["date"] + ("-01" if len(entry["date"]) == 7 else ""))
                self.assertTrue(entry["date_source"])


if __name__ == "__main__":
    unittest.main()
