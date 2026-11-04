"""Bibliography grouped by the Pabulib paper each publication cites."""

from datetime import date
from pathlib import Path

import bibtexparser


# Counts checked on the author's Scholar profile; memberships reconciled with
# all six supplied "Cited by" result pages on the same date.
CITATIONS_UPDATED_ON = date(2026, 10, 25)
CITATION_PAPERS = (
    {
        "id": "2023",
        "label": "Main paper · IJCAI 2023",
        "title": "Participatory Budgeting: Data, Tools, and Analysis",
        "authors": "Faliszewski et al.",
        "url": "https://www.ijcai.org/proceedings/2023/0297.pdf",
        "scholar_url": "https://scholar.google.com/scholar?cites=15772015659128782852&hl=en",
        "reported_count": 78,
    },
    {
        "id": "2020",
        "label": "Original description · 2020",
        "title": "Pabulib: A Participatory Budgeting Library",
        "authors": "Stolicki, Szufa and Talmon",
        "url": "https://arxiv.org/abs/2012.06539",
        "scholar_url": "https://scholar.google.com/scholar?cites=16339718283610373799&hl=en",
        "reported_count": 32,
    },
)


def _format_authors(raw_authors):
    authors = []
    for author in raw_authors.replace("\n", " ").split(" and "):
        author = author.strip()
        if not author:
            continue
        if author == "others":
            authors.append("et al.")
            continue
        if "," in author:
            surname, given_names = author.split(",", 1)
        else:
            given_names, _, surname = author.rpartition(" ")
        initials = " ".join(f"{name[0]}." for name in given_names.split())
        authors.append(f"{initials} {surname.strip()}".strip())
    return ", ".join(authors)


def load_citation_groups(bib_path=None):
    """Read one canonical entry per publication, preserving shared citations."""
    bib_path = (
        Path(bib_path) if bib_path is not None
        else Path(__file__).resolve().parents[2] / "docs" / "bib.bib"
    )
    groups = [dict(paper, publications=[]) for paper in CITATION_PAPERS]
    if not bib_path.exists():
        return groups

    with bib_path.open(encoding="utf-8") as source:
        entries = bibtexparser.load(source).entries

    for entry in entries:
        cited_papers = {
            value.strip() for value in entry.get("pabulib_cites", "").split(",")
            if value.strip()
        }
        publication = {
            "id": entry["ID"],
            "title": entry.get("title", ""),
            "authors": _format_authors(entry.get("author", "")),
            "year": entry.get("year", ""),
            "submitted": entry.get("submitted", ""),
            "date": entry.get("date", ""),
            "url": entry.get("url", ""),
            "shared": {"2023", "2020"}.issubset(cited_papers),
        }
        for group in groups:
            if group["id"] in cited_papers:
                group["publications"].append(publication)

    for group in groups:
        # First submission determines chronology, not a later journal issue or
        # revision. For undated records, retain the original bibliography order
        # within the known year instead of introducing alphabetical ordering.
        group["publications"].sort(
            key=lambda publication: (
                publication["submitted"] or publication["date"] or publication["year"]
            ),
            reverse=True,
        )
    return groups
