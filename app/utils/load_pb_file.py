import csv
from io import StringIO
from pathlib import Path
from typing import Dict, List, Tuple


def parse_pb_lines(lines: List[str]) -> Tuple[Dict, Dict, Dict, bool, bool]:
    """
    Parses PB file lines where columns are divided by semicolon (';').
    Returns meta, projects, votes, votes_in_projects, scores_in_projects.
    """
    meta: Dict = {}
    projects: Dict = {}
    votes: Dict = {}
    section = ""
    header: List[str] = []
    votes_in_projects = False
    scores_in_projects = False

    # Use StringIO to simulate file-like behavior for csv.reader
    # Columns are divided by semicolon (';')
    reader = csv.reader(StringIO("\n".join(lines)), delimiter=";")

    for row in reader:
        if not row:
            continue
        first = str(row[0]).strip().lower() if row else ""
        if first in ["meta", "projects", "votes"]:
            section = first
            try:
                header = next(reader)
            except StopIteration:
                header = []
            if header:
                check_header = str(header[0]).strip().lower()
                # Validate header for each section
                if section == "projects" and check_header != "project_id":
                    raise ValueError(
                        f"First value in PROJECTS section is not 'project_id': {check_header}"
                    )
                if section == "votes" and check_header != "voter_id":
                    raise ValueError(
                        f"First value in VOTES section is not 'voter_id': {check_header}"
                    )
            continue

        if section == "meta":
            if len(row) >= 2:
                meta[row[0]] = row[1].strip()
            continue

        if section == "projects":
            votes_in_projects = True if ("votes" in header) else votes_in_projects
            scores_in_projects = True if ("score" in header) else scores_in_projects
            if not row:
                continue
            pid = row[0]
            projects[pid] = {"project_id": pid}
            for it, key in enumerate(header[1:]):
                if it + 1 < len(row):
                    projects[pid][key.strip()] = row[it + 1].strip()
            continue

        if section == "votes":
            if not row:
                continue
            vid = row[0]
            if votes.get(vid):
                raise RuntimeError(f"Duplicated Voter ID!! {vid}")
            votes[vid] = {"voter_id": vid}
            # Debug: print header and row for inspection
            # print("VOTES header:", header)
            # print("VOTES row:", row)
            for it, key in enumerate(header[1:]):
                if it + 1 < len(row):
                    value = row[it + 1].strip()
                    if key.strip().lower() == "vote":
                        votes[vid][key.strip()] = [v.strip() for v in value.split(",") if v.strip()]
                    else:
                        votes[vid][key.strip()] = value
            # print("Parsed vote:", votes[vid])

    return meta, projects, votes, votes_in_projects, scores_in_projects


def parse_pb_file_preview(
    path: Path, vote_limit: int = 200
) -> Tuple[Dict, Dict, Dict, bool, bool]:
    """Stream the portions needed by the preview page.

    VOTES is the final Pabulib section, so the parser can stop after retaining
    the small number of rows rendered by the page. Full-file validation and
    rule calculations continue to use the complete parser elsewhere.
    """
    meta: Dict = {}
    projects: Dict = {}
    votes: Dict = {}
    section = ""
    header: List[str] = []
    votes_in_projects = False
    scores_in_projects = False
    retained_votes = 0

    with path.open("r", encoding="utf-8", newline="") as source:
        reader = csv.reader(source, delimiter=";")
        for row in reader:
            if not row:
                continue
            first = str(row[0]).strip().lower()
            if first in {"meta", "projects", "votes"}:
                section = first
                try:
                    header = next(reader)
                except StopIteration:
                    header = []
                if header:
                    first_header = str(header[0]).strip().lower()
                    if section == "projects" and first_header != "project_id":
                        raise ValueError(
                            "First value in PROJECTS section is not "
                            f"'project_id': {first_header}"
                        )
                    if section == "votes" and first_header != "voter_id":
                        raise ValueError(
                            "First value in VOTES section is not "
                            f"'voter_id': {first_header}"
                        )
                continue

            if section == "meta":
                if len(row) >= 2:
                    meta[row[0]] = row[1].strip()
                continue

            if section == "projects":
                votes_in_projects = votes_in_projects or "votes" in header
                scores_in_projects = scores_in_projects or "score" in header
                pid = row[0]
                project = {"project_id": pid}
                for index, key in enumerate(header[1:], start=1):
                    if index < len(row):
                        project[key.strip()] = row[index].strip()
                projects[pid] = project
                continue

            if section == "votes":
                if retained_votes >= max(0, vote_limit):
                    break
                voter_id = row[0]
                if voter_id in votes:
                    raise RuntimeError(f"Duplicated Voter ID!! {voter_id}")
                vote = {"voter_id": voter_id}
                for index, key in enumerate(header[1:], start=1):
                    if index >= len(row):
                        continue
                    clean_key = key.strip()
                    value = row[index].strip()
                    vote[clean_key] = (
                        [item.strip() for item in value.split(",") if item.strip()]
                        if clean_key.lower() == "vote"
                        else value
                    )
                votes[voter_id] = vote
                retained_votes += 1

    return meta, projects, votes, votes_in_projects, scores_in_projects
