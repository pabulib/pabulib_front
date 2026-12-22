"""Audit all current .pb files for the library-wide insights draft.

Writes aggregate data and a source manifest; never writes individual ballots.
Run with Python 3. Charts are generated separately from the aggregate output.
"""

import argparse
import csv
import hashlib
import json
import math
import re
from collections import Counter, defaultdict
from pathlib import Path


ROOT = Path(__file__).resolve().parents[1]
DEFAULT_OUTPUT = ROOT / "docs/library-insights-2026-12-22"
COUNTER_FIELDS = (
    "counts", "lengths", "ages", "age_nonexact", "sex", "methods",
    "points_totals", "point_caps", "first_winning_rank", "selected_values",
    "ages_internet", "ages_paper",
)


def empty_stats():
    return {name: Counter() for name in COUNTER_FIELDS}


def number(value):
    try:
        value = float(value)
        return value if math.isfinite(value) else None
    except (ValueError, TypeError):
        return None


def inspect_file(path):
    before = path.stat()
    meta = {}
    projects = {}
    project_headers = []
    vote_headers = []
    stats = empty_stats()
    c = stats["counts"]
    issues = Counter()
    excluded = []
    seen_voters = set()
    with path.open(encoding="utf-8-sig", newline="") as source:
        reader = csv.reader(source, delimiter=";")
        section = None
        for row in reader:
            if not row:
                continue
            if len(row) == 1 and row[0].strip().upper() in {"META", "PROJECTS", "VOTES"}:
                section = row[0].strip().upper()
                headers = [value.strip() for value in next(reader)]
                if section == "PROJECTS":
                    project_headers = headers
                if section == "VOTES":
                    vote_headers = headers
                    vote_type = meta["vote_type"].strip().lower()
                    if meta.get("experimental") == "1":
                        excluded.append("experimental")
                    if "one synthetic row for each project-point entry" in meta.get("comment", ""):
                        excluded.append("reconstructed_project_points")
                    max_points = number(meta.get("max_sum_points"))
                    max_length = number(meta.get("max_length"))
                    min_length = number(meta.get("min_length"))
                    winners = {pid for pid, p in projects.items() if number(p.get("selected")) in {1, 2, 3}}
                    complete_outcome = bool(projects) and all(number(p.get("selected")) in {0, 1, 2, 3} for p in projects.values())
                    for project in projects.values():
                        stats["selected_values"][project.get("selected", "missing")] += 1
                    c.update({
                        "files": 1, "projects": len(projects), "selected_projects": len(winners),
                        "known_outcome_projects": sum(number(p.get("selected")) in {0, 1, 2, 3} for p in projects.values()),
                        "complete_outcome_files": int(complete_outcome),
                        "fully_funded_files": int(meta.get("fully_funded") == "1"),
                        "one_project_files": int(len(projects) == 1),
                        "behavior_files": int(not excluded),
                    })
                continue
            values = [value.strip() for value in row]
            if len(values) != len(headers):
                issues[f"{section.lower()}_row_width"] += 1
            item = dict(zip(headers, values))
            if section == "META":
                meta[item["key"]] = item["value"]
                continue
            if section == "PROJECTS":
                pid = item["project_id"]
                assert pid not in projects, (path, "duplicate project")
                projects[pid] = item
                continue

            c["rows"] += 1
            voter_id = item.get("voter_id", "")
            if voter_id in seen_voters:
                issues["duplicate_voter_id"] += 1
            seen_voters.add(voter_id)
            if excluded:
                c["excluded_file_rows"] += 1
                continue
            # These additional rows preserve repeated local indications in the
            # official tally, not additional people or independently cast cards.
            if meta.get("unit") == "Warszawa" and meta.get("instance") == "2027" and voter_id.startswith("999999"):
                c["synthetic_duplicate_rows"] += 1
                continue

            c["behavior_rows"] += 1
            raw_choices = [value.strip() for value in item.get("vote", "").split(",") if value.strip()]
            choices = list(dict.fromkeys(raw_choices))
            if len(choices) != len(raw_choices):
                issues["repeated_project_rows"] += 1
                c["repeated_project_indications"] += len(raw_choices) - len(choices)
            unknown = set(choices) - projects.keys()
            if unknown:
                issues["unknown_project_rows"] += 1
            c["empty_ballots"] += int(not choices)
            stats["lengths"][len(choices)] += 1
            c["choices"] += len(choices)
            c["single_project_ballots"] += int(len(choices) == 1)
            c["one_project_menu_ballots"] += int(len(projects) == 1)
            if len(projects) >= 10:
                c["menus_at_least_ten_ballots"] += 1
                c["all_projects_on_menu_ballots"] += int(len(choices) == len(projects))
            if max_length is not None:
                c["with_length_cap"] += 1
                c["at_length_cap"] += int(len(choices) == max_length)
                c["above_length_cap"] += int(len(choices) > max_length)
            if min_length is not None:
                c["with_declared_min_length"] += 1
                c["at_declared_min_length"] += int(len(choices) == min_length)

            sex = item.get("sex", "").strip().upper()
            stats["sex"][sex or "missing"] += 1
            method = item.get("voting_method", "").strip().lower()
            stats["methods"][method or "missing"] += 1
            age_raw = item.get("age", "").strip()
            age = number(age_raw)
            if age is not None and age.is_integer() and 0 <= age <= 120:
                stats["ages"][int(age)] += 1
                if method in {"internet", "paper"}:
                    stats["ages_" + method][int(age)] += 1
                c["numeric_age_rows"] += 1
                c["age_sum"] += int(age)
            elif age_raw:
                stats["age_nonexact"][age_raw] += 1
                c["nonexact_or_invalid_age_rows"] += 1
            else:
                c["missing_age_rows"] += 1

            if complete_outcome and not unknown:
                c["outcome_rows"] += 1
                winning_choices = set(choices) & winners
                c["any_winner"] += bool(winning_choices)
                c["winning_choices"] += len(winning_choices)
                c["outcome_choices"] += len(choices)
                if vote_type == "ordinal" and choices and len(raw_choices) == len(choices):
                    c["ranked_outcome_rows"] += 1
                    first = next((rank for rank, pid in enumerate(choices, 1) if pid in winners), 0)
                    stats["first_winning_rank"][first] += 1
                    c["top_choice_winner"] += int(first == 1)
                    c["lower_choice_only_winner"] += int(first > 1)

            if vote_type == "cumulative":
                points = [number(value.strip()) for value in item.get("points", "").split(",") if value.strip()]
                if len(points) != len(raw_choices) or any(value is None or value < 0 for value in points):
                    issues["invalid_points_rows"] += 1
                    continue
                total = sum(points)
                stats["points_totals"][str(total)] += 1
                c["point_rows"] += 1
                c["zero_point_rows"] += int(total == 0)
                if total > 0:
                    c["positive_point_rows"] += 1
                    positive_projects = {pid for pid, value in zip(raw_choices, points) if value > 0}
                    c["points_concentrated_on_one"] += int(len(positive_projects) == 1)
                if max_points is not None and max_points > 0:
                    c["point_cap_rows"] += 1
                    stats["point_caps"][str(max_points)] += 1
                    c["under_point_cap"] += int(total < max_points)
                    c["at_point_cap"] += int(total == max_points)
                    c["over_point_cap"] += int(total > max_points)
                    if total < max_points:
                        # A file can contain only the district portion of a
                        # ballot (Gdansk). This is not a voter-level unused sum.
                        c["gap_to_file_point_caps"] += max_points - total
                        c["single_project_under_point_cap"] += int(len(choices) == 1)

    assert c["rows"] == int(meta["num_votes"]), (path, c["rows"], meta.get("num_votes"))
    assert len(projects) == int(meta["num_projects"]), path
    assert c["rows"] == c["behavior_rows"] + c["excluded_file_rows"] + c["synthetic_duplicate_rows"], path
    assert path.stat().st_mtime_ns == before.st_mtime_ns, (path, "changed during analysis")
    digest = hashlib.sha256(path.read_bytes()).hexdigest()
    return {
        "file": path.name, "sha256": digest, "bytes": before.st_size,
        "meta": meta, "project_headers": project_headers, "vote_headers": vote_headers,
        "exclusions": excluded, "issues": dict(issues),
        "stats": {key: dict(value) for key, value in stats.items()},
    }


def merge_files(files):
    result = empty_stats()
    for file in files:
        for key in COUNTER_FIELDS:
            result[key].update(file["stats"][key])
    return {key: dict(value) for key, value in result.items()}


def collect(data_dir, output_dir):
    paths = sorted(data_dir.glob("*.pb"))
    files = []
    identities = set()
    output_dir.mkdir(parents=True, exist_ok=True)
    for index, path in enumerate(paths, 1):
        file = inspect_file(path)
        identity = tuple(file["meta"].get(key, "").strip().casefold() for key in ("country", "unit", "instance", "subunit"))
        assert identity not in identities, (path, "duplicate instance")
        identities.add(identity)
        files.append(file)
        if index % 200 == 0:
            print(f"Read {index}/{len(paths)} files", flush=True)
    data = {"all": merge_files(files), "files": files}
    for field in ("vote_type", "country", "unit"):
        groups = defaultdict(list)
        for file in files:
            groups[file["meta"].get(field, "")].append(file)
        data["by_" + field] = {key: merge_files(value) for key, value in groups.items()}
    (output_dir / "statistics.json").write_text(json.dumps(data, ensure_ascii=False, indent=2) + "\n")
    with (output_dir / "manifest.csv").open("w", newline="") as target:
        writer = csv.writer(target)
        writer.writerow(("filename", "sha256", "bytes", "vote_records", "projects", "selected_projects", "behavior_records", "exclusions"))
        for file in files:
            c = file["stats"]["counts"]
            writer.writerow((file["file"], file["sha256"], file["bytes"], c["rows"], c["projects"], c["selected_projects"], c.get("behavior_rows", 0), ";".join(file["exclusions"])))
    print(json.dumps(data["all"]["counts"], ensure_ascii=False), flush=True)
    print(f"Statistics and source manifest saved in {output_dir}", flush=True)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--data-dir", type=Path, default=ROOT / "pb_files")
    parser.add_argument("--output-dir", type=Path, default=DEFAULT_OUTPUT)
    args = parser.parse_args()
    collect(args.data_dir, args.output_dir)
