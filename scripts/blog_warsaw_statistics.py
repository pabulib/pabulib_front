"""Reproduce the Warsaw voting-data post from local public .pb files.

Run with Python 3; use --charts to regenerate the updated figures (matplotlib).
Only aggregate statistics are written to the output JSON.
"""

import argparse
import csv
import json
from collections import Counter, defaultdict
from pathlib import Path


ROOT = Path(__file__).resolve().parents[1]


def read_pb(path):
    sections = {}
    with path.open(encoding="utf-8-sig", newline="") as source:
        reader = csv.reader(source, delimiter=";")
        for row in reader:
            if not row:
                continue
            if len(row) == 1 and row[0] in {"META", "PROJECTS", "VOTES"}:
                section = row[0]
                sections[section] = []
                header = [value.strip() for value in next(reader)]
            else:
                sections[section].append(dict(zip(header, (value.strip() for value in row))))
    meta = {row["key"]: row["value"] for row in sections["META"]}
    projects = {row["project_id"]: row for row in sections["PROJECTS"]}
    votes = sections["VOTES"]
    assert len(projects) == int(meta["num_projects"]), path
    assert len(votes) == int(meta["num_votes"]), path
    assert len({vote["voter_id"] for vote in votes}) == len(votes), path
    for vote in votes:
        vote["choices"] = set(filter(None, vote["vote"].split(",")))
        assert vote["choices"] <= projects.keys(), path
    return meta, projects, votes


def ballot_stats(meta, projects, votes):
    histogram = Counter(len(vote["choices"]) for vote in votes)
    result = {
        "ballots": len(votes),
        "projects": len(projects),
        "min_length": meta.get("min_length"),
        "max_length": meta.get("max_length"),
        "max_sum_points": meta.get("max_sum_points"),
        "lengths": dict(sorted(histogram.items())),
        "mean_length": sum(length * count for length, count in histogram.items()) / len(votes),
        "single_project_all_points": sum(
            len(vote["choices"]) == 1
            and vote.get("points") == meta.get("max_sum_points")
            for vote in votes
        ) if meta.get("max_sum_points") else None,
    }
    if meta.get("vote_type") == "cumulative":
        limit = int(meta["max_sum_points"])
        totals = Counter()
        under_limit_by_length = Counter()
        for vote in votes:
            points = [int(value) for value in vote["points"].split(",")]
            assert len(points) == len(vote["choices"])
            total = sum(points)
            assert 0 < total <= limit
            totals[total] += 1
            if total < limit:
                under_limit_by_length[len(vote["choices"])] += 1
        result["points_usage"] = {
            "total_points_distribution": dict(sorted(totals.items())),
            "ballots_below_limit": sum(under_limit_by_length.values()),
            "below_limit_by_ballot_length": dict(sorted(under_limit_by_length.items())),
            "unallocated_points": sum((limit - total) * count for total, count in totals.items()),
        }
    return result


def warsaw_stats(data_dir, year):
    levels = defaultdict(Counter)
    people = {}
    citywide = None
    skipped = 0
    paths = sorted(data_dir.glob(f"Poland_Warszawa_{year}*.pb"))
    assert paths, year
    for path in paths:
        meta, projects, votes = read_pb(path)
        if "subunit" not in meta:
            level = "Citywide"
        elif meta["description"].startswith("Local"):
            level = "Local"
        else:
            level = "District"
        winners = {pid for pid, project in projects.items() if project.get("selected") == "1"}
        totals = levels[level]
        totals["files"] += 1
        totals["budget"] += float(meta["budget"])
        totals["projects"] += len(projects)
        totals["winners"] += len(winners)
        totals["project_approvals"] += sum(int(project.get("votes", 0)) for project in projects.values())
        normal_votes = {vote["voter_id"]: vote for vote in votes if not vote["voter_id"].startswith("999999")}
        retained = []
        zero_by_length = Counter()
        for vote in votes:
            voter_id = vote["voter_id"]
            if year == 2027 and voter_id.startswith("999999"):
                # The six-digit prefix and occurrence number mark a synthetic
                # row preserving an officially counted repeated indication.
                original = normal_votes[voter_id[7:]]
                assert vote["choices"] <= original["choices"], path
                assert all(vote.get(key) == original.get(key) for key in ("age", "sex", "voting_method")), path
                skipped += 1
                continue
            if year == 2024 and voter_id.startswith("999999"):
                voter_id = voter_id[6:]
            retained.append(vote)
            represented = bool(vote["choices"] & winners)
            totals["ballots"] += 1
            totals["approvals"] += len(vote["choices"])
            totals["winning_approvals"] += len(vote["choices"] & winners)
            totals["represented"] += represented
            totals["paper_ballots"] += vote.get("voting_method") == "paper"
            if not represented:
                zero_by_length[len(vote["choices"])] += 1
            person = people.setdefault(voter_id, {
                "levels": set(), "approvals": 0, "represented": False,
                "sex": vote.get("sex"), "age": vote.get("age"),
                "method": vote.get("voting_method"),
            })
            person["levels"].add(level)
            person["approvals"] += len(vote["choices"])
            person["represented"] |= represented
        if level == "Citywide":
            citywide = ballot_stats(meta, projects, retained)
            citywide["zero_winners_by_length"] = dict(sorted(zero_by_length.items()))
    result = {
        "files": len(paths),
        "voters": len(people),
        "ballots": sum(level["ballots"] for level in levels.values()),
        "approvals": sum(level["approvals"] for level in levels.values()),
        "budget": sum(level["budget"] for level in levels.values()),
        "synthetic_rows_excluded": skipped,
        "levels_per_person": dict(sorted(Counter(len(person["levels"]) for person in people.values()).items())),
        "all_15_choices": sum(person["approvals"] == 15 for person in people.values()),
        "sex": dict(Counter(person["sex"] for person in people.values())),
        "aged_30_49": sum(30 <= int(person["age"]) <= 49 for person in people.values() if person["age"] and person["age"].isdigit()),
        "paper_voters": sum(person["method"] == "paper" for person in people.values()),
        "zero_winner_voters": sum(not person["represented"] for person in people.values()),
        "levels": dict(levels),
        "citywide": citywide,
    }
    if year == 2027:
        assert skipped == 60
        assert sum(level["project_approvals"] for level in levels.values()) == result["approvals"] + skipped
    return result


def collect(data_dir):
    other_files = [
        "Poland_Wieliczka_2023_Green_Budget.pb",
        "Poland_Swiecie_2024_.pb", "Poland_Swiecie_2025_.pb", "Poland_Swiecie_2026_.pb",
        "Netherlands_Assen_2024.pb", "Netherlands_Assen_2025.pb",
        "Poland_Czestochowa_2025.pb", "Poland_Katowice_2024.pb", "Poland_Katowice_2026.pb",
    ]
    return {
        "warsaw": {year: warsaw_stats(data_dir, year) for year in range(2020, 2028)},
        "comparisons": {name: ballot_stats(*read_pb(data_dir / name)) for name in other_files},
    }


def draw_charts(stats, output_dir):
    import matplotlib

    matplotlib.use("Agg")
    import matplotlib.pyplot as plt
    from matplotlib.ticker import PercentFormatter

    navy, muted = "#172a40", "#526b88"
    blue, teal, orange = "#246bb0", "#087e78", "#bd6228"
    plt.rcParams.update({
        "font.family": "DejaVu Sans", "font.size": 12,
        "text.color": navy, "axes.labelcolor": muted,
        "xtick.color": muted, "ytick.color": muted,
        "axes.spines.top": False, "axes.spines.right": False,
        "axes.spines.left": False, "axes.spines.bottom": False,
        "axes.axisbelow": True,
    })
    output_dir.mkdir(parents=True, exist_ok=True)
    warsaw = {int(year): value for year, value in stats["warsaw"].items()}

    def frame(fig, title, subtitle, source):
        fig.text(0.055, 0.94, title, fontsize=22, weight="bold", va="top")
        fig.text(0.055, 0.875, subtitle, fontsize=14, color=muted, va="top")
        fig.text(0.055, 0.035, source, fontsize=11, color=muted)

    def save(fig, name):
        fig.savefig(output_dir / name, dpi=120, facecolor="white")
        plt.close(fig)

    fig, axes = plt.subplots(1, 3, figsize=(15, 6))
    fig.subplots_adjust(left=0.075, right=0.97, bottom=0.19, top=0.70, wspace=0.28)
    frame(fig, "Most citywide voters use every available choice",
          "Warsaw 2025–2027 • share of ballots by number of projects selected",
          "Source: Pabulib citywide .pb files • the same horizontal and vertical scales in each panel")
    for ax, year, color in zip(axes, (2025, 2026, 2027), (blue, teal, orange)):
        data = warsaw[year]["citywide"]
        lengths = {int(length): count for length, count in data["lengths"].items()}
        limit = int(data["max_length"])
        x = list(range(1, limit + 1))
        ax.bar(x, [100 * lengths.get(n, 0) / data["ballots"] for n in x], color=color)
        share = 100 * lengths[limit] / data["ballots"]
        ax.text(limit, share + 3, f"{share:.1f}%", ha="center", weight="bold", color=color)
        ax.set(title=f"{year} · maximum {limit}", xlabel="Projects selected", xlim=(0.3, 10.7), ylim=(0, 100))
        ax.set_xticks(range(1, 11))
        ax.set_yticks((0, 25, 50, 75, 100))
        ax.yaxis.set_major_formatter(PercentFormatter())
        ax.grid(axis="y", color="#dce5ef")
    save(fig, "warsaw-pb-ballot-lengths.png")

    comparisons = stats["comparisons"]
    panels = (
        ("Warsaw 2027 · maximum 5", warsaw[2027]["citywide"], blue),
        ("Wieliczka 2023 · no cap", comparisons["Poland_Wieliczka_2023_Green_Budget.pb"], orange),
        ("Assen 2024 · minimum 2", comparisons["Netherlands_Assen_2024.pb"], "#7956a5"),
        ("Świecie 2024 · minimum 3", comparisons["Poland_Swiecie_2024_.pb"], teal),
    )
    fig, axes = plt.subplots(2, 2, figsize=(15, 11))
    fig.subplots_adjust(left=0.075, right=0.97, bottom=0.12, top=0.79, wspace=0.20, hspace=0.48)
    fig.text(0.055, 0.96, "Different limits, different ballot lengths", fontsize=24, weight="bold", va="top")
    fig.text(0.055, 0.91, "Approval voting with a maximum, no cap, or a minimum • share of ballots", fontsize=15, color=muted, va="top")
    for ax, (title, data, color) in zip(axes.flat, panels):
        lengths = {int(length): count for length, count in data["lengths"].items()}
        assert sum(lengths.values()) == data["ballots"]
        bins = [lengths.get(n, 0) for n in range(1, 10)]
        bins.append(sum(count for length, count in lengths.items() if length >= 10))
        assert sum(bins) == data["ballots"]
        values = [100 * count / data["ballots"] for count in bins]
        peak = max(range(10), key=values.__getitem__)
        ax.bar(range(1, 11), values, color=[color if n == peak else "#b8c9da" for n in range(10)])
        ax.text(peak + 1, values[peak] + 2, f"{values[peak]:.1f}%", ha="center", fontsize=16, weight="bold", color=color)
        ax.set_title(f"{title}\n{data['ballots']:,} ballots", fontsize=16, pad=12)
        ax.set(xlabel="Projects selected", xlim=(0.3, 10.7), ylim=(0, 105))
        ax.set_xticks(range(1, 11), labels=[str(n) for n in range(1, 10)] + ["10+"])
        ax.set_yticks((0, 25, 50, 75, 100))
        ax.yaxis.set_major_formatter(PercentFormatter())
        ax.grid(axis="y", color="#dce5ef")
    fig.text(0.055, 0.035, "Source: Pabulib .pb files • all recorded ballots included • 10+ groups every ballot with ten or more choices", fontsize=12, color=muted)
    save(fig, "pb-ballot-lengths-min-max.png")

    data = warsaw[2027]
    names = ("Citywide", "District", "Local")
    measures = (
        ("Projects\nfunded", "winners", "projects", blue),
        ("Approvals of\nwinning projects", "winning_approvals", "approvals", teal),
        ("Ballots with at least\none winner", "represented", "ballots", orange),
    )
    fig, axes = plt.subplots(1, 3, figsize=(15, 8.4))
    fig.subplots_adjust(left=0.12, right=0.96, bottom=0.18, top=0.73, wspace=0.27)
    frame(fig, "How much of the ballot translated into winners?",
          "Warsaw 2027 • three different measures, three different denominators",
          "Source: 75 Warsaw 2027 .pb files • official selected projects • repeated indications excluded")
    for index, (ax, (title, numerator, denominator, color)) in enumerate(zip(axes, measures)):
        values = [100 * data["levels"][name][numerator] / data["levels"][name][denominator] for name in names]
        ax.barh(range(3), values, height=0.43, color=color)
        ax.set_yticks(range(3), labels=names if index == 0 else ["", "", ""])
        ax.invert_yaxis()
        ax.set_xlim(0, 105)
        ax.set_xticks((0, 50, 100))
        ax.xaxis.set_major_formatter(PercentFormatter())
        ax.set_title(title, fontsize=16, weight="bold", pad=25)
        ax.grid(axis="x", color="#dce5ef")
        ax.tick_params(length=0)
        for y, value in enumerate(values):
            ax.text(value - 2, y, f"{value:.1f}%", ha="right", va="center", color="white", weight="bold")
    save(fig, "warsaw-pb-outcome-by-level.png")

    fig, ax = plt.subplots(figsize=(15, 7))
    fig.subplots_adjust(left=0.10, right=0.96, bottom=0.20, top=0.74)
    frame(fig, "Short ballots were more likely to have no winning project",
          "Warsaw 2027 citywide • share with no approved winner, within each ballot length",
          "Source: Pabulib .pb file • an association, not the effect of adding a choice to the same ballot")
    citywide = data["citywide"]
    lengths = {int(n): count for n, count in citywide["lengths"].items()}
    zeros = {int(n): count for n, count in citywide["zero_winners_by_length"].items()}
    x = list(range(1, 6))
    values = [100 * zeros[n] / lengths[n] for n in x]
    ax.bar(x, values, width=0.6, color=blue)
    for n, value in zip(x, values):
        ax.text(n, value + 1.5, f"{value:.1f}%", ha="center", fontsize=14, weight="bold")
    ax.set_xticks(x, labels=[f"{n}\n({lengths[n]:,} ballots)" for n in x])
    ax.set(xlabel="Projects selected", ylim=(0, 65))
    ax.yaxis.set_major_formatter(PercentFormatter())
    ax.grid(axis="y", color="#dce5ef")
    save(fig, "warsaw-pb-zero-winners-by-length.png")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--data-dir", type=Path, default=ROOT / "pb_files")
    parser.add_argument("--stats-output", type=Path, default=ROOT / "docs/blog-warsaw-statistics.json")
    parser.add_argument("--charts", action="store_true", help="Also regenerate the updated charts")
    parser.add_argument("--chart-dir", type=Path, default=ROOT / "app/static/images/blog")
    args = parser.parse_args()
    stats = collect(args.data_dir)
    args.stats_output.write_text(json.dumps(stats, indent=2, ensure_ascii=False) + "\n")
    print(f"Aggregate statistics: {args.stats_output}")
    if args.charts:
        draw_charts(stats, args.chart_dir)
        print(f"Charts: {args.chart_dir}")


if __name__ == "__main__":
    main()
