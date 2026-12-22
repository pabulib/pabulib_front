"""Render the library insights figures from the audited aggregate JSON."""

import json
import re
from pathlib import Path

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
from matplotlib.patches import FancyBboxPatch
from matplotlib.ticker import PercentFormatter

ROOT = Path(__file__).resolve().parents[1]
DATA = ROOT / "docs/library-insights-2026-12-22/statistics.json"
FINANCES = ROOT / "docs/library-insights-2026-12-22/finances.json"
OUTPUT = ROOT / "app/static/images/blog"
NAVY, MUTED = "#172a40", "#526b88"
BLUE, TEAL, ORANGE = "#246bb0", "#087e78", "#bd6228"
PALE, GRID, GREY = "#edf3f8", "#dfe7ef", "#8c9aaa"

plt.rcParams.update({
    "font.family": "DejaVu Sans", "font.size": 12,
    "text.color": NAVY, "axes.labelcolor": MUTED,
    "xtick.color": MUTED, "ytick.color": MUTED,
    "axes.spines.top": False, "axes.spines.right": False,
    "axes.spines.left": False, "axes.spines.bottom": False,
    "axes.axisbelow": True, "savefig.facecolor": "white",
})


def figure(title, subtitle, height=4.8, width=12.8):
    fig = plt.figure(figsize=(width, height), facecolor="white")
    fig.text(.055, .94, title, size=21, weight="bold", va="top")
    fig.text(.055, .845, subtitle, size=11.5, color=MUTED, va="top")
    return fig


def save(fig, name, note):
    fig.text(.055, .025, note, size=10, color=MUTED, va="bottom")
    fig.savefig(OUTPUT / f"library-{name}.png", dpi=150)
    plt.close(fig)


def percent_axis(ax, horizontal=False):
    axis = ax.xaxis if horizontal else ax.yaxis
    axis.set_major_formatter(PercentFormatter(100, decimals=0))
    ax.grid(axis="x" if horizontal else "y", color=GRID, linewidth=.8)
    ax.tick_params(length=0, pad=8)


def average(ages):
    return sum(int(k) * v for k, v in ages.items()) / sum(ages.values())


def plot_finances():
    data = json.loads(FINANCES.read_text())
    raw = data["raw"]["totals"]
    included = data["included"]["totals"]
    fig = figure("The money behind the ballots",
                 "22 December 2026 snapshot · annual ECB reference rates", 6.5, width=7.6)
    items = [(raw["budget_eur"], f"Recorded budget across all {raw['files']:,} files", BLUE),
             (included["budget_eur"], f"{included['files']:,} pools after budget exclusions", BLUE),
             (included["selected_cost_eur"], f"Recorded cost of {included['selected_projects']:,} selected projects", TEAL)]
    for i, (amount, label, color) in enumerate(items):
        bottom = .61 - .205 * i
        fig.add_artist(FancyBboxPatch((.055, bottom), .89, .175, transform=fig.transFigure,
                                     boxstyle="round,pad=0.008,rounding_size=0.02", fc=PALE, ec="none"))
        fig.text(.085, bottom + .083, f"€{float(amount) / 1e6:,.1f} million", size=28, weight="bold", color=color)
        fig.text(.085, bottom + .033, label, size=12)
    save(fig, "money", "Nominal amounts. Budget exclusions remove experiments and repeated\nrepresentations of a budget. Selected costs are project estimates.")


def plot_census(data):
    c = data["all"]["counts"]
    finances = json.loads(FINANCES.read_text())["raw"]["totals"]
    voting_years = {int(re.search(r"\b(?:19|20)\d{2}\b", f["meta"]["date_begin"]).group()) for f in data["files"]}
    fig = figure("The Pabulib collection in numbers",
                 f"Voting years {min(voting_years)}–{max(voting_years)} · snapshot: 22 December 2026", 4.8, width=7.6)
    items = [(c["rows"], "vote records"), (c["files"], "PB instances"),
             (c["projects"], "project entries"), (finances["selected_code1"], "selected (code 1)")]
    for i, (n, label) in enumerate(items):
        left = .055 + .455 * (i % 2)
        bottom = .51 - .29 * (i // 2)
        fig.add_artist(FancyBboxPatch((left, bottom), .425, .25, transform=fig.transFigure,
                                     boxstyle="round,pad=0.008,rounding_size=0.02", fc=PALE, ec="none"))
        fig.text(left + .025, bottom + .123, f"{n:,}", size=25, weight="bold", color=TEAL if i == 3 else BLUE)
        fig.text(left + .025, bottom + .046, label, size=12)
    special = finances["selected_projects"] - finances["selected_code1"]
    save(fig, "census", f"Vote records can include the same people. {special} further projects carry\nspecial selection codes, giving {finances['selected_projects']:,} marked winners in total.")


def main():
    d = json.loads(DATA.read_text())
    a = d["all"]
    c = a["counts"]
    types = d["by_vote_type"]
    plot_census(d)
    plot_finances()

    ages = {int(k): v for k, v in a["ages"].items()}
    age_n = sum(ages.values())
    groups = [(0, 17), (18, 29), (30, 44), (45, 59), (60, 74), (75, 120)]
    values = [100 * sum(v for k, v in ages.items() if lo <= k <= hi) / age_n for lo, hi in groups]
    fig = figure("The average recorded age is 38.8. The spread is more interesting.",
                 f"{age_n:,} records with usable ages · {100 * age_n / c['behavior_rows']:.1f}% of the behavioural sample")
    ax = fig.add_axes([.08, .19, .87, .52])
    ax.bar(range(6), values, color=[ORANGE, BLUE, TEAL, BLUE, BLUE, BLUE], width=.63)
    ax.set_xticks(range(6), ["Under 18", "18–29", "30–44", "45–59", "60–74", "75+"])
    ax.set_ylim(0, 48)
    percent_axis(ax)
    for i, value in enumerate(values):
        ax.text(i, value + 1.3, f"{value:.1f}%", ha="center", weight="bold", size=13)
    save(fig, "ages", "Polish records only. Numeric ages 0–120; missing ages excluded. People can appear in several years or tiers.")

    units = [(u.replace("Łódzkie Voivodeship", "Łódzkie region").replace("Warszawa", "Warsaw"),
              100 * s["sex"]["F"] / (s["sex"]["F"] + s["sex"]["M"]))
             for u, s in d["by_unit"].items() if s["sex"].get("F")]
    units.sort(key=lambda t: -t[1])
    sex_n = a["sex"]["F"] + a["sex"]["M"]
    fig = figure("A female majority in all 17 places with recorded sex data",
                 f"Female share · {sex_n:,} F/M records · pooled share: {100 * a['sex']['F'] / sex_n:.1f}%", 5.8)
    for col, entries in enumerate([units[:9], units[9:]]):
        ax = fig.add_axes([.185 + col * .46, .16, .29, .57])
        ax.axvspan(50, 65, color=PALE)
        ax.axvline(50, color=GREY, linestyle="--", linewidth=1)
        ax.scatter([v for _, v in entries], range(len(entries)), s=60, color=TEAL, zorder=3)
        for i, (_, value) in enumerate(entries):
            ax.text(value + .65, i, f"{value:.1f}%", va="center", size=10)
        ax.set_yticks(range(len(entries)), [u for u, _ in entries], size=11)
        ax.set_ylim(8.7, -.7)
        ax.set_xlim(47, 67)
        ax.set_xticks([50, 55, 60, 65])
        percent_axis(ax, horizontal=True)
    save(fig, "sex", "16 Polish cities and one region, pooling available years and tiers. These are ballot shares, not population turnout rates.")

    approval = types["approval"]
    lengths = {int(k): v for k, v in approval["lengths"].items()}
    n = approval["counts"]["behavior_rows"]
    values = [100 * lengths.get(i, 0) / n for i in range(1, 16)] + [100 * sum(v for k, v in lengths.items() if k >= 16) / n]
    fig = figure("Approval: one project is the most common answer",
                 f"{n:,} approval records · each selected project gets one approval")
    ax = fig.add_axes([.075, .19, .88, .53])
    ax.bar(range(16), values, color=[TEAL] + [BLUE] * 15, width=.72)
    ax.set_xticks(range(16), [str(i) for i in range(1, 16)] + ["16+"])
    ax.set_xlabel("Projects selected in a record", labelpad=8)
    ax.set_ylim(0, 29)
    percent_axis(ax)
    for i in [0, 1, 2, 4, 9, 14]:
        ax.text(i, values[i] + .7, f"{values[i]:.1f}%", ha="center", size=11, weight="bold")
    save(fig, "approval", "Different menus and voting limits are pooled. The final bar groups every length of 16 or more.")

    point_n = types["cumulative"]["counts"]["positive_point_rows"]
    point_single = types["cumulative"]["counts"]["points_concentrated_on_one"]
    fig = figure(f"Points: {100 * point_single / point_n:.1f}% of records back just one project",
                 f"{point_n:,} cumulative records · share assigning positive points to only one project", 4.9)
    entries = []
    for city, note in [("Częstochowa", "2020, 2024–27 · up to 10 points"),
                       ("Katowice", "2020–26 · up to 3 points"),
                       ("Gdańsk", "2020, 2027 · district portions*"),
                       ("Toulouse", "2019 · 7 total, max. 3 per project")]:
        fs = [f for f in d["files"] if f["meta"].get("unit") == city and f["meta"]["vote_type"] == "cumulative" and not f["exclusions"]]
        total = sum(f["stats"]["counts"]["positive_point_rows"] for f in fs)
        single = sum(f["stats"]["counts"]["points_concentrated_on_one"] for f in fs)
        entries.append((city, note, total, 100 * single / total))
    ax = fig.add_axes([.16, .18, .48, .54])
    ax.barh(range(4), [e[3] for e in entries], color=[TEAL, BLUE, BLUE, BLUE], height=.57)
    ax.set_yticks(range(4), [e[0] for e in entries])
    ax.set_xlim(0, 100)
    ax.set_ylim(3.6, -.6)
    percent_axis(ax, horizontal=True)
    for i, (_, note, total, value) in enumerate(entries):
        ax.text(value + 1, i, f"{value:.1f}%", va="center", size=12, weight="bold")
        ax.text(103, i, f"{total:,} records\n{note}", va="center", size=10, color=MUTED)
    save(fig, "points", "*A Gdańsk ballot may be split across district files. One project in a record does not imply the full allowance was spent.")

    ranks = types["ordinal"]["counts"]
    n = ranks["ranked_outcome_rows"]
    fig = figure("Ranking: your favourite can lose while another choice wins",
                 f"{n:,} ranked records with complete project outcomes · Kraków and Ruda Śląska", 3.9)
    vals = [ranks["top_choice_winner"], ranks["lower_choice_only_winner"], n - ranks["any_winner"]]
    labels = ["First choice wins", "Only a lower choice wins", "None wins"]
    ax = fig.add_axes([.055, .25, .89, .41])
    left = 0
    for value, label, color in zip(vals, labels, [BLUE, TEAL, GREY]):
        pct = value / n * 100
        ax.barh(0, pct, left=left, height=.7, color=color, edgecolor="white", linewidth=3)
        ax.text(left + pct / 2, .07, f"{pct:.1f}%", ha="center", va="center", color="white", size=24, weight="bold")
        ax.text(left + pct / 2, -.15, label, ha="center", va="center", color="white", size=11)
        left += pct
    ax.set_xlim(0, 100)
    ax.set_ylim(-.5, .5)
    ax.axis("off")
    save(fig, "ranking", "Recorded winners, without recounting the election. This does not measure the causal effect of allowing rankings.")

    choose = types["choose-1"]["counts"]
    n, wins = choose["outcome_rows"], choose["any_winner"]
    fig = figure("Single choice: almost half back a project that does not win",
                 f"{n:,} single-choice records with complete project outcomes", 3.9)
    ax = fig.add_axes([.055, .25, .89, .41])
    left = 0
    for value, label, color in [(wins, "Chosen project wins", TEAL), (n - wins, "Chosen project does not win", ORANGE)]:
        pct = value / n * 100
        ax.barh(0, pct, left=left, height=.7, color=color, edgecolor="white", linewidth=3)
        ax.text(left + pct / 2, .07, f"{pct:.1f}%", ha="center", va="center", color="white", size=24, weight="bold")
        ax.text(left + pct / 2, -.15, label, ha="center", va="center", color="white", size=12)
        left += pct
    ax.set_xlim(0, 100)
    ax.set_ylim(-.5, .5)
    ax.axis("off")
    save(fig, "single-choice", "Different cities, budgets and project lists from the ranking sample. A losing choice does not mean a voter benefits from nothing.")

    fig = figure("Paper and online ballots have different age profiles",
                 "Age shares within each voting channel · only records containing both method and usable age")
    ax = fig.add_axes([.075, .19, .88, .53])
    for offset, method, label, color in [(-.18, "internet", "Online", BLUE), (.18, "paper", "Paper", ORANGE)]:
        dist = {int(k): v for k, v in a["ages_" + method].items()}
        n = sum(dist.values())
        vals = [100 * sum(v for k, v in dist.items() if lo <= k <= hi) / n for lo, hi in groups]
        ax.bar([i + offset for i in range(6)], vals, width=.34, color=color,
               label=f"{label}: mean {average(dist):.1f} years (n = {n:,})")
    ax.set_xticks(range(6), ["Under 18", "18–29", "30–44", "45–59", "60–74", "75+"])
    ax.set_ylim(0, 58)
    percent_axis(ax)
    ax.legend(loc="upper right", frameon=False, fontsize=11)
    save(fig, "paper-online", "Pooled Polish records; the mix of cities, years and ballot tiers differs between channels. This is not a causal comparison.")


if __name__ == "__main__":
    main()
