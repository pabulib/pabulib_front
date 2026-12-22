"""Sum recorded budgets and selected project costs for the library blog post.

Reads META and PROJECTS only. Uses the frozen ECB rate snapshot, removes
experimental budgets and verified alternative representations, and retains
documented adjusted budget ceilings and project cost estimates as recorded.
These are not audited expenditure or net municipal funding totals.
"""

import csv
import hashlib
import json
from collections import Counter, defaultdict
from decimal import Decimal
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
OUTPUT = ROOT / "docs/library-insights-2026-12-22"


def decimal(value):
    value = Decimal(value)
    assert value.is_finite() and value >= 0, value
    return value


def money(value):
    return str(value.quantize(Decimal("0.01")))


def read_file(path, expected_digest):
    meta, projects = {}, []
    with path.open(encoding="utf-8-sig", newline="") as source:
        rows = csv.reader(source, delimiter=";")
        section = None
        for row in rows:
            if not row:
                continue
            if len(row) == 1 and row[0].strip() in {"META", "PROJECTS", "VOTES"}:
                section = row[0].strip()
                if section == "VOTES":
                    break
                headers = [value.strip() for value in next(rows)]
                continue
            item = dict(zip(headers, (value.strip() for value in row)))
            if section == "META":
                meta[item["key"]] = item["value"]
            else:
                projects.append(item)
    digest = hashlib.sha256(path.read_bytes()).hexdigest()
    assert digest == expected_digest, (path, "Source differs from the census manifest; refresh the census first")
    assert len(projects) == int(meta["num_projects"]), path
    assert len({p["project_id"] for p in projects}) == len(projects), path
    return {"file": path.name, "sha256": digest, "meta": meta, "projects": projects}


def project_menu(file, include_id=False):
    return frozenset(
        ((p["project_id"],) if include_id else ()) + (p.get("name", ""), decimal(p["cost"]))
        for p in file["projects"]
    )


def classify(files):
    groups = defaultdict(list)
    exclusions = {}
    for file in files:
        m = file["meta"]
        # Radom has reconstructed vote records, but real budgets and projects.
        reconstructed = "one synthetic row for each project-point entry" in m.get("comment", "")
        if m.get("experimental") == "1" and not reconstructed:
            exclusions[file["file"]] = "experimental budget"
        groups[(m["country"], m["unit"], m["instance"])].append(file)

    for (_, unit, year), group in groups.items():
        if unit == "Stanford Dataset" and len(group) > 1:
            assert len({decimal(f["meta"]["budget"]) for f in group}) == 1
            assert len({f["meta"]["currency"] for f in group}) == 1
            assert len({project_menu(f) for f in group}) == 1
            # These alternate formats have no published outcome labels.
            assert all(not p.get("selected") for f in group for p in f["projects"])
            for file in group[1:]:
                exclusions[file["file"]] = "alternative ballot format for the same budget"
        if unit == "Toulouse" and year == "2022":
            whole = [f for f in group if not f["meta"].get("subunit")]
            parts = [f for f in group if f["meta"].get("subunit")]
            assert len(whole) == 1 and len(parts) == 20
            assert sum(decimal(f["meta"]["budget"]) for f in parts) == decimal(whole[0]["meta"]["budget"])
            assert set().union(*(project_menu(f, True) for f in parts)) == project_menu(whole[0], True)
            assert sum(len(f["projects"]) for f in parts) == len(whole[0]["projects"])
            assert all(not p.get("selected") for f in group for p in f["projects"])
            for file in parts:
                exclusions[file["file"]] = "district partition already represented in Toulouse 2022 aggregate"
    return exclusions


def aggregate(records, rates):
    grouped = defaultdict(lambda: {"files": 0, "budget": Decimal(0), "outcome_files": 0,
                                   "budget_with_outcomes": Decimal(0), "selected_projects": 0,
                                   "selected_cost": Decimal(0)})
    for record in records:
        group = grouped[record["currency"]]
        group["files"] += 1
        group["budget"] += Decimal(record["budget"])
        group["selected_projects"] += record["selected_projects"]
        group["selected_cost"] += Decimal(record["selected_cost"])
        if record["complete_outcome"]:
            group["outcome_files"] += 1
            group["budget_with_outcomes"] += Decimal(record["budget"])
    totals = {}
    for key in ("files", "outcome_files", "selected_projects"):
        totals[key] = sum(g[key] for g in grouped.values())
    totals["missing_outcome_files"] = totals["files"] - totals["outcome_files"]
    for key in ("budget", "selected_cost", "budget_with_outcomes"):
        totals[key + "_eur"] = money(sum(g[key] / rates[currency] for currency, g in grouped.items()))
    by_currency = {}
    for currency, group in sorted(grouped.items()):
        by_currency[currency] = {k: money(v) if isinstance(v, Decimal) else v for k, v in group.items()}
        for key in ("budget", "selected_cost", "budget_with_outcomes"):
            by_currency[currency][key + "_eur"] = money(group[key] / rates[currency])
    return {"totals": totals, "by_currency": by_currency}


def collect():
    fx = json.loads((OUTPUT / "exchange-rates.json").read_text())
    rates = {currency: decimal(rate) for currency, rate in fx["rates"].items()}
    assert all(rate > 0 for rate in rates.values())
    with (OUTPUT / "manifest.csv").open() as source:
        manifest = {row["filename"]: row["sha256"] for row in csv.DictReader(source)}
    paths = sorted((ROOT / "pb_files").glob("*.pb"))
    assert {p.name for p in paths} == set(manifest), "Library differs from the census snapshot"
    files = [read_file(path, manifest[path.name]) for path in paths]
    exclusions = classify(files)
    records = []
    for file in files:
        m, projects = file["meta"], file["projects"]
        selected = [p for p in projects if p.get("selected") in {"1", "2", "3"}]
        costs = [decimal(p["cost"]) for p in selected]
        assert all(cost != Decimal("999999999") for cost in costs), file["file"]
        records.append({
            "file": file["file"], "sha256": file["sha256"], "currency": m["currency"],
            "budget": money(decimal(m["budget"])),
            "selected_projects": len(selected), "selected_cost": money(sum(costs, Decimal(0))),
            "complete_outcome": all(p.get("selected") in {"0", "1", "2", "3"} for p in projects),
            "exclusion": exclusions.get(file["file"], ""),
        })
    raw = aggregate(records, rates)
    included = aggregate([r for r in records if not r["exclusion"]], rates)
    excluded = aggregate([r for r in records if r["exclusion"]], rates)
    census = json.loads((OUTPUT / "statistics.json").read_text())["all"]["counts"]
    assert raw["totals"]["files"] == census["files"]
    assert raw["totals"]["selected_projects"] == census["selected_projects"]
    assert included["totals"]["selected_projects"] == raw["totals"]["selected_projects"]
    result = {
        "exchange_rates": fx,
        "scope": "Recorded budget ceilings and selected project cost estimates across editions; not audited spending or net municipal funding. Monetary totals retain real Radom budgets despite reconstructed ballots.",
        "excluded_file_counts": dict(Counter(exclusions.values())),
        "raw": raw, "included": included, "excluded": excluded, "files": records,
    }
    (OUTPUT / "finances.json").write_text(json.dumps(result, ensure_ascii=False, indent=2) + "\n")
    print(json.dumps(included, ensure_ascii=False, indent=2))
    print("Exclusions:", result["excluded_file_counts"])


if __name__ == "__main__":
    collect()
