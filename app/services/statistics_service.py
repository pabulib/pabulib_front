"""Aggregates for the library statistics page, based on current dataset rows."""
from collections import Counter, defaultdict
from decimal import Decimal
import json
from pathlib import Path

import pycountry


_ECB = json.loads(Path(__file__).with_name("ecb_annual_rates.json").read_text())
_ECB_RATES = {
    int(year): {currency: Decimal(rate) for currency, rate in rates.items()}
    for year, rates in _ECB["rates"].items()
}
_ECB_LATEST_YEAR = int(_ECB["through"][:4])


def budget_in_eur(budget, currency, year):
    """Use the mean ECB rate (currency units per EUR) for the voting year."""
    if budget is None or budget < 0:
        return None
    if currency == "EUR":
        return Decimal(budget)
    rate_year = min(year, _ECB_LATEST_YEAR) if year is not None else _ECB_LATEST_YEAR
    rate = _ECB_RATES.get(rate_year, {}).get(currency)
    return Decimal(budget) / rate if rate else None


def _ranked(counts):
    return [
        {"label": label, "value": float(value) if isinstance(value, Decimal) else value}
        for label, value in sorted(counts.items(), key=lambda item: (-item[1], item[0]))
    ]


def _by_year(counts):
    return [
        {"label": str(year), "value": float(value) if isinstance(value, Decimal) else value}
        for year, value in sorted(counts.items())
    ]


def _library_growth(additions):
    if not additions:
        return []
    cumulative = 0
    rows = []
    for month in range(min(additions), max(additions) + 1):
        cumulative += additions[month]
        year, month_index = divmod(month, 12)
        rows.append({"label": f"{year:04d}-{month_index + 1:02d}", "value": cumulative})
    return rows


def _country_flag(country):
    try:
        return pycountry.countries.lookup(country).alpha_2.lower()
    except LookupError:
        return None


def build_statistics(files):
    countries = defaultdict(lambda: {
        "files": 0, "cities": set(), "projects": 0, "votes": 0,
        "budget_eur": Decimal(0), "budget_files": 0,
    })
    cities = Counter()
    files_by_year = Counter()
    votes_by_year = Counter()
    additions = Counter()
    vote_types = Counter()
    rules = Counter()
    features = Counter({"Selected projects": 0, "Categories": 0, "Beneficiaries": 0, "Coordinates": 0})
    budget_by_country = defaultdict(Decimal)
    budget_by_year = defaultdict(Decimal)
    budget_by_currency = defaultdict(Decimal)
    native_budgets = Counter()
    converted_by_currency = Counter()
    missing_rates = Counter()
    scatter = []
    sum_projects = sum_votes = sum_selected = 0
    converted_files = missing_budget = fallback_files = 0
    total_budget = Decimal(0)

    for row in files:
        country = (row.country or "").strip()
        city = (row.unit or "").strip()
        location = ", ".join(filter(None, (city, country)))
        year = row.year
        num_projects = row.num_projects or 0
        num_votes = row.num_votes or 0
        sum_projects += num_projects
        sum_votes += num_votes
        sum_selected += row.num_selected_projects or 0
        if country:
            group = countries[country]
            group["files"] += 1
            group["projects"] += num_projects
            group["votes"] += num_votes
            if city:
                group["cities"].add(city)
        if city:
            cities[location] += num_votes
        if year is not None:
            files_by_year[year] += 1
            votes_by_year[year] += num_votes
        first_seen = row.first_ingested_at or row.ingested_at
        if first_seen:
            additions[first_seen.year * 12 + first_seen.month - 1] += 1
        vote_types[(row.vote_type or "Unknown").strip().lower() or "unknown"] += 1
        rules[(row.rule_raw or "Unknown").strip().lower() or "unknown"] += 1
        features["Selected projects"] += row.num_selected_projects is not None
        features["Categories"] += bool(row.has_category)
        features["Beneficiaries"] += bool(row.has_beneficiaries)
        features["Coordinates"] += bool(row.has_geo)
        if num_projects > 0 and num_votes > 0:
            scatter.append({"x": num_projects, "y": num_votes, "label": row.file_name.removesuffix(".pb").replace("_", " ")})

        currency = (row.currency or "").strip().upper()
        if row.budget is None or row.budget < 0:
            missing_budget += 1
            continue
        native_budgets[currency or "Unknown"] += row.budget
        eur = budget_in_eur(row.budget, currency, year)
        if eur is None:
            missing_rates[currency or "Unknown"] += 1
            continue
        converted_files += 1
        if currency != "EUR" and (year is None or year > _ECB_LATEST_YEAR):
            fallback_files += 1
        total_budget += eur
        budget_by_country[country or "Unknown country"] += eur
        budget_by_currency[currency] += eur
        converted_by_currency[currency] += 1
        if country:
            countries[country]["budget_eur"] += eur
            countries[country]["budget_files"] += 1
        if year is not None:
            budget_by_year[year] += eur

    totals = {
        "total_files": len(files),
        "total_countries": len(countries),
        "total_cities": len(cities),
        "total_projects": sum_projects,
        "total_votes": sum_votes,
        "total_selected_projects": sum_selected,
        "total_budget_eur": float(total_budget),
        "latest_file_update": max((row.ingested_at for row in files if row.ingested_at), default=None),
        "budget_by_currency": dict(native_budgets),
        "converted_files": converted_files,
        "missing_budget_files": missing_budget,
        "missing_rate_files": sum(missing_rates.values()),
        "fallback_rate_files": fallback_files,
        "rate_through": _ECB["through"],
        "rate_year": _ECB_LATEST_YEAR,
    }
    series = {
        "files_per_year": _by_year(files_by_year),
        "votes_per_year": _by_year(votes_by_year),
        "library_growth": _library_growth(additions),
        "budget_per_country_eur": _ranked(budget_by_country),
        "budget_per_year_eur": _by_year(budget_by_year),
        "budget_currency_details": [
            {
                "currency": currency,
                "native": native,
                "eur": float(budget_by_currency[currency]) if currency in budget_by_currency else None,
                "converted_files": converted_by_currency[currency],
                "missing_rate_files": missing_rates[currency],
            }
            for currency, native in sorted(native_budgets.items())
        ],
        "countries_summary": sorted(
            [
                {"label": country, "flag_code": _country_flag(country), **group, "cities": len(group["cities"]), "budget_eur": float(group["budget_eur"]) if group["budget_files"] else None}
                for country, group in countries.items()
            ],
            key=lambda row: (-row["votes"], row["label"]),
        ),
        "vote_types": _ranked(vote_types),
        "rules": _ranked(rules),
        "data_features": _ranked(features),
        "top_cities_by_votes": _ranked(cities)[:15],
        "votes_projects_scatter": scatter,
    }
    return totals, series
