"""Recorded-outcome metrics used by the first Pabustats release."""

from __future__ import annotations

import json
import math
from datetime import datetime
from pathlib import Path
from statistics import mean, median
from typing import Any

from sqlalchemy import or_
from sqlalchemy.orm import Session

from ..models import PabustatsAnalysis, PBFile
from ..utils.load_pb_file import parse_pb_lines


ANALYSIS_SCHEMA_VERSION = 7


def get_or_compute_recorded_analysis(
    file: PBFile, session: Session, force: bool = False
) -> dict[str, Any]:
    # Prefer the numeric relation when it already exists. During a dataset
    # replacement an older row can also be found by filename, so fetch both
    # candidates and reconcile them before deciding whether to INSERT.
    candidates = (
        session.query(PabustatsAnalysis)
        .filter(
            or_(
                PabustatsAnalysis.file_id == file.id,
                PabustatsAnalysis.file_name == file.file_name,
            )
        )
        .all()
    )
    cached = next(
        (row for row in candidates if row.file_name == file.file_name),
        next((row for row in candidates if row.file_id == file.id), None),
    )
    for obsolete in candidates:
        if obsolete is not cached:
            session.delete(obsolete)
    if cached is not None and cached.file_id == file.id and cached.file_name != file.file_name:
        # PBFile ids may be reassigned during a library refresh. Reuse the row,
        # but never reuse its metrics for the new filename.
        cached.file_name = file.file_name
        cached.schema_version = -1
    if candidates:
        session.flush()
    if (
        cached
        and not force
        and cached.file_name == file.file_name
        and cached.file_mtime == file.file_mtime
        and cached.schema_version == ANALYSIS_SCHEMA_VERSION
    ):
        if cached.file_id != file.id:
            cached.file_id = file.id
            session.flush()
        return json.loads(cached.data)

    payload = _compute_recorded_analysis(file)
    if cached is None:
        cached = PabustatsAnalysis(
            file_id=file.id,
            file_name=file.file_name,
            file_mtime=file.file_mtime,
            schema_version=ANALYSIS_SCHEMA_VERSION,
            status=payload["status"],
            data="{}",
        )
        session.add(cached)

    summary = payload.get("summary") or {}
    cached.file_id = file.id
    cached.file_mtime = file.file_mtime
    cached.file_name = file.file_name
    # Legacy sensitivity columns belonged to the previous recorded analysis.
    # Current alternatives are read from the versioned rule-comparison cache.
    for field in (
        "comparison_status", "comparison_rule", "comparison_selected",
        "winner_jaccard", "official_winner_churn", "removed_budget_share",
        "added_budget_share", "alternative_representation_rate",
        "representation_rate_change", "voters_gaining_representation",
        "voters_losing_representation", "mean_funded_choices_change",
    ):
        setattr(cached, field, None)
    cached.schema_version = ANALYSIS_SCHEMA_VERSION
    cached.status = payload["status"]
    cached.message = str(payload.get("message") or "")[:512] or None
    cached.analysed_voters = summary.get("analysed_voters")
    cached.selected_cost = summary.get("selected_cost")
    cached.budget_utilisation = summary.get("budget_utilisation")
    cached.represented_voters = summary.get("represented_voters")
    cached.unrepresented_voters = summary.get("unrepresented_voters")
    cached.representation_rate = summary.get("representation_rate")
    cached.mean_approved_winners = summary.get("mean_approved_winners")
    cached.median_approved_winners = summary.get("median_approved_winners")
    cached.captured_approval_share = summary.get("captured_approval_share")
    distribution = summary.get("approved_winners_distribution") or {}
    cached.voters_with_one_funded_choice = distribution.get("1")
    cached.voters_with_two_funded_choices = distribution.get("2")
    cached.voters_with_three_plus_funded_choices = distribution.get("3+")
    cached.data = json.dumps(payload, separators=(",", ":"))
    cached.computed_at = datetime.utcnow()
    session.flush()
    return payload


def _compute_recorded_analysis(file: PBFile) -> dict[str, Any]:
    common = {
        "schema_version": ANALYSIS_SCHEMA_VERSION,
        "file_id": file.id,
        "filename": file.file_name,
    }
    vote_type = str(file.vote_type or "").strip().lower()
    if vote_type != "approval":
        return _unavailable(common, "This release supports approval ballots only.")

    path = Path(file.path)
    if not path.exists() or not path.is_file():
        return _unavailable(common, "The source file is not available.", status="error")

    try:
        with path.open("r", encoding="utf-8", newline="") as source:
            lines = [line.rstrip("\n") for line in source]
        meta, projects, votes, _votes_in_projects, _scores_in_projects = parse_pb_lines(lines)
    except Exception as exc:
        return _unavailable(common, f"The file could not be parsed: {exc}", status="error")

    budget = _positive_number(meta.get("budget"))
    if budget is None:
        return _unavailable(common, "A positive budget is required.")

    selected_ids = {
        str(project_id)
        for project_id, project in projects.items()
        if _is_selected(project.get("selected"))
    }
    if not selected_ids:
        return _unavailable(common, "No recorded selected projects were found.")

    project_costs: dict[str, float] = {}
    missing_costs = []
    for project_id in selected_ids:
        cost = _nonnegative_number(projects.get(project_id, {}).get("cost"))
        if cost is None:
            missing_costs.append(project_id)
        else:
            project_costs[project_id] = cost
    if missing_costs:
        return _unavailable(
            common,
            "Every selected project needs a usable non-negative cost.",
        )

    approved_winner_counts: list[int] = []
    total_approvals = 0
    winner_approvals = 0
    for vote in votes.values():
        raw = vote.get("vote") or []
        choices = raw if isinstance(raw, list) else str(raw).split(",")
        approved = {str(choice).strip() for choice in choices if str(choice).strip()}
        approved_winners = len(approved & selected_ids)
        approved_winner_counts.append(approved_winners)
        total_approvals += len(approved)
        winner_approvals += approved_winners

    if not approved_winner_counts:
        return _unavailable(common, "No voter records were found.")

    represented = sum(value > 0 for value in approved_winner_counts)
    analysed_voters = len(approved_winner_counts)
    selected_cost = math.fsum(project_costs.values())
    # Matches the winner set and cost basis used elsewhere (Preview's "Budget
    # used" line, and the Rule sensitivity table's removed/added budget
    # shares): every non-zero `selected` value is an official winner and its
    # full cost counts. Some winners (e.g. `selected=2`) are funded partially
    # or entirely from outside the regular budget envelope (extra reserve
    # funds, the 80% rule, an unrelated top-up), so the recorded `budget`
    # meta field can legitimately be smaller than the total spend. "Budget
    # used" is a share of the available budget, so it is capped at 100%
    # rather than reporting a number above the whole.
    budget_utilisation = min(selected_cost / budget, 1.0)
    distribution: dict[str, int] = {"0": 0, "1": 0, "2": 0, "3+": 0}
    for value in approved_winner_counts:
        key = str(value) if value < 3 else "3+"
        distribution[key] += 1

    return {
        **common,
        "ok": True,
        "status": "ready",
        "methodology": {
            "outcome": "Recorded winners from the PROJECTS selected column.",
            "voter_unit": "One row in the VOTES section.",
            "representation": "A voter approves at least one recorded winner.",
        },
        "summary": {
            "budget": budget,
            "selected_projects": len(selected_ids),
            "selected_cost": selected_cost,
            "budget_utilisation": budget_utilisation,
            "analysed_voters": analysed_voters,
            "represented_voters": represented,
            "unrepresented_voters": analysed_voters - represented,
            "representation_rate": represented / analysed_voters,
            "mean_approved_winners": mean(approved_winner_counts),
            "median_approved_winners": median(approved_winner_counts),
            "captured_approval_share": (
                winner_approvals / total_approvals if total_approvals else None
            ),
            "approved_winners_distribution": distribution,
        },
    }


def store_rule_sensitivity(
    file: PBFile,
    session: Session,
    comparison: dict[str, Any],
) -> dict[str, Any]:
    """Persist official-vs-alternative sensitivity metrics in Pabustats."""

    cache = (
        session.query(PabustatsAnalysis)
        .filter(
            PabustatsAnalysis.file_id == file.id,
            PabustatsAnalysis.file_name == file.file_name,
            PabustatsAnalysis.schema_version == ANALYSIS_SCHEMA_VERSION,
        )
        .one()
    )
    cache.comparison_rule = comparison.get("alternative_rule")
    if not comparison.get("ok"):
        cache.comparison_status = "unavailable"
        cache.comparison_selected = None
        cache.winner_jaccard = None
        cache.official_winner_churn = None
        cache.removed_budget_share = None
        cache.added_budget_share = None
        cache.alternative_representation_rate = None
        cache.representation_rate_change = None
        cache.voters_gaining_representation = None
        cache.voters_losing_representation = None
        cache.mean_funded_choices_change = None
        session.flush()
        return {"status": "unavailable", "message": comparison.get("message")}

    winners = comparison.get("winners") or {}
    official = {str(value) for value in winners.get("current") or []}
    alternative = {str(value) for value in winners.get("alternative") or []}
    union = official | alternative
    overlap = official & alternative
    only_official = official - alternative
    only_alternative = alternative - official
    budget = float(comparison.get("budget") or 0)

    difference_rows = comparison.get("difference_rows") or []
    removed_cost = sum(
        float(row.get("cost") or 0)
        for row in difference_rows
        if row.get("selected_current") and not row.get("selected_alternative")
    )
    added_cost = sum(
        float(row.get("cost") or 0)
        for row in difference_rows
        if row.get("selected_alternative") and not row.get("selected_current")
    )

    voter_metrics = _compare_voter_representation(file, official, alternative)
    details = comparison.get("comparison_details") or {}
    cache.comparison_status = "ready"
    cache.comparison_selected = str(details.get("comparison_selected") or "alternative")
    cache.winner_jaccard = len(overlap) / len(union) if union else None
    cache.official_winner_churn = (
        len(only_official) / len(official) if official else None
    )
    cache.removed_budget_share = removed_cost / budget if budget > 0 else None
    cache.added_budget_share = added_cost / budget if budget > 0 else None
    cache.alternative_representation_rate = voter_metrics["alternative_representation_rate"]
    cache.representation_rate_change = voter_metrics["representation_rate_change"]
    cache.voters_gaining_representation = voter_metrics["voters_gaining_representation"]
    cache.voters_losing_representation = voter_metrics["voters_losing_representation"]
    cache.mean_funded_choices_change = voter_metrics["mean_funded_choices_change"]
    session.flush()
    return {
        "status": "ready",
        "winner_jaccard": cache.winner_jaccard,
        "official_winner_churn": cache.official_winner_churn,
        **voter_metrics,
    }


def _compare_voter_representation(
    file: PBFile, official: set[str], alternative: set[str]
) -> dict[str, Any]:
    with Path(file.path).open("r", encoding="utf-8", newline="") as source:
        lines = [line.rstrip("\n") for line in source]
    _meta, _projects, votes, _vip, _sip = parse_pb_lines(lines)

    alternative_represented = 0
    gained = 0
    lost = 0
    total_delta = 0
    voter_count = 0
    for vote in votes.values():
        raw = vote.get("vote") or []
        choices = raw if isinstance(raw, list) else str(raw).split(",")
        approved = {str(choice).strip() for choice in choices if str(choice).strip()}
        official_count = len(approved & official)
        alternative_count = len(approved & alternative)
        voter_count += 1
        alternative_represented += alternative_count > 0
        gained += official_count == 0 and alternative_count > 0
        lost += official_count > 0 and alternative_count == 0
        total_delta += alternative_count - official_count

    alternative_rate = alternative_represented / voter_count if voter_count else None
    official_rate = None
    if voter_count:
        official_represented = alternative_represented - gained + lost
        official_rate = official_represented / voter_count
    return {
        "alternative_representation_rate": alternative_rate,
        "representation_rate_change": (
            alternative_rate - official_rate
            if alternative_rate is not None and official_rate is not None
            else None
        ),
        "voters_gaining_representation": gained,
        "voters_losing_representation": lost,
        "mean_funded_choices_change": total_delta / voter_count if voter_count else None,
    }


def _unavailable(
    common: dict[str, Any], message: str, status: str = "unavailable"
) -> dict[str, Any]:
    return {**common, "ok": False, "status": status, "message": message}


def _positive_number(value: Any) -> float | None:
    number = _number(value)
    return number if number is not None and number > 0 else None


def _nonnegative_number(value: Any) -> float | None:
    number = _number(value)
    return number if number is not None and number >= 0 else None


def _number(value: Any) -> float | None:
    try:
        text = str(value if value is not None else "").strip().replace(",", ".")
        number = float(text) if text else None
        return number if number is not None and math.isfinite(number) else None
    except (TypeError, ValueError):
        return None


def _is_selected(value: Any) -> bool:
    text = str(value or "").strip().lower()
    if text in {"true", "yes", "y"}:
        return True
    try:
        return float(text) > 0
    except (TypeError, ValueError):
        return False
