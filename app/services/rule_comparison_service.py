"""
Service for computing and caching beta rule comparison data for PB files.
"""

from __future__ import annotations

import json
import math
from datetime import datetime
from pathlib import Path
from typing import Any, Dict, List

from sqlalchemy.orm import Session

from ..models import PBFile, PBRuleComparison
from ..utils.load_pb_file import parse_pb_lines


RULE_ENGINE_VERSION = "pabutools-1.2.3-v3"

COMPARISON_SUMMARY_FIELDS = (
    "winner_jaccard",
    "official_winner_churn",
    "removed_budget_share",
    "added_budget_share",
    "alternative_representation_rate",
    "representation_rate_change",
    "voters_gaining_representation",
    "voters_losing_representation",
    "mean_funded_choices_change",
)

RULE_CATALOG: Dict[str, Dict[str, str]] = {
    "greedy": {
        "label": "Greedy",
        "description": "Projects ordered by approval score, skipping projects that no longer fit.",
        "family": "Greedy",
        "availability": "available",
    },
    "greedy-cost-ratio": {
        "label": "Greedy (score per cost)",
        "description": "Greedy utilitarian welfare using approval score divided by project cost.",
        "family": "Greedy",
    },
    "phragmen": {
        "label": "Sequential Phragmén",
        "description": "Sequential Phragmén for approval ballots.",
        "family": "Phragmén",
    },
    "equalshares": {
        "label": "MES (score utilities)",
        "description": "Method of Equal Shares with one unit of satisfaction per approved project.",
        "family": "MES",
    },
    "equalshares-cost": {
        "label": "MES (cost utilities)",
        "description": "Method of Equal Shares where satisfaction from an approved project equals its cost.",
        "family": "MES",
    },
    "equalshares/add1": {
        "label": "MES + Add1",
        "description": "MES iterated with 1% increases of the virtual budget until the outcome is exhaustive or ceases to fit.",
        "family": "MES",
    },
    "equalshares/greedy": {
        "label": "MES + Greedy completion",
        "description": "MES followed by the standard greedy rule until the outcome is exhaustive.",
        "family": "MES",
    },
    "equalshares/phragmen": {
        "label": "MES + Phragmén completion",
        "description": "MES followed by Sequential Phragmén until the outcome is exhaustive.",
        "family": "MES",
    },
    "equalshares/add1-comparison": {
        "label": "MES + Add1 comparison",
        "description": "MES with Add1, compared with Greedy by voter popularity.",
        "family": "Hybrid",
    },
}

SUPPORTED_ALTERNATIVE_RULES = set(RULE_CATALOG)


def supported_rule_catalog(recorded_rule: str | None = None) -> List[Dict[str, Any]]:
    recorded_rule_id = normalize_rule_id(recorded_rule)
    return [
        {
            "id": rule_id,
            "availability": details.get("availability", "available"),
            "same_as_recorded": rule_id == recorded_rule_id,
            **details,
        }
        for rule_id, details in RULE_CATALOG.items()
    ]


def normalize_rule_id(rule: str | None) -> str | None:
    """Return a catalog id only when META.rule names that exact rule."""

    normalized = str(rule or "").strip().lower()
    return normalized if normalized in RULE_CATALOG else None


def recorded_rule_comparison_blocker(recorded_rule: str | None) -> str | None:
    """Explain why an outcome cannot be presented as a rule comparison."""

    normalized = str(recorded_rule or "").strip().lower()
    if not normalized or normalized in {"unknown", "n/a", "not specified"}:
        return (
            "This file does not identify the rule used for the recorded outcome. "
            "Computing an alternative would not be a reliable rule-to-rule "
            "comparison, so this comparison is unavailable."
        )
    return None


def get_or_compute_rule_comparison(
    file_id: int,
    filename: str,
    file_path: Path,
    file_mtime: datetime,
    session: Session,
    alternative_rule: str = "equalshares/add1-comparison",
    force: bool = False,
    allow_development: bool = False,
    allow_compute: bool = True,
    commit: bool = True,
) -> Dict[str, Any]:
    alternative_rule = str(alternative_rule or "").strip().lower()
    if alternative_rule not in SUPPORTED_ALTERNATIVE_RULES:
        return {
            "ok": False,
            "supported": False,
            "alternative_rule": alternative_rule,
            "message": f"Unsupported comparison rule: {alternative_rule}",
        }

    cached = (
        session.query(PBRuleComparison)
        .filter_by(file_id=file_id, alternative_rule=alternative_rule)
        .first()
    )
    if (
        cached
        and not force
        and cached.file_mtime == file_mtime
        and cached.engine_version == RULE_ENGINE_VERSION
    ):
        cached_payload = json.loads(cached.data)
        if cached_payload.get("filename") == filename:
            if _sync_comparison_summary(cached, cached_payload):
                _persist_comparison_changes(session, commit=commit)
            return cached_payload
        # PBFile ids can be reassigned by a refresh. A cache entry must not
        # follow the numeric id to a different filename.
        session.delete(cached)
        session.flush()
        cached = None

    stable_cached = None
    if not force:
        stable_cached = _find_stable_cached_comparison(
            session=session,
            filename=filename,
            file_mtime=file_mtime,
            alternative_rule=alternative_rule,
            current_file_id=file_id,
        )
    if stable_cached:
        if cached:
            session.delete(cached)
            session.flush()
        stable_payload = json.loads(stable_cached.data)
        stable_cached.file_id = file_id
        _sync_comparison_summary(stable_cached, stable_payload)
        _persist_comparison_changes(session, commit=commit)
        return stable_payload

    if (
        RULE_CATALOG[alternative_rule].get("availability", "available")
        == "development"
        and not allow_development
    ):
        return {
            "ok": False,
            "supported": False,
            "alternative_rule": alternative_rule,
            "developing": True,
            "message": (
                f"{RULE_CATALOG[alternative_rule]['label']} is listed for transparency, "
                "but interactive computation is still in development."
            ),
        }

    if not allow_compute:
        return {
            "ok": False,
            "supported": False,
            "alternative_rule": alternative_rule,
            "cache_pending": True,
            "message": (
                f"{RULE_CATALOG[alternative_rule]['label']} has not been "
                "precomputed for this dataset yet."
            ),
        }

    if cached:
        session.delete(cached)
        session.flush()

    comparison_data = _compute_rule_comparison(filename, file_path, alternative_rule)

    new_cache = PBRuleComparison(
        file_id=file_id,
        alternative_rule=alternative_rule,
        engine_version=RULE_ENGINE_VERSION,
        data=json.dumps(comparison_data),
        computed_at=datetime.utcnow(),
        file_mtime=file_mtime,
    )
    _sync_comparison_summary(new_cache, comparison_data)
    session.add(new_cache)
    _persist_comparison_changes(session, commit=commit)
    return comparison_data


def _persist_comparison_changes(session: Session, *, commit: bool) -> None:
    if commit:
        session.commit()
    else:
        session.flush()


def _sync_comparison_summary(
    cache: PBRuleComparison, payload: Dict[str, Any]
) -> bool:
    """Copy list-page metrics out of the JSON blob into queryable columns."""

    sensitivity = payload.get("sensitivity") or {}
    details = payload.get("comparison_details") or {}
    selected = details.get("comparison_selected")
    if not selected and payload.get("ok"):
        selected = RULE_CATALOG.get(cache.alternative_rule, {}).get(
            "label", cache.alternative_rule
        )

    changed = cache.comparison_selected != selected
    cache.comparison_selected = selected
    for field in COMPARISON_SUMMARY_FIELDS:
        value = sensitivity.get(field)
        if getattr(cache, field) != value:
            setattr(cache, field, value)
            changed = True
    return changed


def _find_stable_cached_comparison(
    *,
    session: Session,
    filename: str,
    file_mtime: datetime,
    alternative_rule: str,
    current_file_id: int,
) -> PBRuleComparison | None:
    """Recover cache entries when a DB refresh gives the same file a new PBFile.id."""

    return (
        session.query(PBRuleComparison)
        .join(PBFile, PBFile.id == PBRuleComparison.file_id)
        .filter(
            PBRuleComparison.file_id != current_file_id,
            PBRuleComparison.alternative_rule == alternative_rule,
            PBRuleComparison.engine_version == RULE_ENGINE_VERSION,
            PBRuleComparison.file_mtime == file_mtime,
            PBFile.file_name == filename,
        )
        .order_by(PBRuleComparison.computed_at.desc())
        .first()
    )


def _compute_rule_comparison(
    filename: str, file_path: Path, alternative_rule: str
) -> Dict[str, Any]:
    with file_path.open("r", encoding="utf-8", newline="") as f:
        lines = [line.rstrip("\n") for line in f]

    meta, projects, votes, _votes_in_projects, _scores_in_projects = parse_pb_lines(lines)

    current_rule = str(meta.get("rule") or "unknown").strip() or "unknown"
    blocker = recorded_rule_comparison_blocker(current_rule)
    if blocker:
        return {
            "ok": False,
            "supported": False,
            "filename": filename,
            "current_rule": current_rule,
            "alternative_rule": alternative_rule,
            "recorded_rule_unknown": True,
            "message": blocker,
        }
    if normalize_rule_id(current_rule) == alternative_rule:
        return {
            "ok": False,
            "supported": False,
            "filename": filename,
            "current_rule": current_rule,
            "alternative_rule": alternative_rule,
            "same_rule": True,
            "message": "Choose a different rule: the recorded outcome already uses this rule.",
        }
    vote_type = str(meta.get("vote_type") or "").strip().lower()
    if vote_type != "approval":
        return {
            "ok": False,
            "supported": False,
            "filename": filename,
            "current_rule": current_rule,
            "alternative_rule": alternative_rule,
            "vote_type": vote_type,
            "message": "Beta rule comparison currently supports approval ballots only.",
        }

    try:
        total_budget = float(str(meta.get("budget") or "").strip().replace(",", "."))
        if not math.isfinite(total_budget) or total_budget <= 0:
            raise ValueError("Budget must be finite and positive.")
    except Exception:
        return {
            "ok": False,
            "supported": False,
            "filename": filename,
            "current_rule": current_rule,
            "alternative_rule": alternative_rule,
            "vote_type": vote_type,
            "message": "This file does not have a usable budget value for rule comparison.",
        }

    current_winners = sorted(
        pid for pid, project in projects.items() if _is_selected(project.get("selected"))
    )
    if not current_winners:
        return {
            "ok": False,
            "supported": False,
            "filename": filename,
            "current_rule": current_rule,
            "alternative_rule": alternative_rule,
            "vote_type": vote_type,
            "message": "This file does not expose selected winners in PROJECTS, so comparison is not available yet.",
        }

    project_costs = _extract_project_costs(projects)
    if not project_costs or len(project_costs) != len(projects):
        return {
            "ok": False,
            "supported": False,
            "filename": filename,
            "current_rule": current_rule,
            "alternative_rule": alternative_rule,
            "vote_type": vote_type,
            "message": "Every project needs a finite, non-negative cost for rule comparison.",
        }

    approvers, voter_ids, voter_approvals = _build_approvers(projects, votes)
    if not voter_ids:
        return {
            "ok": False,
            "supported": False,
            "filename": filename,
            "current_rule": current_rule,
            "alternative_rule": alternative_rule,
            "vote_type": vote_type,
            "message": "No approval votes were found for rule comparison.",
        }

    comparison_details: Dict[str, Any] = {
        "engine": "pabutools",
        "engine_version": RULE_ENGINE_VERSION,
    }
    if alternative_rule == "equalshares/add1-comparison":
        add1_winners = _run_pabutools_rule(file_path, "equalshares/add1")
        greedy_winners = _run_pabutools_rule(file_path, "greedy")
        alternative_winners, comparison_details = _apply_comparison_step(
            voter_approvals=voter_approvals,
            add1_winners=add1_winners,
            greedy_winners=greedy_winners,
        )
        comparison_details.update(
            {"engine": "pabutools", "engine_version": RULE_ENGINE_VERSION}
        )
    else:
        alternative_winners = _run_pabutools_rule(file_path, alternative_rule)

    payload = _build_comparison_payload(
        filename=filename,
        current_rule=current_rule,
        alternative_rule=alternative_rule,
        total_budget=total_budget,
        projects=projects,
        approvers=approvers,
        current_winners=current_winners,
        alternative_winners=alternative_winners,
        comparison_details=comparison_details,
    )
    payload["sensitivity"] = _build_sensitivity_metrics(
        current_winners=current_winners,
        alternative_winners=alternative_winners,
        project_costs=project_costs,
        voter_approvals=voter_approvals,
        total_budget=total_budget,
    )
    return payload


def _build_sensitivity_metrics(
    *,
    current_winners: List[str],
    alternative_winners: List[str],
    project_costs: Dict[str, float],
    voter_approvals: Dict[str, set[str]],
    total_budget: float,
) -> Dict[str, Any]:
    current = set(current_winners)
    alternative = set(alternative_winners)
    union = current | alternative
    current_counts = [len(approvals & current) for approvals in voter_approvals.values()]
    alternative_counts = [
        len(approvals & alternative) for approvals in voter_approvals.values()
    ]
    voters = len(current_counts)
    current_represented = sum(value > 0 for value in current_counts)
    alternative_represented = sum(value > 0 for value in alternative_counts)
    removed_cost = sum(project_costs.get(pid, 0) for pid in current - alternative)
    added_cost = sum(project_costs.get(pid, 0) for pid in alternative - current)

    return {
        "winner_jaccard": len(current & alternative) / len(union) if union else None,
        "official_winner_churn": (
            len(current - alternative) / len(current) if current else None
        ),
        "removed_budget_share": removed_cost / total_budget if total_budget else None,
        "added_budget_share": added_cost / total_budget if total_budget else None,
        "recorded_representation_rate": (
            current_represented / voters if voters else None
        ),
        "alternative_representation_rate": (
            alternative_represented / voters if voters else None
        ),
        "representation_rate_change": (
            (alternative_represented - current_represented) / voters
            if voters
            else None
        ),
        "voters_gaining_representation": sum(
            current == 0 and alternative > 0
            for current, alternative in zip(current_counts, alternative_counts)
        ),
        "voters_losing_representation": sum(
            current > 0 and alternative == 0
            for current, alternative in zip(current_counts, alternative_counts)
        ),
        "mean_funded_choices_change": (
            sum(
                alternative - current
                for current, alternative in zip(
                    current_counts, alternative_counts
                )
            )
            / voters
            if voters
            else None
        ),
    }


def _run_pabutools_rule(file_path: Path, rule_id: str) -> List[str]:
    """Run a catalogued rule through the maintained Pabutools package."""

    from pabutools.election import Cardinality_Sat, Cost_Sat, parse_pabulib
    from pabutools.fractions import frac
    from pabutools.rules import (
        completion_by_rule_combination,
        greedy_utilitarian_welfare,
        method_of_equal_shares,
        sequential_phragmen,
    )

    instance, profile = parse_pabulib(str(file_path))
    common = {"resoluteness": True}

    if rule_id == "greedy":
        # Greedy welfare divides marginal satisfaction by cost. Cost_Sat
        # therefore reproduces the standard Pabulib ordering by approval score.
        outcome = greedy_utilitarian_welfare(
            instance, profile, sat_class=Cost_Sat, **common
        )
    elif rule_id == "greedy-cost-ratio":
        outcome = greedy_utilitarian_welfare(
            instance, profile, sat_class=Cardinality_Sat, **common
        )
    elif rule_id == "phragmen":
        outcome = sequential_phragmen(instance, profile, **common)
    elif rule_id == "equalshares":
        outcome = method_of_equal_shares(
            instance, profile, sat_class=Cardinality_Sat, **common
        )
    elif rule_id == "equalshares-cost":
        outcome = method_of_equal_shares(
            instance, profile, sat_class=Cost_Sat, **common
        )
    elif rule_id == "equalshares/add1":
        voter_budget_step = frac(
            instance.budget_limit, 100 * profile.num_ballots()
        )
        outcome = method_of_equal_shares(
            instance,
            profile,
            sat_class=Cardinality_Sat,
            voter_budget_increment=voter_budget_step,
            **common,
        )
    elif rule_id == "equalshares/greedy":
        outcome = completion_by_rule_combination(
            instance,
            profile,
            [method_of_equal_shares, greedy_utilitarian_welfare],
            [
                {"sat_class": Cardinality_Sat},
                {"sat_class": Cost_Sat},
            ],
            **common,
        )
    elif rule_id == "equalshares/phragmen":
        outcome = completion_by_rule_combination(
            instance,
            profile,
            [method_of_equal_shares, sequential_phragmen],
            [{"sat_class": Cardinality_Sat}, {}],
            **common,
        )
    else:  # pragma: no cover - validated against RULE_CATALOG by the caller
        raise ValueError(f"Unsupported comparison rule: {rule_id}")

    return sorted(str(project.name) for project in outcome)


def _extract_project_costs(projects: Dict[str, Dict[str, Any]]) -> Dict[str, float]:
    costs: Dict[str, float] = {}
    for pid, project in projects.items():
        try:
            raw = str(project.get("cost") or "").strip().replace(",", ".")
            if not raw:
                continue
            cost = float(raw)
            if math.isfinite(cost) and cost >= 0:
                costs[str(pid)] = cost
        except Exception:
            continue
    return costs


def _build_approvers(
    projects: Dict[str, Dict[str, Any]], votes: Dict[str, Dict[str, Any]]
) -> tuple[Dict[str, List[str]], List[str], Dict[str, set[str]]]:
    project_ids = {str(pid) for pid in projects.keys()}
    approvers: Dict[str, List[str]] = {pid: [] for pid in project_ids}
    voter_ids: List[str] = []
    voter_approvals: Dict[str, set[str]] = {}

    for voter_id, vote in votes.items():
        # Every VOTES row counts, including a voter who approved no projects.
        raw_vote = vote.get("vote") or []
        voter_id_str = str(voter_id)
        voter_ids.append(voter_id_str)
        seen_for_voter = set()
        selections = raw_vote if isinstance(raw_vote, list) else str(raw_vote).split(",")
        for pid in selections:
            project_id = str(pid).strip()
            if not project_id or project_id not in project_ids or project_id in seen_for_voter:
                continue
            approvers[project_id].append(voter_id_str)
            seen_for_voter.add(project_id)
        voter_approvals[voter_id_str] = seen_for_voter

    return approvers, voter_ids, voter_approvals


def _apply_comparison_step(
    *,
    voter_approvals: Dict[str, set[str]],
    add1_winners: List[str],
    greedy_winners: List[str],
) -> tuple[List[str], Dict[str, Any]]:
    add1_set = set(add1_winners)
    greedy_set = set(greedy_winners)
    add1_preferred = 0
    greedy_preferred = 0
    ties = 0

    for approvals in voter_approvals.values():
        add1_utility = len(approvals & add1_set)
        greedy_utility = len(approvals & greedy_set)
        if greedy_utility > add1_utility:
            greedy_preferred += 1
        elif add1_utility > greedy_utility:
            add1_preferred += 1
        else:
            ties += 1

    switched_to_greedy = greedy_preferred > add1_preferred
    return (
        greedy_winners if switched_to_greedy else add1_winners,
        {
            "comparison_step": True,
            "comparison_selected": "greedy" if switched_to_greedy else "equalshares/add1",
            "add1_preferred_voters": add1_preferred,
            "greedy_preferred_voters": greedy_preferred,
            "tied_voters": ties,
            "greedy_count": len(greedy_winners),
            "add1_before_comparison_count": len(add1_winners),
            "switched_to_greedy": switched_to_greedy,
        },
    )


def _build_comparison_payload(
    *,
    filename: str,
    current_rule: str,
    alternative_rule: str,
    total_budget: float,
    projects: Dict[str, Dict[str, Any]],
    approvers: Dict[str, List[str]],
    current_winners: List[str],
    alternative_winners: List[str],
    comparison_details: Dict[str, Any],
) -> Dict[str, Any]:
    current_set = set(current_winners)
    alternative_set = set(alternative_winners)
    overlap = sorted(current_set & alternative_set)
    only_current = sorted(current_set - alternative_set)
    only_alternative = sorted(alternative_set - current_set)

    all_difference_ids = sorted(set(only_current) | set(only_alternative))
    difference_rows = [
        {
            "project_id": pid,
            "name": str(projects.get(pid, {}).get("name") or f"Project {pid}"),
            "cost": _safe_project_cost(projects.get(pid, {}).get("cost")),
            "votes": len(approvers.get(pid, [])),
            "selected_current": pid in current_set,
            "selected_alternative": pid in alternative_set,
        }
        for pid in all_difference_ids
    ]
    difference_rows.sort(
        key=lambda row: (
            not row["selected_alternative"],
            -int(row["votes"] or 0),
            int(row["cost"] or 0),
            str(row["project_id"]),
        )
    )

    current_cost = _winner_cost(current_winners, projects)
    alternative_cost = _winner_cost(alternative_winners, projects)

    notes = []
    if current_cost > total_budget + 1e-6:
        notes.append(
            "Recorded winners cost more than the declared budget. The alternative "
            "uses the declared budget, so the two outcomes have different funding limits."
        )

    return {
        "ok": True,
        "supported": True,
        "filename": filename,
        "vote_type": "approval",
        "current_rule": current_rule,
        "alternative_rule": alternative_rule,
        "budget": total_budget,
        "summary": {
            "current_count": len(current_winners),
            "alternative_count": len(alternative_winners),
            "overlap_count": len(overlap),
            "only_current_count": len(only_current),
            "only_alternative_count": len(only_alternative),
            "current_cost": current_cost,
            "alternative_cost": alternative_cost,
            "current_budget_left": max(0, total_budget - current_cost),
            "alternative_budget_left": max(0, total_budget - alternative_cost),
        },
        "winners": {
            "current": current_winners,
            "alternative": alternative_winners,
            "overlap": overlap,
            "only_current": only_current,
            "only_alternative": only_alternative,
        },
        "difference_rows": difference_rows,
        "comparison_details": comparison_details,
        "notes": notes,
    }


def _winner_cost(winner_ids: List[str], projects: Dict[str, Dict[str, Any]]) -> float:
    return math.fsum(
        _safe_project_cost(projects.get(pid, {}).get("cost")) for pid in winner_ids
    )


def _safe_project_cost(value: Any) -> float:
    try:
        cost = float(str(value or "").strip().replace(",", "."))
        return cost if math.isfinite(cost) and cost >= 0 else 0
    except Exception:
        return 0


def _is_selected(value: Any) -> bool:
    text = str(value or "").strip().lower()
    if text in {"true", "yes", "y"}:
        return True
    try:
        return float(text) > 0
    except Exception:
        return False
