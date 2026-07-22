"""Public routes for the Pabustats analysis workspace."""

import csv
import io

from flask import Blueprint, Response, render_template, request
from sqlalchemy import and_, func, or_

from ..db import get_session
from ..models import PabustatsAnalysis, PBFile
from .service import ANALYSIS_SCHEMA_VERSION


bp = Blueprint("pabustats", __name__, url_prefix="/pabustats")


def _analysis_query(session, search: str, status: str):
    query = (
        session.query(PBFile, PabustatsAnalysis)
        .outerjoin(
            PabustatsAnalysis,
            and_(
                PabustatsAnalysis.file_id == PBFile.id,
                PabustatsAnalysis.file_name == PBFile.file_name,
                PabustatsAnalysis.file_mtime == PBFile.file_mtime,
                PabustatsAnalysis.schema_version == ANALYSIS_SCHEMA_VERSION,
            ),
        )
        .filter(PBFile.is_current.is_(True))
    )
    if search:
        pattern = f"%{search}%"
        query = query.filter(
            or_(
                PBFile.file_name.ilike(pattern),
                PBFile.country.ilike(pattern),
                PBFile.unit.ilike(pattern),
                PBFile.instance.ilike(pattern),
                PBFile.subunit.ilike(pattern),
            )
        )
    if status == "ready":
        query = query.filter(PabustatsAnalysis.status == "ready")
    elif status == "excluded":
        query = query.filter(PabustatsAnalysis.status.in_(["unavailable", "error"]))
    elif status == "pending":
        query = query.filter(PabustatsAnalysis.id.is_(None))
    return query


def _library_snapshot() -> dict[str, int]:
    """Return cheap, metadata-only counts for the Pabustats landing page."""

    with get_session() as session:
        current = session.query(PBFile).filter(PBFile.is_current.is_(True))
        total_files = current.count()
        missing_selected_field = current.filter(
            PBFile.num_selected_projects.is_(None)
        ).count()
        no_recorded_winners = current.filter(
            PBFile.num_selected_projects == 0
        ).count()
        non_approval_files = current.filter(
            or_(PBFile.vote_type.is_(None), func.lower(PBFile.vote_type) != "approval")
        ).count()
        analysed_files = (
            session.query(func.count(PabustatsAnalysis.id))
            .join(
                PBFile,
                and_(
                    PBFile.id == PabustatsAnalysis.file_id,
                    PBFile.file_name == PabustatsAnalysis.file_name,
                    PBFile.file_mtime == PabustatsAnalysis.file_mtime,
                ),
            )
            .filter(
                PBFile.is_current.is_(True),
                PabustatsAnalysis.schema_version == ANALYSIS_SCHEMA_VERSION,
                PabustatsAnalysis.status == "ready",
            )
            .scalar()
            or 0
        )
        aggregate_row = (
            session.query(
                func.sum(PabustatsAnalysis.analysed_voters),
                func.sum(PabustatsAnalysis.represented_voters),
                func.sum(PabustatsAnalysis.unrepresented_voters),
                func.avg(PabustatsAnalysis.budget_utilisation),
                func.avg(PabustatsAnalysis.captured_approval_share),
            )
            .join(
                PBFile,
                and_(
                    PBFile.id == PabustatsAnalysis.file_id,
                    PBFile.file_name == PabustatsAnalysis.file_name,
                    PBFile.file_mtime == PabustatsAnalysis.file_mtime,
                ),
            )
            .filter(
                PBFile.is_current.is_(True),
                PabustatsAnalysis.schema_version == ANALYSIS_SCHEMA_VERSION,
                PabustatsAnalysis.status == "ready",
            )
            .one()
        )
        analysed_voters = int(aggregate_row[0] or 0)
        represented_voters = int(aggregate_row[1] or 0)

    return {
        "total_files": int(total_files),
        "analysed_files": int(analysed_files),
        "missing_selected_field": int(missing_selected_field),
        "no_recorded_winners": int(no_recorded_winners),
        "non_approval_files": int(non_approval_files),
        "analysed_voters": analysed_voters,
        "represented_voters": represented_voters,
        "unrepresented_voters": int(aggregate_row[2] or 0),
        "weighted_representation_rate": (
            represented_voters / analysed_voters if analysed_voters else None
        ),
        "mean_budget_utilisation": (
            float(aggregate_row[3]) if aggregate_row[3] is not None else None
        ),
        "mean_captured_approval_share": (
            float(aggregate_row[4]) if aggregate_row[4] is not None else None
        ),
    }


@bp.get("")
@bp.get("/")
def index():
    with get_session() as session:
        query = _analysis_query(session, "", "ready")
        result_rows = (
            query.order_by(PBFile.quality.desc(), PBFile.file_name.asc())
            .all()
        )
        rows = [_row_payload(file, analysis) for file, analysis in result_rows]
        sensitivity_result_rows = (
            session.query(PBFile, PabustatsAnalysis)
            .join(
                PabustatsAnalysis,
                and_(
                    PabustatsAnalysis.file_id == PBFile.id,
                    PabustatsAnalysis.file_name == PBFile.file_name,
                    PabustatsAnalysis.file_mtime == PBFile.file_mtime,
                    PabustatsAnalysis.schema_version == ANALYSIS_SCHEMA_VERSION,
                ),
            )
            .filter(
                PBFile.is_current.is_(True),
                PabustatsAnalysis.comparison_status == "ready",
            )
            .order_by(
                PabustatsAnalysis.official_winner_churn.desc(),
                PBFile.file_name.asc(),
            )
            .limit(50)
            .all()
        )
        sensitivity_rows = [
            _row_payload(file, analysis)
            for file, analysis in sensitivity_result_rows
        ]

    return render_template(
        "pabustats/index.html",
        snapshot=_library_snapshot(),
        rows=rows,
        total=len(rows),
        sensitivity_rows=sensitivity_rows,
    )


@bp.get("/export.csv")
def export_csv():
    search = str(request.args.get("q") or "").strip()
    status = str(request.args.get("status") or "ready").strip().lower()
    if status not in {"all", "ready", "excluded", "pending"}:
        status = "ready"

    output = io.StringIO(newline="")
    writer = csv.writer(output)
    writer.writerow(
        [
            "filename",
            "country",
            "unit",
            "instance",
            "subunit",
            "vote_type",
            "recorded_rule",
            "votes",
            "projects",
            "selected_projects",
            "analysis_status",
            "unavailability_reason",
            "budget_used_share",
            "represented_voters",
            "unrepresented_voters",
            "representation_rate",
            "mean_funded_choices",
            "median_funded_choices",
            "voters_with_one_funded_choice",
            "voters_with_two_funded_choices",
            "voters_with_three_plus_funded_choices",
            "captured_approval_share",
            "analysis_schema_version",
            "computed_at",
            "comparison_status",
            "comparison_rule",
            "comparison_selected",
            "winner_jaccard",
            "official_winner_churn",
            "removed_budget_share",
            "added_budget_share",
            "alternative_representation_rate",
            "representation_rate_change",
            "voters_gaining_representation",
            "voters_losing_representation",
            "mean_funded_choices_change",
        ]
    )
    with get_session() as session:
        rows = _analysis_query(session, search, status).order_by(PBFile.file_name).all()
        for file, analysis in rows:
            writer.writerow(
                [
                    file.file_name,
                    file.country,
                    file.unit,
                    file.instance,
                    file.subunit,
                    file.vote_type,
                    file.rule_raw,
                    file.num_votes,
                    file.num_projects,
                    file.num_selected_projects,
                    analysis.status if analysis else "pending",
                    analysis.message if analysis else "",
                    analysis.budget_utilisation if analysis else "",
                    analysis.represented_voters if analysis else "",
                    analysis.unrepresented_voters if analysis else "",
                    analysis.representation_rate if analysis else "",
                    analysis.mean_approved_winners if analysis else "",
                    analysis.median_approved_winners if analysis else "",
                    analysis.voters_with_one_funded_choice if analysis else "",
                    analysis.voters_with_two_funded_choices if analysis else "",
                    analysis.voters_with_three_plus_funded_choices if analysis else "",
                    analysis.captured_approval_share if analysis else "",
                    analysis.schema_version if analysis else "",
                    analysis.computed_at.isoformat() if analysis else "",
                    analysis.comparison_status if analysis else "",
                    analysis.comparison_rule if analysis else "",
                    analysis.comparison_selected if analysis else "",
                    analysis.winner_jaccard if analysis else "",
                    analysis.official_winner_churn if analysis else "",
                    analysis.removed_budget_share if analysis else "",
                    analysis.added_budget_share if analysis else "",
                    analysis.alternative_representation_rate if analysis else "",
                    analysis.representation_rate_change if analysis else "",
                    analysis.voters_gaining_representation if analysis else "",
                    analysis.voters_losing_representation if analysis else "",
                    analysis.mean_funded_choices_change if analysis else "",
                ]
            )

    return Response(
        output.getvalue(),
        mimetype="text/csv",
        headers={"Content-Disposition": "attachment; filename=pabustats.csv"},
    )


def _row_payload(file: PBFile, analysis: PabustatsAnalysis | None) -> dict:
    cache_current = bool(
        analysis
        and analysis.file_name == file.file_name
        and analysis.file_mtime == file.file_mtime
        and analysis.schema_version == ANALYSIS_SCHEMA_VERSION
    )
    return {
        "id": file.id,
        "filename": file.file_name,
        "country": file.country or "—",
        "unit": file.unit or "—",
        "instance": file.instance or "—",
        "subunit": file.subunit or "",
        "vote_type": file.vote_type or "—",
        "rule": file.rule_raw or "—",
        "votes": file.num_votes,
        "projects": file.num_projects,
        "selected": file.num_selected_projects,
        "quality": file.quality,
        "analysis": analysis if cache_current else None,
    }
