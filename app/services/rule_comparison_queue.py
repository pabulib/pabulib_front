"""Database-backed queue for rule comparisons that are too slow for HTTP."""

from __future__ import annotations

from datetime import datetime
from typing import Any, Dict

from sqlalchemy.orm import Session

from ..models import PBFile, PBRuleComparisonJob
from .rule_comparison_service import RULE_ENGINE_VERSION


ACTIVE_JOB_STATUSES = {"pending", "running"}


def enqueue_rule_comparison(
    *, session: Session, pb_file: PBFile, alternative_rule: str
) -> PBRuleComparisonJob:
    """Create a job or reset its durable queue entry for the current file version."""

    # Serialize first-time inserts for the same file across Gunicorn workers;
    # otherwise two simultaneous POSTs could race on the unique constraint.
    session.query(PBFile.id).filter(PBFile.id == pb_file.id).with_for_update().one()
    job = (
        session.query(PBRuleComparisonJob)
        .filter_by(
            file_id=pb_file.id,
            alternative_rule=alternative_rule,
            engine_version=RULE_ENGINE_VERSION,
        )
        .one_or_none()
    )
    now = datetime.utcnow()
    if job is None:
        job = PBRuleComparisonJob(
            file_id=pb_file.id,
            alternative_rule=alternative_rule,
            engine_version=RULE_ENGINE_VERSION,
            file_mtime=pb_file.file_mtime,
            status="pending",
            requested_at=now,
        )
        session.add(job)
        session.flush()
        return job

    file_changed = job.file_mtime != pb_file.file_mtime
    if file_changed or job.status in {"failed", "complete"}:
        job.file_mtime = pb_file.file_mtime
        job.status = "pending"
        job.last_error = None
        job.requested_at = now
        job.started_at = None
        job.finished_at = None
        if file_changed:
            job.attempts = 0
    return job


def find_rule_comparison_job(
    *, session: Session, file_id: int, alternative_rule: str
) -> PBRuleComparisonJob | None:
    return (
        session.query(PBRuleComparisonJob)
        .filter_by(
            file_id=file_id,
            alternative_rule=alternative_rule,
            engine_version=RULE_ENGINE_VERSION,
        )
        .one_or_none()
    )


def job_payload(job: PBRuleComparisonJob) -> Dict[str, Any]:
    messages = {
        "pending": "Comparison queued. Waiting for the computation worker.",
        "running": "Comparison is being computed. This page will update automatically.",
        "failed": "The background comparison failed. You can retry it.",
        "complete": "Comparison finished. Loading the cached result.",
    }
    return {
        "ok": False,
        "supported": False,
        "cache_pending": job.status in ACTIVE_JOB_STATUSES,
        "job_status": job.status,
        "alternative_rule": job.alternative_rule,
        "message": messages.get(job.status, "Comparison is not available yet."),
    }
