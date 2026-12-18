"""Database-backed queue for rule comparisons that are too slow for HTTP."""

from __future__ import annotations

import os
from datetime import datetime
from typing import Any, Dict

from sqlalchemy.orm import Session

from ..models import PBFile, PBRuleComparisonJob
from .rule_comparison_service import RULE_ENGINE_VERSION


ACTIVE_JOB_STATUSES = {"pending", "running"}


class QueueCapacityError(RuntimeError):
    """The bounded queue cannot admit another calculation."""


def queue_capacity_message(*, session: Session, file_id: int) -> str | None:
    """Return a user-facing message when admitting another job is unsafe."""

    try:
        per_file_limit = max(
            1, int(os.environ.get("RULE_COMPARISON_MAX_ACTIVE_PER_FILE", "2"))
        )
        global_limit = max(
            per_file_limit,
            int(os.environ.get("RULE_COMPARISON_MAX_ACTIVE_GLOBAL", "20")),
        )
    except ValueError:
        per_file_limit, global_limit = 2, 20

    # A locking read sees jobs committed by the previous admission even under
    # MySQL's REPEATABLE READ isolation. Call while holding the admission lock.
    active = session.query(PBRuleComparisonJob.file_id).filter(
        PBRuleComparisonJob.status.in_(ACTIVE_JOB_STATUSES)
    ).with_for_update().all()
    if sum(row.file_id == file_id for row in active) >= per_file_limit:
        return (
            "This dataset already has enough rule comparisons queued. "
            "Please wait for one to finish before requesting another."
        )
    if len(active) >= global_limit:
        return (
            "The rule-comparison queue is currently full. "
            "Please try again after the running calculations finish."
        )
    return None


def enqueue_rule_comparison(
    *, session: Session, pb_file: PBFile, alternative_rule: str
) -> PBRuleComparisonJob:
    """Create a job or reset its durable queue entry for the current file version."""

    # All admissions lock the same existing row until the transaction commits.
    # A per-file lock alone cannot enforce the global queue limit across files.
    session.query(PBFile.id).order_by(PBFile.id).limit(1).with_for_update().one()
    job = (
        session.query(PBRuleComparisonJob)
        .filter_by(
            file_id=pb_file.id,
            alternative_rule=alternative_rule,
            engine_version=RULE_ENGINE_VERSION,
        )
        .populate_existing().with_for_update().one_or_none()
    )
    if job is not None and job.file_mtime == pb_file.file_mtime:
        if job.status in ACTIVE_JOB_STATUSES or not job_payload(job)["retryable"]:
            return job
    capacity_message = queue_capacity_message(session=session, file_id=pb_file.id)
    if capacity_message:
        raise QueueCapacityError(capacity_message)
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
    timed_out = bool(
        job.status == "failed"
        and (job.last_error or "").startswith("This comparison is too expensive")
    )
    return {
        "ok": False,
        "supported": False,
        "cache_pending": job.status in ACTIVE_JOB_STATUSES,
        "job_status": job.status,
        "alternative_rule": job.alternative_rule,
        "message": (
            job.last_error
            if timed_out
            else messages.get(job.status, "Comparison is not available yet.")
        ),
        "too_expensive": timed_out,
        "retryable": not timed_out,
    }
