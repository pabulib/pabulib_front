"""Process durable rule-comparison jobs outside the Gunicorn request workers."""

from __future__ import annotations

import argparse
import json
import logging
import os
import time
from datetime import datetime, timedelta
from pathlib import Path

from app.db import Base, engine, ensure_runtime_schema, get_session
from app.models import PBFile, PBRuleComparison, PBRuleComparisonJob
from app.services.rule_comparison_service import (
    RULE_ENGINE_VERSION,
    _compute_rule_comparison,
    _sync_comparison_summary,
)


LOG = logging.getLogger("rule-comparison-worker")


def _claim_next_job(stale_after_seconds: int) -> int | None:
    stale_before = datetime.utcnow() - timedelta(seconds=stale_after_seconds)
    with get_session() as session:
        session.query(PBRuleComparisonJob).filter(
            PBRuleComparisonJob.status == "running",
            PBRuleComparisonJob.started_at < stale_before,
        ).update(
            {
                PBRuleComparisonJob.status: "pending",
                PBRuleComparisonJob.started_at: None,
                PBRuleComparisonJob.last_error: "Worker stopped before completing the job.",
            },
            synchronize_session=False,
        )
        job = (
            session.query(PBRuleComparisonJob)
            .filter(PBRuleComparisonJob.status == "pending")
            .order_by(PBRuleComparisonJob.requested_at.asc())
            .with_for_update()
            .first()
        )
        if job is None:
            return None
        job.status = "running"
        job.started_at = datetime.utcnow()
        job.finished_at = None
        job.attempts += 1
        job.last_error = None
        session.flush()
        return job.id


def _process_job(job_id: int) -> None:
    try:
        # Read the immutable inputs, then release the database connection while
        # the CPU-heavy rule engine runs (potentially for many minutes).
        with get_session() as session:
            job = session.query(PBRuleComparisonJob).filter_by(id=job_id).one()
            pb_file = session.query(PBFile).filter_by(id=job.file_id).one_or_none()
            if (
                pb_file is None
                or not pb_file.is_current
                or pb_file.file_mtime != job.file_mtime
            ):
                raise RuntimeError("The queued file version is no longer current.")
            path = Path(pb_file.path)
            if not path.is_file():
                raise RuntimeError("The queued PB file is missing.")
            file_id = pb_file.id
            filename = pb_file.file_name
            file_mtime = pb_file.file_mtime
            alternative_rule = job.alternative_rule

        LOG.info("Computing %s for %s", alternative_rule, filename)
        result = _compute_rule_comparison(filename, path, alternative_rule)
        if not result.get("ok"):
            raise RuntimeError(result.get("message") or "Comparison is unavailable.")

        with get_session() as session:
            job = session.query(PBRuleComparisonJob).filter_by(id=job_id).one()
            pb_file = session.query(PBFile).filter_by(id=file_id).one_or_none()
            if (
                pb_file is None
                or not pb_file.is_current
                or pb_file.file_mtime != file_mtime
                or job.file_mtime != file_mtime
            ):
                raise RuntimeError("The PB file changed while the comparison was running.")
            existing = (
                session.query(PBRuleComparison)
                .filter_by(file_id=file_id, alternative_rule=alternative_rule)
                .one_or_none()
            )
            if existing is not None:
                session.delete(existing)
                session.flush()
            cache = PBRuleComparison(
                file_id=file_id,
                alternative_rule=alternative_rule,
                engine_version=RULE_ENGINE_VERSION,
                data=json.dumps(result),
                computed_at=datetime.utcnow(),
                file_mtime=file_mtime,
            )
            _sync_comparison_summary(cache, result)
            session.add(cache)
            job.status = "complete"
            job.finished_at = datetime.utcnow()
            job.last_error = None
            LOG.info("Completed job %s", job_id)
    except Exception as exc:
        LOG.exception("Rule-comparison job %s failed", job_id)
        with get_session() as session:
            job = session.query(PBRuleComparisonJob).filter_by(id=job_id).one_or_none()
            if job is not None:
                job.status = "failed"
                job.finished_at = datetime.utcnow()
                job.last_error = str(exc)[:4000]


def run(*, once: bool, poll_seconds: float, stale_after_seconds: int) -> None:
    ensure_runtime_schema()
    Base.metadata.create_all(engine)
    while True:
        job_id = _claim_next_job(stale_after_seconds)
        if job_id is not None:
            _process_job(job_id)
            if once:
                return
            continue
        if once:
            return
        time.sleep(poll_seconds)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--once", action="store_true")
    parser.add_argument(
        "--poll-seconds",
        type=float,
        default=float(os.environ.get("RULE_COMPARISON_POLL_SECONDS", "2")),
    )
    parser.add_argument(
        "--stale-after-seconds",
        type=int,
        default=int(os.environ.get("RULE_COMPARISON_STALE_SECONDS", "21600")),
    )
    args = parser.parse_args()
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s %(message)s",
    )
    run(
        once=args.once,
        poll_seconds=max(0.25, args.poll_seconds),
        stale_after_seconds=max(60, args.stale_after_seconds),
    )


if __name__ == "__main__":
    main()
