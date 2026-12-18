"""Process durable rule-comparison jobs outside the Gunicorn request workers."""

from __future__ import annotations

import argparse
import json
import logging
import multiprocessing
import os
import resource
import signal
import tempfile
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


class WorkerShutdown(KeyboardInterrupt):
    pass


def _shutdown_worker(_signal, _frame):
    # Python is PID 1 in this container: install an explicit SIGTERM handler.
    raise WorkerShutdown()


def _compute_job_to_file(
    filename: str, path: str, alternative_rule: str, result_path: str
) -> None:
    """Compute in a disposable child process and persist its small result."""

    try:
        # Keep a single job below the container's limit so an OOM does not
        # kill the supervisor and leave the job stuck as running.
        memory_bytes = max(256, int(os.environ.get(
            "RULE_COMPARISON_JOB_MEMORY_MB", "3072"
        ))) * 1024 * 1024
        resource.setrlimit(resource.RLIMIT_AS, (memory_bytes, memory_bytes))
        result = _compute_rule_comparison(
            filename, Path(path), alternative_rule
        )
        payload = {"result": result}
    except MemoryError:
        payload = {"error": "This comparison is too expensive to compute safely on this server (memory limit)."}
    except Exception as exc:
        payload = {"error": f"{exc.__class__.__name__}: {exc}"}
    Path(result_path).write_text(json.dumps(payload), encoding="utf-8")


def _compute_with_timeout(
    filename: str,
    path: Path,
    alternative_rule: str,
    timeout_seconds: int,
) -> dict:
    if timeout_seconds <= 0:
        raise ValueError("A positive computation timeout is required.")

    fd, result_path = tempfile.mkstemp(prefix="rule-comparison-", suffix=".json")
    os.close(fd)
    process = None
    try:
        context = multiprocessing.get_context("spawn")
        process = context.Process(
            target=_compute_job_to_file,
            args=(filename, str(path), alternative_rule, result_path),
        )
        process.start()
        process.join(timeout_seconds)
        if process.is_alive():
            process.terminate()
            process.join(10)
            if process.is_alive():
                process.kill()
                process.join()
            minutes = max(1, round(timeout_seconds / 60))
            minute_word = "minute" if minutes == 1 else "minutes"
            raise TimeoutError(
                "This comparison is too expensive to compute safely on this "
                f"server (time limit: {minutes} {minute_word})."
            )

        if process.exitcode != 0 or not Path(result_path).stat().st_size:
            raise RuntimeError(
                f"Computation process exited without a result (exit code {process.exitcode})."
            )
        payload = json.loads(Path(result_path).read_text(encoding="utf-8"))
        if payload.get("error"):
            raise RuntimeError(payload["error"])
        if "result" not in payload:
            raise RuntimeError(
                f"Computation process exited without a result (exit code {process.exitcode})."
            )
        return payload["result"]
    finally:
        if process is not None and process.is_alive():
            process.kill()
            process.join()
        Path(result_path).unlink(missing_ok=True)


def _claim_next_job(stale_after_seconds: int) -> int | None:
    stale_before = datetime.utcnow() - timedelta(seconds=stale_after_seconds)
    with get_session() as session:
        session.query(PBRuleComparisonJob).filter(
            PBRuleComparisonJob.status == "pending",
            PBRuleComparisonJob.engine_version != RULE_ENGINE_VERSION,
        ).update({
            PBRuleComparisonJob.status: "failed",
            PBRuleComparisonJob.finished_at: datetime.utcnow(),
            PBRuleComparisonJob.last_error: "This job uses an outdated rule engine. Request a new comparison.",
        }, synchronize_session=False)
        # Repeated process crashes must not create an endless restart loop.
        session.query(PBRuleComparisonJob).filter(
            PBRuleComparisonJob.status == "running",
            PBRuleComparisonJob.started_at < stale_before,
            PBRuleComparisonJob.attempts >= 3,
        ).update({
            PBRuleComparisonJob.status: "failed",
            PBRuleComparisonJob.finished_at: datetime.utcnow(),
            PBRuleComparisonJob.last_error: "This comparison is too expensive to compute safely: the worker stopped repeatedly.",
        }, synchronize_session=False)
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
            .filter(
                PBRuleComparisonJob.status == "pending",
                PBRuleComparisonJob.engine_version == RULE_ENGINE_VERSION,
            )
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


def _process_job(job_id: int, timeout_seconds: int = 900) -> None:
    started_at = None
    try:
        # Read the immutable inputs, then release the database connection while
        # the CPU-heavy rule engine runs (potentially for many minutes).
        with get_session() as session:
            job = session.query(PBRuleComparisonJob).filter_by(id=job_id).one()
            if job.status != "running" or job.engine_version != RULE_ENGINE_VERSION:
                return
            started_at = job.started_at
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
        result = _compute_with_timeout(
            filename, path, alternative_rule, timeout_seconds
        )
        if not result.get("ok"):
            raise RuntimeError(result.get("message") or "Comparison is unavailable.")

        with get_session() as session:
            job = session.query(PBRuleComparisonJob).filter_by(id=job_id).with_for_update().one()
            if job.status != "running" or job.started_at != started_at:
                return  # A newer attempt owns this job now.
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
    except WorkerShutdown:
        with get_session() as session:
            job = session.query(PBRuleComparisonJob).filter_by(id=job_id).with_for_update().one_or_none()
            if job is not None and job.status == "running" and job.started_at == started_at:
                job.status = "pending"
                job.started_at = None
                job.last_error = "Worker stopped; the comparison will resume."
        raise
    except Exception as exc:
        LOG.exception("Rule-comparison job %s failed", job_id)
        with get_session() as session:
            job = session.query(PBRuleComparisonJob).filter_by(id=job_id).with_for_update().one_or_none()
            if job is not None and job.status == "running" and job.started_at == started_at:
                job.status = "failed"
                job.finished_at = datetime.utcnow()
                job.last_error = str(exc)[:4000]


def run(
    *,
    once: bool,
    poll_seconds: float,
    stale_after_seconds: int,
    max_jobs_per_process: int = 0,
    job_timeout_seconds: int = 900,
) -> None:
    ensure_runtime_schema()
    Base.metadata.create_all(engine)
    completed_jobs = 0
    while True:
        job_id = _claim_next_job(max(stale_after_seconds, job_timeout_seconds + 60))
        if job_id is not None:
            _process_job(job_id, timeout_seconds=job_timeout_seconds)
            completed_jobs += 1
            if once or (
                max_jobs_per_process > 0
                and completed_jobs >= max_jobs_per_process
            ):
                LOG.info(
                    "Worker process completed %s job(s); exiting to release memory",
                    completed_jobs,
                )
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
    parser.add_argument(
        "--max-jobs-per-process",
        type=int,
        default=int(os.environ.get("RULE_COMPARISON_MAX_JOBS_PER_PROCESS", "1")),
        help=(
            "Exit after this many completed jobs so the container supervisor "
            "can start a clean process and reclaim memory; 0 disables recycling."
        ),
    )
    parser.add_argument(
        "--job-timeout-seconds",
        type=int,
        default=int(os.environ.get("RULE_COMPARISON_JOB_TIMEOUT_SECONDS", "900")),
        help="Fail and stop one computation after this many seconds (must be positive).",
    )
    args = parser.parse_args()
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s %(message)s",
    )
    signal.signal(signal.SIGTERM, _shutdown_worker)
    try:
        run(
            once=args.once,
            poll_seconds=max(0.25, args.poll_seconds),
            stale_after_seconds=max(60, args.stale_after_seconds),
            max_jobs_per_process=max(0, args.max_jobs_per_process),
            job_timeout_seconds=max(1, args.job_timeout_seconds),
        )
    except WorkerShutdown:
        LOG.info("Worker stopped; active work was returned to the queue")


if __name__ == "__main__":
    main()
