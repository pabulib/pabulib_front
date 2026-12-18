"""Precompute and persist Pabustats recorded-outcome metrics.

Usage:
    python -m scripts.pabustats_refresh
    python -m scripts.pabustats_refresh --force
    python -m scripts.pabustats_refresh --limit 25
    python -m scripts.pabustats_refresh --file Poland_Warszawa_2023.pb
"""

from __future__ import annotations

import argparse
from collections import Counter

from sqlalchemy import and_

from app.db import Base, engine, ensure_runtime_schema, get_session
from app.models import PBFile, PBRuleComparison, PabustatsAnalysis
from app.pabustats.service import (
    ANALYSIS_SCHEMA_VERSION,
    get_or_compute_recorded_analysis,
)
from app.services.rule_comparison_service import (
    RULE_CATALOG,
    RULE_ENGINE_VERSION,
    normalize_rule_id,
    recorded_rule_comparison_blocker,
)
from app.services.rule_comparison_queue import (
    ACTIVE_JOB_STATUSES,
    QueueCapacityError,
    enqueue_rule_comparison,
    find_rule_comparison_job,
)


def _arguments() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--force", action="store_true", help="Recompute current caches.")
    parser.add_argument("--limit", type=int, default=None, help="Process at most N files.")
    parser.add_argument("--file", dest="filename", help="Process one exact filename.")
    parser.add_argument("--max-jobs", type=int, default=10,
                        help="Queue at most N new comparisons (default: 10).")
    parser.add_argument("--rules-only", action="store_true",
                        help="Queue alternatives for existing recorded analyses only.")
    parser.add_argument(
        "--rule",
        choices=sorted(RULE_CATALOG),
        help="Compute only one alternative rule instead of the full catalog.",
    )
    parser.add_argument(
        "--recorded-only",
        action="store_true",
        help="Refresh official recorded-outcome metrics without running alternative rules.",
    )
    return parser.parse_args()


def refresh_analyses(
    *,
    force: bool = False,
    limit: int | None = None,
    filename: str | None = None,
    rule: str | None = None,
    include_rules: bool = True,
    verbose: bool = True,
    max_jobs: int = 10,
    rules_only: bool = False,
) -> Counter[str]:
    ensure_runtime_schema()
    Base.metadata.create_all(engine)
    ensure_runtime_schema()

    with get_session() as session:
        query = session.query(PBFile.id, PBFile.file_name).filter(
            PBFile.is_current.is_(True)
        )
        if filename:
            query = query.filter(PBFile.file_name == filename)
        query = query.order_by(PBFile.file_name.asc())
        if limit is not None:
            query = query.limit(max(0, limit))
        files = [] if rules_only else list(query.all())

    counts: Counter[str] = Counter()
    total = len(files)
    for position, (file_id, file_name) in enumerate(files, start=1):
        with get_session() as session:
            file = session.query(PBFile).filter(PBFile.id == file_id).one_or_none()
            if file is None or not file.is_current or file.file_name != file_name:
                counts["skipped"] += 1
                continue
            result = get_or_compute_recorded_analysis(file, session, force=force)
            status = str(result.get("status") or "error")
            counts[status] += 1
        if verbose:
            print(f"[{position}/{total}] {file_name}: {status}", flush=True)

    comparison_counts = queue_missing_comparisons(
        rule=rule, filename=filename, limit=limit, max_jobs=max_jobs, force=force,
    ) if include_rules else Counter()

    summary = ", ".join(f"{key}={value}" for key, value in sorted(counts.items()))
    print(f"Pabustats refresh complete: {summary or 'no files'}")
    comparison_summary = ", ".join(
        f"{key}={value}" for key, value in sorted(comparison_counts.items())
    )
    print(f"Rule sensitivity queue: {comparison_summary or 'no jobs added'}")
    return counts


def queue_missing_comparisons(*, rule=None, filename=None, limit=None,
                              max_jobs=10, force=False) -> Counter[str]:
    """Admit a bounded batch to the same queue used by Preview; never run rules."""
    counts: Counter[str] = Counter()
    with get_session() as session:
        query = session.query(PBFile.id).join(PabustatsAnalysis, and_(
            PabustatsAnalysis.file_id == PBFile.id,
            PabustatsAnalysis.file_name == PBFile.file_name,
            PabustatsAnalysis.file_mtime == PBFile.file_mtime,
            PabustatsAnalysis.schema_version == ANALYSIS_SCHEMA_VERSION,
            PabustatsAnalysis.status == "ready",
        )).filter(PBFile.is_current.is_(True))
        if filename:
            query = query.filter(PBFile.file_name == filename)
        else:
            # Batch coverage starts with nontrivial, smaller elections. A user
            # can still request any eligible file explicitly in Preview.
            query = query.filter(PBFile.num_projects > 1,
                                 PBFile.num_selected_projects < PBFile.num_projects)
        query = query.order_by(PBFile.num_votes.asc(), PBFile.num_projects.asc(), PBFile.file_name.asc())
        if limit is not None:
            query = query.limit(max(0, limit))
        file_ids = [row.id for row in query.all()]

    for file_id in file_ids:
        for rule_id in ([rule] if rule else RULE_CATALOG):
            if counts["queued"] >= max(0, max_jobs):
                return counts
            with get_session() as session:
                file = session.get(PBFile, file_id)
                if file is None or not file.is_current or recorded_rule_comparison_blocker(file.rule_raw):
                    continue
                if normalize_rule_id(file.rule_raw) == rule_id:
                    continue
                cached = session.query(PBRuleComparison.id).filter_by(
                    file_id=file.id, alternative_rule=rule_id,
                    file_mtime=file.file_mtime, engine_version=RULE_ENGINE_VERSION,
                ).first()
                if cached and not force:
                    counts["cached"] += 1
                    continue
                job = find_rule_comparison_job(session=session, file_id=file.id,
                                               alternative_rule=rule_id)
                if job and job.file_mtime == file.file_mtime:
                    if job.status in ACTIVE_JOB_STATUSES or job.status == "failed":
                        counts[job.status] += 1
                        continue
                try:
                    job = enqueue_rule_comparison(session=session, pb_file=file,
                                                  alternative_rule=rule_id)
                except QueueCapacityError as exc:
                    counts["capacity_reached"] += 1
                    print(str(exc), flush=True)
                    # Per-file capacity need not stop admission for other files.
                    if "dataset" in str(exc):
                        break
                    return counts
                if job.status == "pending":
                    counts["queued"] += 1
    return counts


def main() -> None:
    args = _arguments()
    refresh_analyses(
        force=args.force,
        limit=args.limit,
        filename=args.filename,
        rule=args.rule,
        include_rules=not args.recorded_only,
        max_jobs=max(0, args.max_jobs),
        rules_only=args.rules_only,
    )


if __name__ == "__main__":
    main()
