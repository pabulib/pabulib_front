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
from pathlib import Path

from app.db import Base, engine, ensure_runtime_schema, get_session
from app.models import PBFile
from app.pabustats.service import (
    get_or_compute_recorded_analysis,
    store_rule_sensitivity,
)
from app.services.rule_comparison_service import (
    RULE_CATALOG,
    get_or_compute_rule_comparison,
)


def _arguments() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--force", action="store_true", help="Recompute current caches.")
    parser.add_argument("--limit", type=int, default=None, help="Process at most N files.")
    parser.add_argument("--file", dest="filename", help="Process one exact filename.")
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
        files = list(query.all())

    counts: Counter[str] = Counter()
    comparison_counts: Counter[str] = Counter()
    total = len(files)
    for position, (file_id, filename) in enumerate(files, start=1):
        with get_session() as session:
            file = session.query(PBFile).filter(PBFile.id == file_id).one_or_none()
            if file is None or not file.is_current or file.file_name != filename:
                counts["skipped"] += 1
                continue
            result = get_or_compute_recorded_analysis(file, session, force=force)
            status = str(result.get("status") or "error")
            counts[status] += 1
            if status == "ready" and include_rules:
                rule_ids = [rule] if rule else list(RULE_CATALOG)
                for rule_id in rule_ids:
                    try:
                        comparison = get_or_compute_rule_comparison(
                            file_id=file.id,
                            filename=file.file_name,
                            file_path=Path(file.path),
                            file_mtime=file.file_mtime,
                            session=session,
                            alternative_rule=rule_id,
                            force=force,
                            allow_development=True,
                            commit=False,
                        )
                        comparison_counts[
                            "ready" if comparison.get("ok") else "unavailable"
                        ] += 1
                    except Exception:
                        comparison_counts["error"] += 1
                        continue
                    if rule_id == "equalshares/add1-comparison":
                        store_rule_sensitivity(file, session, comparison)
        if verbose:
            print(f"[{position}/{total}] {filename}: {status}", flush=True)

    summary = ", ".join(f"{key}={value}" for key, value in sorted(counts.items()))
    print(f"Pabustats refresh complete: {summary or 'no files'}")
    comparison_summary = ", ".join(
        f"{key}={value}" for key, value in sorted(comparison_counts.items())
    )
    print(f"Rule sensitivity refresh: {comparison_summary or 'no eligible files'}")
    return counts


def main() -> None:
    args = _arguments()
    refresh_analyses(
        force=args.force,
        limit=args.limit,
        filename=args.filename,
        rule=args.rule,
        include_rules=not args.recorded_only,
    )


if __name__ == "__main__":
    main()
