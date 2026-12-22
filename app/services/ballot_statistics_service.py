"""Live, version-aware aggregates of anonymized vote records.

The audited blog collector defines the ballot-level metrics. Cache its compact
per-file summaries on disk so browsing Statistics only scans new or revised files.
"""

import csv
import fcntl
import hashlib
import json
import logging
import os
import tempfile
from collections import Counter, defaultdict
from datetime import timezone
from pathlib import Path

from scripts.blog_library_insights import inspect_file, number

logger = logging.getLogger(__name__)
CACHE_VERSION = 1
CACHE_DIR = Path(__file__).resolve().parents[2] / "cache"
COUNT_FIELDS = (
    "rows", "behavior_rows", "excluded_file_rows", "synthetic_duplicate_rows",
    "positive_point_rows", "points_concentrated_on_one", "point_rows",
    "point_cap_rows", "at_point_cap", "under_point_cap", "over_point_cap",
    "outcome_rows", "any_winner",
)
VOTE_TYPE_LABELS = {"approval": "Approval", "cumulative": "Cumulative", "ordinal": "Ordinal", "choose-1": "Single choice", "scoring": "Scoring"}
AGE_GROUPS = [(0, 17, "Under 18"), (18, 29, "18–29"), (30, 44, "30–44"), (45, 59, "45–59"), (60, 74, "60–74"), (75, 120, "75+")]


def compact_summary(audit):
    stats = audit["stats"]
    meta = audit["meta"]
    vote_type = meta["vote_type"].strip().lower()
    cap = number(meta.get("max_sum_points")) if vote_type == "cumulative" else None
    if cap is not None and cap <= 0:
        cap = None
    return {
        "vote_type": vote_type,
        "point_cap": cap,
        "shared_district_pool": vote_type == "cumulative" and meta.get("unit") == "Gdańsk" and bool(meta.get("district") or meta.get("subunit")),
        "counts": {key: stats["counts"].get(key, 0) for key in COUNT_FIELDS},
        "lengths": stats["lengths"],
        "points": stats["points_totals"],
        "ages": stats["ages"],
        "sex": {value: stats["sex"].get(value, 0) for value in ("F", "M")},
        "methods": {value: stats["methods"].get(value, 0) for value in ("internet", "paper")},
    }


def _rows(items):
    return [{"label": str(label), "value": count} for label, count in items]


def _length_rows(lengths):
    if not lengths:
        return []
    bins = {int(key): value for key, value in lengths.items()}
    first = 0 if bins.get(0) else 1
    rows = _rows((n, bins.get(n, 0)) for n in range(first, min(max(bins), 15) + 1))
    if max(bins) >= 16:
        rows.append({"label": "16+", "value": sum(v for n, v in bins.items() if n >= 16)})
    return rows


def _point_rows(points):
    ordered = sorted((float(key), value) for key, value in points.items())
    if len(ordered) > 20:
        tail = ordered[19:]
        return _rows((f"{n:g}", v) for n, v in ordered[:19]) + [{"label": f"{tail[0][0]:g}+", "value": sum(v for _, v in tail)}]
    return _rows((f"{n:g}", v) for n, v in ordered)


def build_behavior_statistics(summaries, total_files, source_records):
    counts = Counter()
    lengths = defaultdict(Counter)
    point_groups = defaultdict(Counter)
    caps = defaultdict(Counter)
    outcomes = defaultdict(Counter)
    ages, sex, methods = Counter(), Counter(), Counter()
    for summary in summaries:
        c = summary["counts"]
        counts.update(c)
        vote_type = summary["vote_type"]
        lengths[vote_type].update({str(k): v for k, v in summary["lengths"].items()})
        ages.update({int(k): v for k, v in summary["ages"].items()})
        sex.update(summary["sex"])
        methods.update(summary["methods"])
        if c["outcome_rows"]:
            outcomes[vote_type].update({"total": c["outcome_rows"], "support": c["any_winner"]})
        if vote_type == "cumulative" and c["point_rows"]:
            cap = summary["point_cap"]
            point_groups[cap].update(summary["points"])
            if cap is not None and c["point_cap_rows"]:
                caps[cap].update({
                    "total": c["point_cap_rows"], "at": c["at_point_cap"],
                    "below": c["under_point_cap"], "above": c["over_point_cap"],
                    "shared_district": c["point_cap_rows"] if summary["shared_district_pool"] else 0,
                })

    return {
        "files_analyzed": len(summaries),
        "files_total": total_files,
        "records_in_analyzed_files": counts["rows"],
        "records_total": source_records,
        "behavior_records": counts["behavior_rows"],
        "excluded_records": counts["excluded_file_rows"] + counts["synthetic_duplicate_rows"],
        "ballot_lengths": [
            {"label": VOTE_TYPE_LABELS.get(kind, kind), "vote_type": kind, "total": sum(bins.values()), "rows": _length_rows(bins)}
            for kind, bins in sorted(lengths.items(), key=lambda item: (-sum(item[1].values()), item[0])) if bins
        ],
        "point_caps": [
            {"label": f"{cap:g} pts", "cap": cap, **dict(group)} for cap, group in sorted(caps.items())
        ],
        "point_totals": [
            {"label": f"{cap:g} points max" if cap is not None else "No recorded limit", "cap": cap, "total": sum(bins.values()), "rows": _point_rows(bins)}
            for cap, bins in sorted(point_groups.items(), key=lambda item: (-sum(item[1].values()), item[0] or 0)) if bins
        ],
        "positive_point_records": counts["positive_point_rows"],
        "one_project_point_records": counts["points_concentrated_on_one"],
        "ages": _rows((label, sum(v for age, v in ages.items() if low <= age <= high)) for low, high, label in AGE_GROUPS) if ages else [],
        "sex": _rows((("Female", sex["F"]), ("Male", sex["M"]))) if sum(sex.values()) else [],
        "methods": _rows((("Online", methods["internet"]), ("Paper", methods["paper"]))) if sum(methods.values()) else [],
        "outcomes": [
            {"label": VOTE_TYPE_LABELS.get(kind, kind), "total": g["total"], "at": g["support"], "below": g["total"] - g["support"], "above": 0}
            for kind, g in sorted(outcomes.items(), key=lambda item: (-item[1]["total"], item[0]))
        ],
    }


def _load_cache(path):
    try:
        data = json.loads(path.read_text(encoding="utf-8"))
        if data.get("version") == CACHE_VERSION:
            return data.get("entries", {})
    except (OSError, ValueError, AttributeError):
        pass
    return {}


def _save_cache(path, entries):
    with tempfile.NamedTemporaryFile(mode="w", encoding="utf-8", dir=path.parent, delete=False) as stream:
        temporary = Path(stream.name)
        try:
            json.dump({"version": CACHE_VERSION, "entries": entries}, stream, separators=(",", ":"))
            stream.flush()
            os.replace(temporary, path)
        finally:
            temporary.unlink(missing_ok=True)


def _seed_audit(snapshot, row, path, stat):
    audit = snapshot.get(row.file_name)
    if audit and audit["bytes"] == stat.st_size:
        with path.open("rb") as stream:
            digest = hashlib.file_digest(stream, "sha256").hexdigest()
        if digest == audit["sha256"]:
            return audit
    return inspect_file(path)


def get_behavior_statistics(files, cache_dir=CACHE_DIR, snapshot_path=None):
    """Use current catalog versions only. Cache misses scan their actual ballots."""
    records_total = sum(row.num_votes or 0 for row in files)
    try:
        cache_dir.mkdir(parents=True, exist_ok=True)
        with (cache_dir / ".ballot_statistics.lock").open("a") as lock:
            fcntl.flock(lock, fcntl.LOCK_EX)
            cache_path = cache_dir / "ballot_statistics.json"
            previous = _load_cache(cache_path)
            snapshot = {}
            if snapshot_path is not None:
                audit = json.loads(Path(snapshot_path).read_text(encoding="utf-8"))
                snapshot = {entry["file"]: entry for entry in audit["files"]}
            entries = {}
            for row in files:
                path = Path(row.path)
                key = str(row.id)
                try:
                    stat = path.stat()
                    # Do not analyze bytes belonging to a version still being uploaded.
                    if abs(stat.st_mtime - row.file_mtime.replace(tzinfo=timezone.utc).timestamp()) > 1.1:
                        raise ValueError("File modification time differs from the current catalog version")
                    signature = [row.file_name, str(path), row.ingested_at.isoformat(), stat.st_mtime_ns, stat.st_size, row.num_votes]
                    entry = previous.get(key)
                    if entry and entry["signature"] == signature:
                        entries[key] = entry
                        continue
                    audit = _seed_audit(snapshot, row, path, stat)
                    if audit["stats"]["counts"]["rows"] != row.num_votes or path.stat().st_mtime_ns != stat.st_mtime_ns:
                        raise ValueError("Ballot records differ from the current catalog version")
                    entries[key] = {"signature": signature, "summary": compact_summary(audit)}
                except (OSError, ValueError, AssertionError, KeyError, csv.Error) as exc:
                    logger.warning("Ballot statistics unavailable for %s (%s)", row.file_name, type(exc).__name__)
            if entries != previous:
                _save_cache(cache_path, entries)
            summaries = [entry["summary"] for entry in entries.values()]
    except (OSError, ValueError, KeyError, TypeError) as exc:
        logger.warning("Ballot statistics cache unavailable (%s)", type(exc).__name__)
        summaries = []
    return build_behavior_statistics(summaries, len(files), records_total)
