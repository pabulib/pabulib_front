"""Refresh v2 metrics without rerunning unchanged Pabutools rule allocations.

Only current, successful, explicitly versioned v2 results are reusable. Legacy
results without an engine version must go through the normal computation queue.
Run inside the resource-limited rule-comparison worker container.
"""

from __future__ import annotations

import json
import math
from datetime import datetime
from pathlib import Path

from app.db import get_session
from app.models import PBFile, PBRuleComparison
from app.services.rule_comparison_service import (
    RULE_ENGINE_VERSION, _build_approvers, _build_comparison_payload,
    _build_sensitivity_metrics, _extract_project_costs, _is_selected,
    _sync_comparison_summary,
)
from app.utils.load_pb_file import parse_pb_lines


def refresh_payload(payload: dict, path: Path) -> dict:
    """Reuse verified winner IDs; recompute costs and voter denominators."""
    with path.open(encoding='utf-8') as source:
        meta, projects, votes, _, _ = parse_pb_lines(source.read().splitlines())
    costs = _extract_project_costs(projects)
    current = sorted(pid for pid, project in projects.items() if _is_selected(project.get('selected')))
    alternative = payload['winners']['alternative']
    budget = float(str(meta['budget']).replace(',', '.'))
    if (not payload.get('ok') or len(costs) != len(projects)
            or not math.isfinite(budget) or not budget > 0
            or current != sorted(payload['winners']['current'])
            or not set(alternative).issubset(projects)
            or math.fsum(costs.get(pid, 0) for pid in alternative) > budget + 1e-6):
        raise ValueError('Source data does not match the cached allocation.')
    approvers, _, approvals = _build_approvers(projects, votes)
    details = {**payload.get('comparison_details', {}), 'engine_version': RULE_ENGINE_VERSION}
    updated = _build_comparison_payload(
        filename=payload['filename'], current_rule=payload['current_rule'],
        alternative_rule=payload['alternative_rule'], total_budget=budget,
        projects=projects, approvers=approvers, current_winners=current,
        alternative_winners=alternative, comparison_details=details,
    )
    updated['sensitivity'] = _build_sensitivity_metrics(
        current_winners=current, alternative_winners=alternative,
        project_costs=costs, voter_approvals=approvals, total_budget=budget,
    )
    return updated


def main():
    with get_session() as session:
        rows = session.query(PBRuleComparison.id).join(PBFile).filter(
            PBFile.is_current.is_(True), PBFile.file_mtime == PBRuleComparison.file_mtime,
            PBRuleComparison.engine_version == 'pabutools-1.2.3-v2',
        ).all()
    updated = 0
    skipped = 0
    for (cache_id,) in rows:
        with get_session() as session:
            cache = session.get(PBRuleComparison, cache_id)
            file = session.get(PBFile, cache.file_id)
            payload = json.loads(cache.data)
            if not payload.get('ok') or payload.get('filename') != file.file_name:
                continue
            try:
                result = refresh_payload(payload, Path(file.path))
            except (ValueError, KeyError):
                skipped += 1
                continue
            cache.data = json.dumps(result)
            cache.engine_version = RULE_ENGINE_VERSION
            cache.computed_at = datetime.utcnow()
            _sync_comparison_summary(cache, result)
            updated += 1
    print(f'Refreshed metrics for {updated} existing allocations; skipped {skipped}; no rules rerun.')


if __name__ == '__main__':
    main()
