"""Shared helper for detecting webpage_name collisions within an upload batch.

`webpage_name` is computed as `country_unit_instance_subunit` (see
`app.utils.pb_utils.compute_webpage_name`, the single source of truth also used
by the real ingest process). The `district` META field is intentionally NOT part
of it. If several files in the same upload batch share country/unit/instance and
have no (or the same) subunit, they resolve to the same webpage_name and would
otherwise be treated as versions of a single dataset, silently overwriting one
another.

This module is used by BOTH the public upload flow (app/routes.py) and the admin
waiting-room upload flow (app/routes_admin.py) so a batch containing such a
collision is rejected atomically -- before any file is saved to the waiting room
or treated as a new dataset version -- in exactly the same way for both flows.
"""
from __future__ import annotations

from dataclasses import dataclass
from typing import Any, Dict, Iterable, List


@dataclass(frozen=True)
class BatchFileWebpageInfo:
    """webpage_name-relevant fields for one file in an upload batch.

    Built directly from the tile dict produced by
    `pb_utils.parse_pb_to_tile()`, so `webpage_name` here is always computed by
    the exact same function the real ingest process uses
    (`pb_utils.compute_webpage_name`).
    """

    original_name: str
    webpage_name: str
    country: str
    unit: str
    instance: str
    subunit: str
    district: str

    @property
    def normalized_webpage_name(self) -> str:
        """`webpage_name` normalized the way collisions are compared: stripped + casefolded."""
        return (self.webpage_name or "").strip().casefold()

    @classmethod
    def from_tile(cls, original_name: str, tile: Dict[str, Any]) -> "BatchFileWebpageInfo":
        return cls(
            original_name=original_name,
            webpage_name=str(tile.get("webpage_name") or "").strip(),
            country=str(tile.get("country") or "").strip(),
            unit=str(tile.get("unit") or "").strip(),
            instance=str(tile.get("instance") or "").strip(),
            subunit=str(tile.get("subunit") or "").strip(),
            district=str(tile.get("district") or "").strip(),
        )


def find_webpage_name_collisions(
    infos: Iterable[BatchFileWebpageInfo],
) -> Dict[str, List[BatchFileWebpageInfo]]:
    """Group batch entries by normalized webpage_name; return only colliding groups.

    Entries with an empty webpage_name are ignored (nothing meaningful to compare).
    """
    groups: Dict[str, List[BatchFileWebpageInfo]] = {}
    for info in infos:
        key = info.normalized_webpage_name
        if not key:
            continue
        groups.setdefault(key, []).append(info)
    return {key: items for key, items in groups.items() if len(items) > 1}


def format_webpage_name_collision_message(
    collisions: Dict[str, List[BatchFileWebpageInfo]],
) -> str:
    """Human-readable error message describing every colliding group in the batch."""
    lines = [
        "Upload rejected: this batch contains multiple files that would resolve to "
        "the same webpage_name (country_unit_instance_subunit). No files from this "
        "batch were saved.",
    ]
    for items in collisions.values():
        display_name = items[0].webpage_name
        lines.append("")
        lines.append(f"Colliding webpage_name: {display_name}")
        for info in items:
            lines.append(
                "  \u2022 {name}: country={country}, unit={unit}, instance={instance}, "
                "district={district}, subunit={subunit}".format(
                    name=info.original_name,
                    country=info.country or "(empty)",
                    unit=info.unit or "(empty)",
                    instance=info.instance or "(empty)",
                    district=info.district or "(empty)",
                    subunit=info.subunit or "(empty)",
                )
            )
    lines.append("")
    lines.append(
        "Each independent pool must have its own unique 'subunit' value: 'district' "
        "is not part of webpage_name and does not make files unique."
    )
    return "\n".join(lines)


def collisions_to_payload(
    collisions: Dict[str, List[BatchFileWebpageInfo]],
) -> List[Dict[str, Any]]:
    """JSON-serializable representation of collision groups for API responses."""
    payload: List[Dict[str, Any]] = []
    for items in collisions.values():
        payload.append(
            {
                "webpage_name": items[0].webpage_name,
                "files": [
                    {
                        "name": info.original_name,
                        "country": info.country,
                        "unit": info.unit,
                        "instance": info.instance,
                        "district": info.district,
                        "subunit": info.subunit,
                    }
                    for info in items
                ],
            }
        )
    return payload
