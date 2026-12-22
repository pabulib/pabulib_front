"""Warm the live ballot-statistics cache from the current library."""

import argparse
from pathlib import Path

from app.services.ballot_statistics_service import get_behavior_statistics
from app.services.pb_service import current_statistics_files


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--snapshot", type=Path, help="Seed unchanged files from an audited snapshot, verifying SHA-256")
    args = parser.parse_args()
    result = get_behavior_statistics(current_statistics_files(), snapshot_path=args.snapshot)
    print(f"Analyzed {result['files_analyzed']}/{result['files_total']} current files; {result['behavior_records']:,} eligible vote records.")
    if result["files_analyzed"] != result["files_total"]:
        raise SystemExit(1)


if __name__ == "__main__":
    main()
