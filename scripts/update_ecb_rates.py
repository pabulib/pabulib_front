"""Regenerate the annual EUR conversion rates used by the statistics page."""

import argparse
import csv
import io
import json
from collections import defaultdict
from decimal import Decimal
from pathlib import Path
from urllib.request import urlopen
from zipfile import ZipFile

SOURCE = "https://www.ecb.europa.eu/stats/eurofxref/eurofxref-hist.zip"
OUTPUT = Path(__file__).resolve().parents[1] / "app/services/ecb_annual_rates.json"


def annual_rates(archive: bytes) -> dict:
    sums = defaultdict(lambda: defaultdict(Decimal))
    counts = defaultdict(lambda: defaultdict(int))
    latest_date = ""
    with ZipFile(io.BytesIO(archive)) as zipped:
        with zipped.open("eurofxref-hist.csv") as stream:
            for row in csv.DictReader(io.TextIOWrapper(stream, encoding="utf-8-sig")):
                date = row.pop("Date")
                latest_date = max(latest_date, date)
                year = date[:4]
                for currency, value in row.items():
                    if not currency or not value or value == "N/A":
                        continue
                    rate = Decimal(value)
                    if not rate.is_finite() or rate <= 0:
                        raise ValueError(f"Invalid ECB rate for {currency} on {date}")
                    sums[year][currency] += rate
                    counts[year][currency] += 1
    if not latest_date or not sums:
        raise ValueError("No ECB reference rates found")
    return {
        "through": latest_date,
        "source": SOURCE,
        "rates": {
            year: {
                currency: str(round(total / counts[year][currency], 8))
                for currency, total in sorted(sums[year].items())
            }
            for year in sorted(sums)
        },
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--archive", type=Path, help="Use a downloaded ECB ZIP archive")
    args = parser.parse_args()
    if args.archive:
        archive = args.archive.read_bytes()
    else:
        with urlopen(SOURCE, timeout=30) as response:
            archive = response.read()
    data = annual_rates(archive)
    temporary = OUTPUT.with_suffix(".tmp")
    temporary.write_text(json.dumps(data, indent=2) + "\n", encoding="utf-8")
    temporary.replace(OUTPUT)
    print(f"Updated ECB rates through {data['through']}")


if __name__ == "__main__":
    main()
