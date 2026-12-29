"""Optional helper to print the expected recon status counts from data/expected_answer_key/.

Usage:
  python scripts/verify_recon_counts.py
"""

from __future__ import annotations

import csv
from pathlib import Path

ANSWER_PATH = Path(__file__).resolve().parent.parent / "data" / "expected_answer_key" / "expected_recon_summary.csv"


def main() -> None:
    if not ANSWER_PATH.exists():
        raise SystemExit(f"Answer key not found at {ANSWER_PATH}. Run scripts/generate_sample_data.py first.")
    with ANSWER_PATH.open(encoding="utf-8") as f:
        rows = list(csv.DictReader(f))
    print("Expected Reconciliation Counts (by as_of_date and status):")
    print("-" * 55)
    for row in rows:
        print(f"{row['as_of_date']} | {row['expected_status']:<20} | {row['expected_row_count']:>4}")


if __name__ == "__main__":
    main()
