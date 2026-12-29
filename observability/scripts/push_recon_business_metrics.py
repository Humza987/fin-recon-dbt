"""Validate live Databricks recon output against the answer key and push
business finance metrics to Prometheus Pushgateway.

Uses only stdlib + databricks-sql-connector (already installed with dbt-databricks).
Reads credentials from .env without printing any secrets.

Usage:
  python observability/scripts/push_recon_business_metrics.py
"""

from __future__ import annotations

import csv
import json
import os
import urllib.request
from collections import defaultdict
from pathlib import Path

from databricks import sql as dbsql

ROOT = Path(__file__).resolve().parent.parent.parent
ENV_PATH = ROOT / ".env"
MANIFEST_PATH = ROOT / "target" / "manifest.json"
ANSWER_PATH = ROOT / "data" / "expected_answer_key" / "expected_recon_summary.csv"
PUSHGATEWAY_URL = os.getenv("PUSHGATEWAY_URL", "http://localhost:9091")
JOB_NAME = "recon_business_metrics"


def load_dotenv(path: Path) -> None:
    if not path.exists():
        return
    for raw in path.read_text(encoding="utf-8").splitlines():
        line = raw.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        k, v = line.split("=", 1)
        k = k.strip()
        v = v.strip().strip('"').strip("'")
        os.environ.setdefault(k, v)


def get_model_relation(model_name: str, fallback: str) -> str:
    if MANIFEST_PATH.exists():
        manifest = json.loads(MANIFEST_PATH.read_text(encoding="utf-8"))
        for node in manifest.get("nodes", {}).values():
            if node.get("resource_type") == "model" and node.get("name") == model_name:
                rel = node.get("relation_name")
                if rel:
                    return rel
    return fallback


def push_metrics(lines: list[str]) -> None:
    payload = ("\n".join(lines) + "\n").encode("utf-8")
    url = f"{PUSHGATEWAY_URL}/metrics/job/{JOB_NAME}"
    req = urllib.request.Request(url, data=payload, method="PUT")
    with urllib.request.urlopen(req, timeout=10) as resp:
        print(f"Pushed {len(lines)} metric lines to {url} (HTTP {resp.status})")


def main() -> None:
    load_dotenv(ENV_PATH)

    host = os.environ["DATABRICKS_HOST"].replace("https://", "").rstrip("/")
    http_path = os.environ["DATABRICKS_HTTP_PATH"]
    token = os.environ["DATABRICKS_TOKEN"]
    catalog = os.environ.get("DATABRICKS_CATALOG", "fin_recon")

    recon_table = get_model_relation("fct_gl_holdings_recon", f"`{catalog}`.`dev_mart`.`fct_gl_holdings_recon`")
    print(f"Querying {recon_table} ...")

    with dbsql.connect(server_hostname=host, http_path=http_path, access_token=token) as conn:
        with conn.cursor() as cur:
            cur.execute(
                f"""
                select
                    cast(as_of_date as string) as as_of_date,
                    recon_status,
                    count(*) as row_count,
                    cast(sum(abs(variance_group)) as double) as abs_var_cad,
                    sum(case when is_unmapped_gl_account then 1 else 0 end) as unmapped_count
                from {recon_table}
                group by as_of_date, recon_status
                order by as_of_date, recon_status
                """
            )
            summary_rows = cur.fetchall()

            cur.execute(
                f"""
                select
                    cast(as_of_date as string) as as_of_date,
                    company_code,
                    security_id,
                    recon_status,
                    break_currency_flag,
                    cast(variance_local as double) as var_local,
                    cast(variance_functional as double) as var_func,
                    cast(variance_group as double) as var_group_cad
                from {recon_table}
                where security_id = 'SEC_ASML_US'
                  and cast(as_of_date as string) in ('2026-12-17', '2026-12-18')
                order by as_of_date
                """
            )
            asml_rows = cur.fetchall()

    # 1) Compare against expected answer key
    actual_counts: dict[tuple[str, str], int] = {}
    daily_var_cad: dict[tuple[str, str], float] = {}
    daily_unmapped: dict[str, int] = defaultdict(int)

    for dt, status, cnt, abs_var, unmapped in summary_rows:
        actual_counts[(dt, status)] = int(cnt)
        daily_var_cad[(dt, status)] = float(abs_var or 0.0)
        daily_unmapped[dt] += int(unmapped or 0)

    expected_counts: dict[tuple[str, str], int] = {}
    with ANSWER_PATH.open(encoding="utf-8") as f:
        for r in csv.DictReader(f):
            expected_counts[(r["as_of_date"], r["expected_status"])] = int(r["expected_row_count"])

    all_keys = sorted(set(actual_counts) | set(expected_counts))
    mismatches = 0
    print("\n=== Answer Key Validation ===")
    print(f"{'Date':<12} {'Status':<20} {'Actual':>6} {'Expected':>8}  Result")
    print("-" * 58)
    for dt, st in all_keys:
        act = actual_counts.get((dt, st), 0)
        exp = expected_counts.get((dt, st), 0)
        ok = act == exp
        if not ok:
            mismatches += 1
        print(f"{dt:<12} {st:<20} {act:>6} {exp:>8}  {'PASS' if ok else 'DIFF!'}")

    answer_match = 1 if mismatches == 0 else 0
    print(f"\nOverall answer key match: {'PASS (100%)' if answer_match else f'FAIL ({mismatches} mismatches)'}")

    print("\n=== 3-Currency Check: SEC_ASML_US (expected GROUP_ONLY CAD break) ===")
    for row in asml_rows:
        print(
            f"  {row[0]} | {row[1]} | {row[2]} | status={row[3]} | flag={row[4]} | "
            f"local={row[5]:.2f} func={row[6]:.2f} group_cad={row[7]:.2f}"
        )

    # 2) Build Prometheus metrics for latest business date
    latest_date = max(dt for dt, _ in actual_counts)
    all_statuses = ["MATCH", "MATCH_ZERO", "DIFF", "MISSING_IN_LEDGER", "MISSING_IN_HOLDINGS"]
    break_statuses = {"DIFF", "MISSING_IN_LEDGER", "MISSING_IN_HOLDINGS"}

    open_breaks_latest = sum(actual_counts.get((latest_date, st), 0) for st in break_statuses)
    total_abs_var_cad_latest = sum(daily_var_cad.get((latest_date, st), 0.0) for st in all_statuses)
    unmapped_latest = daily_unmapped.get(latest_date, 0)

    lines = [
        "# TYPE recon_answer_key_match gauge",
        f"recon_answer_key_match {answer_match}",
        "# TYPE recon_open_breaks_total gauge",
        f'recon_open_breaks_total{{as_of_date="{latest_date}"}} {open_breaks_latest}',
        "# TYPE recon_total_abs_variance_cad gauge",
        f'recon_total_abs_variance_cad{{as_of_date="{latest_date}"}} {total_abs_var_cad_latest:.2f}',
        "# TYPE recon_unmapped_gl_positions_total gauge",
        f'recon_unmapped_gl_positions_total{{as_of_date="{latest_date}"}} {unmapped_latest}',
        "# TYPE recon_positions_by_status gauge",
    ]
    for st in all_statuses:
        lines.append(
            f'recon_positions_by_status{{status="{st}",as_of_date="{latest_date}"}} '
            f"{actual_counts.get((latest_date, st), 0)}"
        )

    lines.append("# TYPE recon_abs_variance_cad_by_status gauge")
    for st in all_statuses:
        lines.append(
            f'recon_abs_variance_cad_by_status{{status="{st}",as_of_date="{latest_date}"}} '
            f"{daily_var_cad.get((latest_date, st), 0.0):.2f}"
        )

    lines.append("# TYPE recon_daily_open_breaks gauge")
    for dt in sorted({d for d, _ in actual_counts}):
        cnt = sum(actual_counts.get((dt, st), 0) for st in break_statuses)
        lines.append(f'recon_daily_open_breaks{{as_of_date="{dt}"}} {cnt}')

    print()
    push_metrics(lines)


if __name__ == "__main__":
    main()
