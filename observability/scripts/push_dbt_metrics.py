"""Parse dbt target/run_results.json and push batch metrics to Prometheus Pushgateway.

Zero external pip dependencies (uses Python stdlib only).

Usage:
  python observability/scripts/push_dbt_metrics.py
"""

from __future__ import annotations

import json
import os
import urllib.request
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent.parent
RUN_RESULTS_PATH = ROOT / "target" / "run_results.json"
PUSHGATEWAY_URL = os.getenv("PUSHGATEWAY_URL", "http://localhost:9091")
JOB_NAME = "dbt_fin_recon"


def push_metrics(lines: list[str]) -> None:
    payload = ("\n".join(lines) + "\n").encode("utf-8")
    url = f"{PUSHGATEWAY_URL}/metrics/job/{JOB_NAME}"
    req = urllib.request.Request(url, data=payload, method="PUT")
    with urllib.request.urlopen(req, timeout=10) as resp:
        print(f"Pushed {len(lines)} metric lines to {url} (HTTP {resp.status})")


def main() -> None:
    if not RUN_RESULTS_PATH.exists():
        raise SystemExit(f"Missing {RUN_RESULTS_PATH}. Run `dbt build` first.")

    data = json.loads(RUN_RESULTS_PATH.read_text(encoding="utf-8"))
    results = data.get("results", [])
    elapsed = float(data.get("elapsed_time", 0.0))

    passed = 0
    failed = 0
    node_lines: list[str] = [
        "# TYPE recon_dbt_node_execution_seconds gauge",
    ]

    for r in results:
        status = r.get("status", "")
        unique_id = r.get("unique_id", "unknown")
        exec_time = float(r.get("execution_time", 0.0))

        if status in ("success", "pass"):
            passed += 1
        elif status in ("error", "fail"):
            failed += 1

        safe_id = unique_id.replace('"', "")
        node_lines.append(
            f'recon_dbt_node_execution_seconds{{resource="{safe_id}",status="{status}"}} {exec_time:.4f}'
        )

    success_flag = 1 if failed == 0 else 0
    lines = [
        "# TYPE recon_dbt_build_success gauge",
        f"recon_dbt_build_success {success_flag}",
        "# TYPE recon_dbt_build_duration_seconds gauge",
        f"recon_dbt_build_duration_seconds {elapsed:.4f}",
        "# TYPE recon_dbt_results_passed_total gauge",
        f"recon_dbt_results_passed_total {passed}",
        "# TYPE recon_dbt_results_failed_total gauge",
        f"recon_dbt_results_failed_total {failed}",
        *node_lines,
    ]

    push_metrics(lines)
    print(f"Summary: success={success_flag}, duration={elapsed:.2f}s, passed={passed}, failed={failed}")


if __name__ == "__main__":
    main()
