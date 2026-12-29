"""Minimal MLflow experiment: compare reconciliation tolerance thresholds.

Teaches the 3 core MLflow concepts without heavy ML:
  1. log_params()   -> tolerance settings tested in each run
  2. log_metrics()  -> resulting MATCH / DIFF / open break counts & variance
  3. log_artifact() -> CSV detail snapshot of each run

Zero Docker needed (does not require Airflow, Kafka, or Grafana).

Usage:
  pip install mlflow
  python scripts/mlflow_tolerance_experiment.py
  mlflow ui --backend-store-uri sqlite:///mlflow.db
  # Open http://localhost:5000

Optional: log directly to Databricks Free Edition MLflow UI:
  python scripts/mlflow_tolerance_experiment.py --databricks --experiment /Users/<you>/fin-recon-tolerance-sweep
"""

from __future__ import annotations

import argparse
import csv
import json
import os
import tempfile
from pathlib import Path

import mlflow
from databricks import sql as dbsql

ROOT = Path(__file__).resolve().parent.parent
ENV_PATH = ROOT / ".env"
MANIFEST_PATH = ROOT / "target" / "manifest.json"
MLFLOW_DB_PATH = ROOT / "mlflow.db"

TOLERANCE_SCENARIOS = [
    {"name": "strict_zero", "local": 0.00, "functional": 0.00, "group": 0.00},
    {"name": "project_default", "local": 0.01, "functional": 0.01, "group": 0.05},
    {"name": "fx_relaxed_15cad", "local": 0.01, "functional": 0.01, "group": 15.00},
    {"name": "fx_relaxed_50cad", "local": 0.05, "functional": 0.05, "group": 50.00},
    {"name": "wide_300", "local": 300.00, "functional": 300.00, "group": 300.00},
]


def load_dotenv(path: Path) -> None:
    if not path.exists():
        return
    for raw in path.read_text(encoding="utf-8").splitlines():
        line = raw.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        k, v = line.split("=", 1)
        os.environ.setdefault(k.strip(), v.strip().strip('"').strip("'"))


def get_model_relation(model_name: str, fallback: str) -> str:
    if MANIFEST_PATH.exists():
        manifest = json.loads(MANIFEST_PATH.read_text(encoding="utf-8"))
        for node in manifest.get("nodes", {}).values():
            if node.get("resource_type") == "model" and node.get("name") == model_name:
                rel = node.get("relation_name")
                if rel:
                    return rel
    return fallback


def fetch_recon_rows() -> list[dict]:
    load_dotenv(ENV_PATH)
    host = os.environ["DATABRICKS_HOST"].replace("https://", "").rstrip("/")
    http_path = os.environ["DATABRICKS_HTTP_PATH"]
    token = os.environ["DATABRICKS_TOKEN"]
    catalog = os.environ.get("DATABRICKS_CATALOG", "fin_recon")

    recon_table = get_model_relation("fct_gl_holdings_recon", f"`{catalog}`.`dev_mart`.`fct_gl_holdings_recon`")
    print(f"Fetching rows from {recon_table} (1 lightweight query) ...")

    with dbsql.connect(server_hostname=host, http_path=http_path, access_token=token) as conn:
        with conn.cursor() as cur:
            cur.execute(
                f"""
                select
                    cast(as_of_date as string) as as_of_date,
                    company_code,
                    security_id,
                    is_in_ledger,
                    is_in_holdings,
                    cast(gl_amount_local_final as double) as gl_l,
                    cast(holdings_amount_local_final as double) as h_l,
                    cast(gl_amount_functional_final as double) as gl_f,
                    cast(holdings_amount_functional_final as double) as h_f,
                    cast(gl_amount_group_final as double) as gl_g,
                    cast(holdings_amount_group_final as double) as h_g,
                    cast(variance_local as double) as var_l,
                    cast(variance_functional as double) as var_f,
                    cast(variance_group as double) as var_g
                from {recon_table}
                """
            )
            cols = [d[0] for d in cur.description]
            return [dict(zip(cols, r)) for r in cur.fetchall()]


def classify(row: dict, tol_l: float, tol_f: float, tol_g: float, match_zero_strict: bool = True) -> str:
    in_l = bool(row["is_in_ledger"])
    in_h = bool(row["is_in_holdings"])
    if not in_l and in_h:
        return "MISSING_IN_LEDGER"
    if in_l and not in_h:
        return "MISSING_IN_HOLDINGS"
    if (
        match_zero_strict
        and row["gl_l"] == 0.0
        and row["h_l"] == 0.0
        and row["gl_f"] == 0.0
        and row["h_f"] == 0.0
        and row["gl_g"] == 0.0
        and row["h_g"] == 0.0
    ):
        return "MATCH_ZERO"
    if abs(row["var_l"]) <= tol_l and abs(row["var_f"]) <= tol_f and abs(row["var_g"]) <= tol_g:
        return "MATCH"
    return "DIFF"


def main() -> None:
    parser = argparse.ArgumentParser(description="Run a lightweight MLflow tolerance sweep.")
    parser.add_argument("--databricks", action="store_true", help="Log runs to Databricks MLflow instead of local ./mlruns")
    parser.add_argument("--experiment", default="fin-recon-tolerance-sweep", help="MLflow experiment name")
    args = parser.parse_args()

    rows = fetch_recon_rows()
    print(f"Loaded {len(rows)} recon rows.\n")

    if args.databricks:
        load_dotenv(ENV_PATH)
        os.environ.setdefault("DATABRICKS_HOST", os.environ["DATABRICKS_HOST"])
        os.environ.setdefault("DATABRICKS_TOKEN", os.environ["DATABRICKS_TOKEN"])
        mlflow.set_tracking_uri("databricks")
    else:
        mlflow.set_tracking_uri(f"sqlite:///{MLFLOW_DB_PATH.as_posix()}")

    mlflow.set_experiment(args.experiment)

    total = len(rows)
    print(f"{'Scenario':<20} {'Tol(L/F/G)':<22} {'MATCH':>6} {'ZERO':>5} {'DIFF':>5} {'MISS':>5} {'Match%':>7}")
    print("-" * 76)

    for s in TOLERANCE_SCENARIOS:
        with mlflow.start_run(run_name=s["name"]):
            counts = {
                "MATCH": 0,
                "MATCH_ZERO": 0,
                "DIFF": 0,
                "MISSING_IN_LEDGER": 0,
                "MISSING_IN_HOLDINGS": 0,
            }
            diff_abs_var_cad = 0.0
            detail_rows = []

            for r in rows:
                st = classify(r, s["local"], s["functional"], s["group"])
                counts[st] += 1
                if st == "DIFF":
                    diff_abs_var_cad += abs(r["var_g"])
                detail_rows.append(
                    {
                        "as_of_date": r["as_of_date"],
                        "company_code": r["company_code"],
                        "security_id": r["security_id"],
                        "simulated_status": st,
                        "variance_local": r["var_l"],
                        "variance_functional": r["var_f"],
                        "variance_group_cad": r["var_g"],
                    }
                )

            open_breaks = counts["DIFF"] + counts["MISSING_IN_LEDGER"] + counts["MISSING_IN_HOLDINGS"]
            match_rate_pct = round(100.0 * (counts["MATCH"] + counts["MATCH_ZERO"]) / total, 2) if total else 0.0
            missing = counts["MISSING_IN_LEDGER"] + counts["MISSING_IN_HOLDINGS"]

            # 1) Parameters
            mlflow.log_params(
                {
                    "tolerance_local": s["local"],
                    "tolerance_functional": s["functional"],
                    "tolerance_group_cad": s["group"],
                    "match_zero_strict": True,
                    "source_table": "fct_gl_holdings_recon",
                }
            )

            # 2) Metrics
            mlflow.log_metrics(
                {
                    "match_count": counts["MATCH"],
                    "match_zero_count": counts["MATCH_ZERO"],
                    "diff_count": counts["DIFF"],
                    "missing_in_ledger_count": counts["MISSING_IN_LEDGER"],
                    "missing_in_holdings_count": counts["MISSING_IN_HOLDINGS"],
                    "open_breaks_total": open_breaks,
                    "match_rate_pct": match_rate_pct,
                    "diff_abs_variance_cad": round(diff_abs_var_cad, 2),
                }
            )

            # 3) Artifact (detail CSV snapshot)
            with tempfile.TemporaryDirectory() as tmp:
                csv_path = Path(tmp) / f"{s['name']}_detail.csv"
                with csv_path.open("w", newline="", encoding="utf-8") as f:
                    writer = csv.DictWriter(f, fieldnames=list(detail_rows[0].keys()))
                    writer.writeheader()
                    writer.writerows(detail_rows)
                mlflow.log_artifact(str(csv_path))

            tol_label = f"{s['local']}/{s['functional']}/{s['group']}"
            print(
                f"{s['name']:<20} {tol_label:<22} {counts['MATCH']:>6} {counts['MATCH_ZERO']:>5} "
                f"{counts['DIFF']:>5} {missing:>5} {match_rate_pct:>6.1f}%"
            )

    print("\nDone! View results with:")
    if args.databricks:
        print(f"  Databricks UI -> Experiments -> {args.experiment}")
    else:
        print("  mlflow ui --backend-store-uri sqlite:///mlflow.db")
        print("  Open http://localhost:5000")


if __name__ == "__main__":
    main()
