"""Daily end-to-end orchestration DAG for fin-recon-dbt.

Pipeline flow:
  ingest_fx_api >> dbt_build >> [push_dbt_metrics, push_recon_business_metrics]

Schedule defaults to None (manual trigger in Airflow UI) so you control
when Databricks Free Edition compute is used. Change `schedule` to
"@daily" whenever you want automatic runs.
"""

from __future__ import annotations

from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.bash import BashOperator

PROJECT_DIR = "/opt/project"

default_args = {
    "owner": "fin-recon",
    "depends_on_past": False,
    "retries": 1,
    "retry_delay": timedelta(minutes=2),
}

with DAG(
    dag_id="fin_recon_daily",
    default_args=default_args,
    description="Ingest live ECB FX rates -> run dbt build -> push metrics to Prometheus/Grafana",
    start_date=datetime(2026, 12, 1),
    schedule=None,  # Swap to "@daily" or "0 7 * * 1-5" for weekday morning runs
    catchup=False,
    tags=["fin-recon", "dbt", "databricks", "observability"],
) as dag:

    ingest_fx_api = BashOperator(
        task_id="ingest_fx_api",
        bash_command=f"python {PROJECT_DIR}/scripts/ingest_fx_api.py --load-databricks",
    )

    dbt_build = BashOperator(
        task_id="dbt_build",
        bash_command=(
            f"cd {PROJECT_DIR} && "
            "cp profiles.yml.example /tmp/profiles.yml && "
            "dbt deps --profiles-dir /tmp && "
            "dbt build --no-partial-parse --target dev --profiles-dir /tmp"
        ),
    )

    push_dbt_metrics = BashOperator(
        task_id="push_dbt_metrics",
        bash_command=f"python {PROJECT_DIR}/observability/scripts/push_dbt_metrics.py",
    )

    push_recon_business_metrics = BashOperator(
        task_id="push_recon_business_metrics",
        bash_command=f"python {PROJECT_DIR}/observability/scripts/push_recon_business_metrics.py",
    )

    ingest_fx_api >> dbt_build >> [push_dbt_metrics, push_recon_business_metrics]
