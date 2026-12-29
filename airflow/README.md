# Airflow Orchestration

Single-container **Apache Airflow** deployment (`airflow/docker-compose.yml`) running the webserver, scheduler, and SQLite metadata database to orchestrate the end-to-end reconciliation pipeline.

## DAG Flow (`fin_recon_daily`)

```text
ingest_fx_api ──▶ dbt_build ──┬──▶ push_dbt_metrics
                              └──▶ push_recon_business_metrics
```

| Task | Description |
|---|---|
| `ingest_fx_api` | Pulls daily ECB FX rates from the Frankfurter API and reloads `raw.fx_rates_api` idempotently |
| `dbt_build` | Executes `dbt deps` and `dbt build --no-partial-parse` (seeds, models, snapshots, and tests) |
| `push_dbt_metrics` | Parses `target/run_results.json` and pushes pipeline metrics to Pushgateway |
| `push_recon_business_metrics` | Queries `fct_gl_holdings_recon`, checks reference counts, and pushes reconciliation metrics to Pushgateway |

## Usage
1. Ensure the `observability/` stack is running if metrics export to Pushgateway (`host.docker.internal:9091`) is required.
2. Start Airflow (reads Databricks credentials from the root `.env` file):
   ```powershell
   cd airflow
   docker compose up -d --build
   ```
3. Open http://localhost:8080 (`admin` / `admin`), select **`fin_recon_daily`**, and trigger the DAG.
4. Stop the container:
   ```powershell
   cd airflow
   docker compose down
   ```

## Scheduling & Cross-Platform Notes
- `schedule=None` is set by default for on-demand execution; update `schedule` in [dags/fin_recon_daily_dag.py](dags/fin_recon_daily_dag.py) (e.g., `"0 7 * * 1-5"`) to enable automated runs.
- `--no-partial-parse` is passed to `dbt build` to prevent path-separator conflicts when `target/` is shared between Windows hosts and the Linux container.
