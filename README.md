# fin-recon-dbt

An end-to-end **financial reconciliation pipeline** comparing **SAP General Ledger (GL)** journal entries against **Holdings / Custody Positions** across **local, functional, and group (`CAD`) currencies**.

Built on **Databricks Unity Catalog + dbt**, with **Apache Airflow** orchestration, **Redpanda (Kafka) + Prometheus + Grafana** observability, **MLflow** tolerance experiment tracking, **Frankfurter ECB FX API** ingestion, and **GitHub Actions** CI/CD.

---

## Architecture

```text
Frankfurter FX API ──▶ raw.fx_rates_api ─────────────┐
SAP GL (CSV seed)  ──▶ raw.sap_gl_journal_lines ─────┼──▶ dbt (stg -> int -> mart + snapshot + tests)
Holdings (CSV seed)──▶ raw.holdings_positions ───────┘            │
                                                                  ├──▶ MLflow (tolerance sensitivity runs)
Airflow (fin_recon_daily DAG):                                    │
  ingest_fx_api >> dbt_build >> [push_dbt_metrics, push_recon_business_metrics]
                                                                  │
Redpanda (Kafka) ──▶ kafka_consumer.py ──▶ Pushgateway ◀──────────┘
                                                │
                                                ▼
                                            Prometheus ──▶ Grafana (13-panel dashboard)
```

For detailed layer definitions, currency conventions, status logic, and audit metadata contracts, see [ARCHITECTURE.md](ARCHITECTURE.md).

---

## Key Capabilities
- **Multi-Currency Reconciliation:** Evaluates GL vs. Holdings across `local_currency`, `functional_currency`, and `group_currency` (`CAD`), isolating currency-specific breaks (`break_currency_flag`: `LOCAL_ONLY`, `FUNCTIONAL_ONLY`, `GROUP_ONLY`, `MISSING_SOURCE`).
- **Centralized Classification Macro:** [macros/classify_recon_status.sql](macros/classify_recon_status.sql) categorizes positions into `MATCH`, `MATCH_ZERO`, `DIFF`, `MISSING_IN_LEDGER`, and `MISSING_IN_HOLDINGS` using configurable tolerances in [dbt_project.yml](dbt_project.yml).
- **Data Quality & Auditability:** Batch deduplication (`ingest_run_id`), unmapped GL account retention, composite primary-key tests, SCD2 mapping snapshot (`snapshots/snap_gl_account_mapping.sql`), and a singular control-total test (`tests/assert_ingest_batch_control_totals.sql`) validating staged counts and sums against `ingest_batch_log`.
- **Break Aging Mart:** `mart_recon_break_aging` tracks consecutive open business days per break using gaps-and-islands window functions.
- **Live Market Reference Data:** [scripts/ingest_fx_api.py](scripts/ingest_fx_api.py) performs idempotent loads of daily ECB FX rates from the Frankfurter API into `raw.fx_rates_api`.
- **Orchestration:** [airflow/](airflow/README.md) runs a single-container Airflow deployment executing the `fin_recon_daily` DAG.
- **Observability & Streaming:** [observability/](observability/README.md) runs Redpanda (Kafka), Pushgateway, Prometheus, and a pre-provisioned Grafana dashboard covering dbt execution, reconciliation breaks, `CAD` variance, and streaming counters.
- **Tolerance Experiment Tracking:** [scripts/mlflow_tolerance_experiment.py](scripts/mlflow_tolerance_experiment.py) evaluates multiple tolerance thresholds against `fct_gl_holdings_recon` and logs parameters, metrics, and detail CSV artifacts to MLflow (`sqlite:///mlflow.db`).
- **Automated CI/CD:** [.github/workflows/dbt_ci.yml](.github/workflows/dbt_ci.yml) runs warehouse-free linting, Python syntax checks, and `dbt parse` on pull requests; pushes to `main` and manual triggers execute `dbt build` on Databricks and archive run artifacts.

---

## Repository Layout

```text
fin-recon-dbt/
├── models/
│   ├── staging/          # Typing, standardization, SAP S/H sign normalization
│   ├── intermediate/     # Deduplication, GL scoping, grain aggregation, FX forward-fill
│   └── marts/            # Reconciliation fact, daily summary, break aging mart
├── macros/               # classify_recon_status macro
├── snapshots/            # SCD2 snapshot on gl_account_mapping
├── tests/                # Singular control-total validation test
├── seeds/                # Synthetic source datasets + batch audit log
├── data/                 # Validation reference suite and API FX output
├── scripts/              # Data generator, verification, FX API loader, MLflow experiment
├── airflow/              # Containerized Airflow deployment and daily DAG
├── observability/        # Redpanda, Pushgateway, Prometheus, Grafana stack & scripts
└── .github/workflows/    # GitHub Actions CI/CD workflow
```

---

## Configuration & Execution

### Environment Variables
Create a local `.env` file (excluded from Git) and configure a dbt profile using [profiles.yml.example](profiles.yml.example):

```env
DATABRICKS_HOST=<workspace-hostname>
DATABRICKS_HTTP_PATH=/sql/1.0/warehouses/<warehouse-id>
DATABRICKS_TOKEN=<personal-access-token>
DATABRICKS_CATALOG=fin_recon
```

### Core Pipeline
```powershell
pip install dbt-databricks sqlfluff sqlfluff-templater-dbt kafka-python-ng mlflow
dbt deps
dbt build
```

Override reconciliation tolerances or run for a single business date via `--vars`:
```powershell
dbt build --vars '{"recon_tolerance_group": 0.10, "recon_as_of_date": "2026-12-18"}'
```

### Additional Components
- **FX API ingestion:** `python scripts/ingest_fx_api.py --load-databricks`
- **Reference count check:** `python scripts/verify_recon_counts.py`
- **MLflow tolerance sweep:** `python scripts/mlflow_tolerance_experiment.py` then `mlflow ui --backend-store-uri sqlite:///mlflow.db`
- **Observability & streaming:** see [observability/README.md](observability/README.md)
- **Airflow orchestration:** see [airflow/README.md](airflow/README.md)

---

## Credential Rotation
When a Databricks Personal Access Token (PAT) expires:
1. Update `DATABRICKS_TOKEN` in local `.env` (and in `%USERPROFILE%\.dbt\profiles.yml` if hardcoded).
2. If Airflow is running, recreate the container to reload environment variables:
   ```powershell
   cd airflow
   docker compose up -d --force-recreate
   ```
3. Update the `DATABRICKS_TOKEN` secret under GitHub **Settings → Secrets and variables → Actions**.
4. Verify connectivity with `dbt debug` or by triggering the GitHub Actions workflow manually.

> Note: Logging MLflow runs directly to a Databricks workspace (`--databricks`) requires a PAT with Workspace/MLflow API scopes in addition to SQL Warehouse access. The default local SQLite backend (`sqlite:///mlflow.db`) requires only SQL read access.
