# Architecture & Design Reference

## Purpose
`fin-recon-dbt` implements an end-to-end financial reconciliation pipeline comparing **SAP General Ledger (GL)** journal entries against **Holdings / Custody Positions** across three reporting currencies: **local**, **functional**, and **group (`CAD`)**.

## Layered Data Model
The transformation layer follows a three-tier analytical architecture mapped to Databricks Unity Catalog delta tables and views:

| Layer | Schema | Materialization | Responsibility |
|---|---|---|---|
| **Raw (Bronze)** | `raw` | Seed / Delta table | Immutable source extracts carrying ingestion metadata (`ingest_run_id`, `as_of_date`, `ingested_at`, `source_system`) |
| **Staging** | `stg` | View | 1:1 source standardization: explicit typing (`try_cast`), casing/trimming, SAP `S`/`H` debit/credit sign normalization |
| **Intermediate** | `int` | View | Deduplication of restated batches and duplicate rows (`qualify row_number()`), GL account scoping, position-grain aggregation, FX forward-fill |
| **Marts (Gold)** | `mart` | Table | Business-facing reconciliation fact table, daily variance summary, and break aging mart |
| **Snapshots** | `snapshots` | SCD2 Delta table | Historical change tracking on `gl_account_mapping` (`strategy='check'`) |

## Currency Model
Every monetary value is stored and reconciled across three currency dimensions:
1. **`local_currency`** — transaction or instrument currency (`CAD`, `USD`, `EUR`, `GBP`, `JPY`)
2. **`functional_currency`** — legal entity currency (`CA01=CAD`, `US01=USD`, `EU01=EUR`, `UK01=GBP`)
3. **`group_currency`** — consolidated reporting currency (`CAD`)

## Reconciliation Classification
Implemented centrally in [macros/classify_recon_status.sql](macros/classify_recon_status.sql) using runtime variables configured in [dbt_project.yml](dbt_project.yml):

| Status | Condition |
|---|---|
| `MISSING_IN_LEDGER` | Position present in Holdings only |
| `MISSING_IN_HOLDINGS` | Position present in GL only (includes unmapped GL accounts) |
| `MATCH_ZERO` | Present in both sources with strictly `0.00` balances across all three currencies (when `match_zero_strict: true`) |
| `MATCH` | Present in both sources and `abs(variance)` within configured tolerance across all three currencies |
| `DIFF` | Present in both sources and `abs(variance)` exceeds tolerance in one or more currencies |

Default tolerances: `recon_tolerance_local: 0.01`, `recon_tolerance_functional: 0.01`, `recon_tolerance_group: 0.05`.

## Batch Lineage & Audit Contract
- **Upstream metadata:** every raw extract includes `ingest_run_id` (`<source>_<YYYYMMDD>_<seq>`), `as_of_date`, `ingested_at`, and `source_system`.
- **Control totals:** `raw.ingest_batch_log` stores expected row counts and sums per `ingest_run_id`; [tests/assert_ingest_batch_control_totals.sql](tests/assert_ingest_batch_control_totals.sql) validates staged totals against it.
- **Downstream lineage:** `fct_gl_holdings_recon` carries forward `ledger_ingest_run_id`, `holdings_ingest_run_id`, `recon_run_id` (`{{ invocation_id }}`), and `recon_run_at`.
- **External FX ingestion:** [scripts/ingest_fx_api.py](scripts/ingest_fx_api.py) populates `raw.fx_rates_api` idempotently (`DELETE` + `INSERT` by `ingest_run_id`) with daily ECB rates from the Frankfurter API.

## Snowflake-to-Databricks SQL Conventions
| Pattern | Databricks SQL |
|---|---|
| Deduplication | `qualify row_number() over (...) = 1` |
| Safe casting | `try_cast(col as date)` / `try_cast(col as decimal(18, 2))` |
| Surrogate keys | `dbt_utils.generate_surrogate_key([...])` |
| Null-safe forward fill | `last_value(col) ignore nulls over (...)` |
| Temporal change tracking | dbt snapshot (`strategy='check'`, Delta table) |
