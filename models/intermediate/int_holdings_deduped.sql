
/*
MODEL: int_holdings_deduped
LAYER: intermediate (view)

INPUT: {{ ref('stg_holdings_positions') }}

FILL IN BEFORE WRITING SQL (Grain-First Habit):
  - Input grain: One row per company, portfolio, security, as-of date and ingestion run.
  - Output grain: One row per as_of_date, company_code, portfolio_id, security_id.
  - Primary key: as_of_date + company_code + portfolio_id + security_id

REQUIREMENTS:
  1. Deduplicate restated holdings batches.
  2. Keep the latest row by ingested_at desc, ingest_run_id desc.
  3. Rename ingest_run_id -> holdings_ingest_run_id.
  4. Verify uniqueness of the position grain using dbt tests.
*/

with source as (

    select *
    from {{ ref('stg_holdings_positions') }}

),

dedup as (

    select *
    from source

    qualify row_number() over (
        partition by
            as_of_date,
            company_code,
            portfolio_id,
            security_id
        order by
            ingested_at desc,
            ingest_run_id desc
    ) = 1

),

rename as (

    select
        as_of_date,
        company_code,
        portfolio_id,
        security_id,
        quantity,
        local_currency,
        amount_local,
        functional_currency,
        amount_functional,
        group_currency,
        amount_group,
        ingest_run_id as holdings_ingest_run_id

    from dedup

)

select *
from rename
