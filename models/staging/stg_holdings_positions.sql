/*
MODEL: stg_holdings_positions
LAYER: staging (view)

SOURCE: {{ ref('holdings_positions') }}

FILL IN BEFORE WRITING SQL (Grain-First Habit):
  - Input grain: holdings positions table (one row per company_code, portfolio_id, security_id, as_of_date, ingest_run_id)
  - Output grain: standardized holdings positions table (one row per company_code, portfolio_id, security_id, as_of_date, ingest_run_id)
  - Primary key (remember restated batches exist!): ingest_run_id + as_of_date + company_code + portfolio_id + security_id

REQUIREMENTS:
  1. Explicitly select and cast columns (dates, timestamps, decimal(18, 2) for amounts/quantity).
  2. Keep all three currency pairs clearly named:
       - local_currency, amount_local
       - functional_currency, amount_functional
       - group_currency, amount_group (CAD)
  3. Preserve audit/lineage columns: ingest_run_id, as_of_date, ingested_at, source_system.
  4. Do NOT deduplicate here (handle restated holdings batches in intermediate).
*/


with source as (
    select
        ingest_run_id,
        as_of_date,
        ingested_at,
        source_system,
        company_code,
        portfolio_id,
        security_id,
        quantity,
        local_currency,
        amount_local,
        functional_currency,
        amount_functional,
        group_currency,
        amount_group

    from {{ ref('holdings_positions') }}
),

renamed as (

    select
        trim(ingest_run_id) as ingest_run_id,
        try_cast(as_of_date as date) as as_of_date,
        try_cast(ingested_at as timestamp) as ingested_at,

        upper(trim(source_system)) as source_system,
        upper(trim(company_code)) as company_code,
        upper(trim(portfolio_id)) as portfolio_id,
        upper(trim(security_id)) as security_id,

        try_cast(quantity as decimal(18, 2)) as quantity,

        upper(trim(local_currency)) as local_currency,
        try_cast(amount_local as decimal(18, 2)) as amount_local,

        upper(trim(functional_currency)) as functional_currency,
        try_cast(amount_functional as decimal(18, 2)) as amount_functional,

        upper(trim(group_currency)) as group_currency,
        try_cast(amount_group as decimal(18, 2)) as amount_group

    from source

)

select *
from renamed
