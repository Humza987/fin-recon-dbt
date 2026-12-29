/*
MODEL: stg_fx_rates
LAYER: staging (view)

SOURCE: {{ ref('fx_rates') }}

FILL IN BEFORE WRITING SQL (Grain-First Habit):
  - Input grain: One FX rate per ingestion run, date, currency pair and rate type.
  - Output grain: One standardized FX rate per ingestion run, date, currency pair and rate type.
  - Primary key: ingest_run_id + as_of_date + base_currency + quote_currency + rate_type

REQUIREMENTS:
  1. Explicitly select and cast columns (fx_rate as decimal(18, 6)).
  2. Standardize currency codes with upper(trim(...)).
  3. Preserve audit/lineage columns: ingest_run_id, as_of_date, ingested_at, source_system.
     (Later, real API rows from Frankfurter API can land in the same schema with source_system = 'FRANKFURTER_API'!)
*/

with source as (

    select
        ingest_run_id,
        as_of_date,
        ingested_at,
        source_system,
        base_currency,
        quote_currency,
        fx_rate,
        rate_type

    from {{ ref('fx_rates') }}

),

renamed as (

    select
    -- Audit / lineage columns
        trim(ingest_run_id) as ingest_run_id,
        try_cast(as_of_date as date) as as_of_date,
        try_cast(ingested_at as timestamp) as ingested_at,
        upper(trim(source_system)) as source_system,

        -- Currency pair
        upper(trim(base_currency)) as base_currency,
        upper(trim(quote_currency)) as quote_currency,

        -- FX rate attributes
        try_cast(fx_rate as decimal(18, 6)) as fx_rate,
        upper(trim(rate_type)) as rate_type

    from source

)

select *
from renamed
