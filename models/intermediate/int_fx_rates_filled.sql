/*
MODEL: int_fx_rates_filled
LAYER: intermediate (view)

INPUT: {{ ref('stg_fx_rates') }}

GRAIN:
  - Input grain: One row per ingestion run, date, currency pair and rate type.
  - Output grain: One row per date, base currency and quote currency.
  - Primary key: as_of_date + base_currency + quote_currency

REQUIREMENTS:
  1. JPY -> CAD is intentionally MISSING on 2026-12-16.
  2. Build a complete date and currency-pair spine.
  3. Forward-fill missing rates from the most recent prior available date.
  4. Flag carried-forward rates.
*/

with source as (

    select *
    from {{ ref('stg_fx_rates') }}

),

spine as (

    select distinct
        dates.as_of_date,
        currencies.base_currency,
        currencies.quote_currency

    from (select distinct as_of_date from source) as dates

    cross join (
        select distinct
            base_currency,
            quote_currency
        from source
    ) as currencies

),

joined as (

    select
        spine.as_of_date,
        spine.base_currency,
        spine.quote_currency,
        source.ingest_run_id,
        source.ingested_at,
        source.source_system,
        source.fx_rate,
        source.rate_type

    from spine

    left outer join source
        on
            spine.as_of_date = source.as_of_date
            and spine.base_currency = source.base_currency
            and spine.quote_currency = source.quote_currency

),

filled as (

    select
        as_of_date,
        base_currency,
        quote_currency,
        ingest_run_id,
        ingested_at,
        source_system,

        last_value(fx_rate) ignore nulls over (
            partition by base_currency, quote_currency
            order by as_of_date
            rows between unbounded preceding and current row
        ) as fx_rate,

        rate_type,

        coalesce(fx_rate is null, false) as is_fx_rate_carried_forward

    from joined

)

select *
from filled
