/*
MODEL: mart_recon_break_aging
LAYER: marts (table)

INPUT:
  - {{ ref('fct_gl_holdings_recon') }}

INPUT GRAIN:
  - One row per as_of_date, company_code, security_id,
    local_currency, functional_currency, group_currency.

OUTPUT GRAIN:
  - One row per as_of_date, company_code, security_id,
    local_currency, functional_currency, group_currency.
  - Only open reconciliation breaks are included.

PRIMARY KEY:
  - as_of_date + company_code + security_id
    + local_currency + functional_currency + group_currency.
*/

with source as (

    select *
    from {{ ref('fct_gl_holdings_recon') }}

),

open_breaks as (

    select *
    from source
    where recon_status in (
        'DIFF',
        'MISSING_IN_LEDGER',
        'MISSING_IN_HOLDINGS'
    )

),

business_dates as (

    select
        as_of_date,

        dense_rank() over (
            order by as_of_date
        ) as business_day_number

    from (
        select distinct as_of_date
        from source
    ) as dates

),

numbered_breaks as (

    select
        o.*,
        b.business_day_number,

        row_number() over (
            partition by
                o.company_code,
                o.security_id,
                o.local_currency,
                o.functional_currency,
                o.group_currency
            order by o.as_of_date
        ) as break_row_number

    from open_breaks as o

    inner join business_dates as b
        on o.as_of_date = b.as_of_date

),

break_islands as (

    select
        *,

        business_day_number - break_row_number
            as break_island_id

    from numbered_breaks

),

aged as (

    select
        *,

        row_number() over (
            partition by
                company_code,
                security_id,
                local_currency,
                functional_currency,
                group_currency,
                break_island_id
            order by as_of_date
        ) as consecutive_break_days

    from break_islands

),

final as (

    select
        *,

        case
            when consecutive_break_days = 1
                then '1 day'

            when consecutive_break_days between 2 and 3
                then '2-3 days'

            else '4+ days / escalate'
        end as aging_bucket

    from aged

)

select *
from final
