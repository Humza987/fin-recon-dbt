
/*
MODEL: int_sap_gl_at_position_grain
LAYER: intermediate (view)

INPUTS:
  - {{ ref('int_sap_gl_deduped') }}
  - {{ ref('stg_gl_account_mapping') }}

Input grain:
  One row per as_of_date, company_code, document_id, line_item.

Output grain:
  One row per as_of_date, company_code, security_id,
  local_currency, functional_currency, group_currency.

Primary key:
  as_of_date + company_code + security_id +
  local_currency + functional_currency + group_currency
*/

with source as (

    select *
    from {{ ref('int_sap_gl_deduped') }}

),

mapping as (

    select *
    from {{ ref('stg_gl_account_mapping') }}

),

joined as (

    select
        s.ingest_run_id,
        s.as_of_date,
        s.company_code,
        s.security_id,
        s.gl_account,
        s.local_currency,
        s.signed_amount_local,
        s.functional_currency,
        s.signed_amount_functional,
        s.group_currency,
        s.signed_amount_group,

        case
            when m.gl_account is null then true
            else false
        end as is_unmapped_gl_account

    from source s

    left join mapping m
        on s.gl_account = m.gl_account

    where coalesce(m.recon_scope, 'UNMAPPED') != 'EXCLUDE'

),

signed_and_aggregated as (

    select
        as_of_date,
        company_code,
        security_id,
        local_currency,
        functional_currency,
        group_currency,

        sum(signed_amount_local) as signed_amount_local,
        sum(signed_amount_functional) as signed_amount_functional,
        sum(signed_amount_group) as signed_amount_group,

        max(ingest_run_id) as ledger_ingest_run_id,
        count(*) as journal_line_count,

        max(
            case
                when is_unmapped_gl_account then 1
                else 0
            end
        ) = 1 as is_unmapped_gl_account

    from joined

    group by
        as_of_date,
        company_code,
        security_id,
        local_currency,
        functional_currency,
        group_currency

)

select *
from signed_and_aggregated
