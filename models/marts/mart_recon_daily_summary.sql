/*
MODEL: mart_recon_daily_summary
LAYER: marts (table)

INPUT:
  - {{ ref('fct_gl_holdings_recon') }}

INPUT GRAIN:
  One row per reconciled position per reconciliation run.

OUTPUT GRAIN:
  One row per as_of_date, company_code, recon_status.

PRIMARY KEY:
  as_of_date + company_code + recon_status
*/

with source as (

    select *
    from {{ ref('fct_gl_holdings_recon') }}

),

aggregated as (

    select
        as_of_date,
        company_code,
        recon_status,

        count(*) as position_count,

        sum(abs(variance_local)) as total_abs_variance_local,
        sum(variance_local) as total_net_variance_local,

        sum(abs(variance_functional)) as total_abs_variance_functional,
        sum(variance_functional) as total_net_variance_functional,

        sum(abs(variance_group)) as total_abs_variance_group,
        sum(variance_group) as total_net_variance_group,

        sum(
            case
                when is_unmapped_gl_account then 1
                else 0
            end
        ) as unmapped_position_count,

        max(recon_run_id) as max_recon_run_id,
        max(recon_run_at) as max_recon_run_at

    from source

    group by
        as_of_date,
        company_code,
        recon_status

)

select *
from aggregated
