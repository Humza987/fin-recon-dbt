/*
MODEL: fct_gl_holdings_recon
LAYER: marts (table)

INPUTS:
  - {{ ref('int_sap_gl_at_position_grain') }}
  - {{ ref('int_holdings_deduped') }}

INPUT GRAINS:
  - GL: One row per as_of_date, company_code, security_id,
    local_currency, functional_currency, group_currency.
  - Holdings: One row per as_of_date, company_code, portfolio_id,
    security_id. Validated as unique at the reconciliation grain.

OUTPUT GRAIN:
  - One row per as_of_date, company_code, security_id,
    local_currency, functional_currency, group_currency.

PRIMARY KEY:
  - recon_key (surrogate key generated from the output grain).
*/

with gl as (

    select *
    from {{ ref('int_sap_gl_at_position_grain') }}

),

holdings as (

    select *
    from {{ ref('int_holdings_deduped') }}

),

joined as (

    select
        coalesce(g.as_of_date, h.as_of_date) as as_of_date,
        coalesce(g.company_code, h.company_code) as company_code,
        coalesce(g.security_id, h.security_id) as security_id,

        coalesce(g.local_currency, h.local_currency) as local_currency,
        coalesce(g.functional_currency, h.functional_currency) as functional_currency,
        coalesce(g.group_currency, h.group_currency) as group_currency,

        g.signed_amount_local as gl_amount_local,
        h.amount_local as holdings_amount_local,

        g.signed_amount_functional as gl_amount_functional,
        h.amount_functional as holdings_amount_functional,

        g.signed_amount_group as gl_amount_group,
        h.amount_group as holdings_amount_group,

        g.ledger_ingest_run_id,
        h.holdings_ingest_run_id,

        case
            when g.ledger_ingest_run_id is not null then true
            else false
        end as is_in_ledger,

        case
            when h.holdings_ingest_run_id is not null then true
            else false
        end as is_in_holdings,

        coalesce(g.is_unmapped_gl_account, false) as is_unmapped_gl_account

    from gl g

    full outer join holdings h
        on g.as_of_date = h.as_of_date
        and g.company_code = h.company_code
        and g.security_id = h.security_id
        and g.local_currency = h.local_currency
        and g.functional_currency = h.functional_currency
        and g.group_currency = h.group_currency

),

calculated as (

    select
        *,

        coalesce(gl_amount_local, 0.00)
            as gl_amount_local_final,

        coalesce(holdings_amount_local, 0.00)
            as holdings_amount_local_final,

        coalesce(gl_amount_local, 0.00)
            - coalesce(holdings_amount_local, 0.00)
            as variance_local,

        coalesce(gl_amount_functional, 0.00)
            as gl_amount_functional_final,

        coalesce(holdings_amount_functional, 0.00)
            as holdings_amount_functional_final,

        coalesce(gl_amount_functional, 0.00)
            - coalesce(holdings_amount_functional, 0.00)
            as variance_functional,

        coalesce(gl_amount_group, 0.00)
            as gl_amount_group_final,

        coalesce(holdings_amount_group, 0.00)
            as holdings_amount_group_final,

        coalesce(gl_amount_group, 0.00)
            - coalesce(holdings_amount_group, 0.00)
            as variance_group

    from joined

),

classified as (

    select
        *,

        {{ classify_recon_status(
            'is_in_ledger',
            'is_in_holdings',
            'gl_amount_local_final',
            'holdings_amount_local_final',
            'gl_amount_functional_final',
            'holdings_amount_functional_final',
            'gl_amount_group_final',
            'holdings_amount_group_final',
            'variance_local',
            'variance_functional',
            'variance_group'
        ) }} as recon_status

    from calculated

),

final as (

    select
        {{ dbt_utils.generate_surrogate_key([
            'as_of_date',
            'company_code',
            'security_id',
            'local_currency',
            'functional_currency',
            'group_currency'
        ]) }} as recon_key,

        *,

        case
            when recon_status in (
                'MISSING_IN_LEDGER',
                'MISSING_IN_HOLDINGS'
            )
                then 'MISSING_SOURCE'

            when abs(variance_local) <= {{ var('recon_tolerance_local', 0.01) }}
                and abs(variance_functional) <= {{ var('recon_tolerance_functional', 0.01) }}
                and abs(variance_group) > {{ var('recon_tolerance_group', 0.05) }}
                then 'GROUP_ONLY'

            when abs(variance_local) > {{ var('recon_tolerance_local', 0.01) }}
                and abs(variance_functional) <= {{ var('recon_tolerance_functional', 0.01) }}
                and abs(variance_group) <= {{ var('recon_tolerance_group', 0.05) }}
                then 'LOCAL_ONLY'

            when abs(variance_local) <= {{ var('recon_tolerance_local', 0.01) }}
                and abs(variance_functional) > {{ var('recon_tolerance_functional', 0.01) }}
                and abs(variance_group) <= {{ var('recon_tolerance_group', 0.05) }}
                then 'FUNCTIONAL_ONLY'

            when recon_status = 'DIFF'
                then 'MULTIPLE_OR_OTHER'

            else 'NONE'
        end as break_currency_flag,

        '{{ invocation_id }}' as recon_run_id,

        current_timestamp() as recon_run_at

    from classified

    {% if var('recon_as_of_date', none) is not none %}
        where as_of_date = cast('{{ var("recon_as_of_date") }}' as date)
    {% endif %}

)

select *
from final