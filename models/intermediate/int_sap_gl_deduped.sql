
/*
MODEL: int_sap_gl_deduped
LAYER: intermediate (view)

INPUT: {{ ref('stg_sap_gl_journal_lines') }}

Input grain:
One row per as_of_date, company_code, document_id,
line_item and ingest_run_id.

Output grain:
One row per as_of_date, company_code, document_id,
and line_item.

Primary key:
as_of_date + company_code + document_id + line_item
*/

with source as (

    select *
    from {{ ref('stg_sap_gl_journal_lines') }}

),

dedup as (

    select *
    from source

    qualify row_number() over (
        partition by
            as_of_date,
            company_code,
            document_id,
            line_item
        order by
            ingested_at desc,
            ingest_run_id desc
    ) = 1

)

select
    ingest_run_id,
    as_of_date,
    ingested_at,
    source_system,
    company_code,
    document_id,
    line_item,
    gl_account,
    security_id,
    debit_credit_ind,
    local_currency,
    amount_local,
    signed_amount_local,
    functional_currency,
    amount_functional,
    signed_amount_functional,
    group_currency,
    amount_group,
    signed_amount_group,
    line_description
    
from dedup
