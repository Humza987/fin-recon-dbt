/*
MODEL: stg_sap_gl_journal_lines
LAYER: staging (view)

SOURCE: {{ ref('sap_gl_journal_lines') }}

GRAIN:
One row per company_code, document_id, line_item,
as_of_date, ingest_run_id.

CANDIDATE KEY:
ingest_run_id + as_of_date + company_code + document_id + line_item

REQUIREMENTS:
- Normalize identifiers and strings.
- Cast dates, timestamps and monetary amounts.
- S = Debit = positive (+)
- H = Credit = negative (-)
- Preserve audit and lineage columns.
- Do not deduplicate or filter out-of-scope accounts.
*/

with source as (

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
        functional_currency,
        amount_functional,
        group_currency,
        amount_group,
        line_description

    from {{ ref('sap_gl_journal_lines') }}

),

renamed as (

    select
        trim(ingest_run_id) as ingest_run_id,
        try_cast(as_of_date as date) as as_of_date,
        try_cast(ingested_at as timestamp) as ingested_at,

        upper(trim(source_system)) as source_system,
        upper(trim(company_code)) as company_code,
        upper(trim(document_id)) as document_id,
        upper(trim(line_item)) as line_item,
        upper(trim(gl_account)) as gl_account,
        upper(trim(security_id)) as security_id,

        upper(trim(debit_credit_ind)) as debit_credit_ind,

        upper(trim(local_currency)) as local_currency,
        try_cast(amount_local as decimal(18,2)) as amount_local,

        upper(trim(functional_currency)) as functional_currency,
        try_cast(amount_functional as decimal(18,2)) as amount_functional,

        upper(trim(group_currency)) as group_currency,
        try_cast(amount_group as decimal(18,2)) as amount_group,

        upper(trim(line_description)) as line_description

    from source

),

signed as (

    select
        *,

        case
            when debit_credit_ind = 'S' then 1
            when debit_credit_ind = 'H' then -1
            else null
        end as debit_credit_sign,

        case
            when debit_credit_ind = 'S' then amount_local
            when debit_credit_ind = 'H' then -amount_local
            else null
        end as signed_amount_local,

        case
            when debit_credit_ind = 'S' then amount_functional
            when debit_credit_ind = 'H' then -amount_functional
            else null
        end as signed_amount_functional,

        case
            when debit_credit_ind = 'S' then amount_group
            when debit_credit_ind = 'H' then -amount_group
            else null
        end as signed_amount_group

    from renamed

)

select *
from signed