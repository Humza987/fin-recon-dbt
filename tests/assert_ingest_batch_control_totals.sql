/*
SINGULAR TEST: assert_ingest_batch_control_totals
PURPOSE:
  NiFi-style completeness & control-total check.
  Compares actual row counts and raw unsigned sums in the staging/raw layer
  against the expected batch totals recorded in `ingest_batch_log`.

  A dbt singular test PASSES when it returns 0 rows.
*/

with expected_batches as (

    select
        trim(ingest_run_id) as ingest_run_id,
        upper(trim(source_system)) as source_system,
        try_cast(as_of_date as date) as as_of_date,
        try_cast(expected_row_count as bigint) as expected_row_count,
        try_cast(expected_sum_amount_local as decimal(18, 2)) as expected_sum_amount_local,
        try_cast(expected_sum_amount_group as decimal(18, 2)) as expected_sum_amount_group
    from {{ ref('ingest_batch_log') }}

),

actual_gl as (

    select
        ingest_run_id,
        source_system,
        as_of_date,
        count(*) as actual_row_count,
        cast(sum(amount_local) as decimal(18, 2)) as actual_sum_amount_local,
        cast(sum(amount_group) as decimal(18, 2)) as actual_sum_amount_group
    from {{ ref('stg_sap_gl_journal_lines') }}
    group by
        ingest_run_id,
        source_system,
        as_of_date

),

actual_holdings as (

    select
        ingest_run_id,
        source_system,
        as_of_date,
        count(*) as actual_row_count,
        cast(sum(amount_local) as decimal(18, 2)) as actual_sum_amount_local,
        cast(sum(amount_group) as decimal(18, 2)) as actual_sum_amount_group
    from {{ ref('stg_holdings_positions') }}
    group by
        ingest_run_id,
        source_system,
        as_of_date

),

actual_fx as (

    select
        ingest_run_id,
        source_system,
        as_of_date,
        count(*) as actual_row_count,
        cast(0.00 as decimal(18, 2)) as actual_sum_amount_local,
        cast(0.00 as decimal(18, 2)) as actual_sum_amount_group
    from {{ ref('stg_fx_rates') }}
    group by
        ingest_run_id,
        source_system,
        as_of_date

),

actual_all as (

    select * from actual_gl
    union all
    select * from actual_holdings
    union all
    select * from actual_fx

),

reconciled as (

    select
        coalesce(e.ingest_run_id, a.ingest_run_id) as ingest_run_id,
        coalesce(e.source_system, a.source_system) as source_system,
        coalesce(e.as_of_date, a.as_of_date) as as_of_date,
        e.expected_row_count,
        a.actual_row_count,
        e.expected_sum_amount_local,
        a.actual_sum_amount_local,
        e.expected_sum_amount_group,
        a.actual_sum_amount_group
    from expected_batches e
    full outer join actual_all a
        on e.ingest_run_id = a.ingest_run_id
        and e.source_system = a.source_system
        and e.as_of_date = a.as_of_date

)

select *
from reconciled
where expected_row_count is null
    or actual_row_count is null
    or expected_row_count != actual_row_count
    or expected_sum_amount_local != actual_sum_amount_local
    or expected_sum_amount_group != actual_sum_amount_group
