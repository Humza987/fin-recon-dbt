/*
MODEL: stg_gl_account_mapping
LAYER: staging (view)

SOURCE: {{ ref('gl_account_mapping') }}

FILL IN BEFORE WRITING SQL (Grain-First Habit):
  - Input grain: GL account mapping table (one row per gl_account)
  - Output grain: Standardized GL account mapping table (one row per gl_account)
  - Primary key: gl_account

REQUIREMENTS:
  1. Explicitly select and rename/standardize gl_account, asset_class, recon_scope, normal_balance_sign.
  2. Think about how you'll flag accounts with recon_scope = 'INCLUDE' vs 'EXCLUDE'.
  3. Don't forget: later you'll test what happens when SAP sends an UNMAPPED gl_account (129999)!
*/

-- Write your SQL here (replace this comment).

with source as (
    select
        gl_account,
        gl_account_name,
        asset_class,
        recon_scope,
        normal_balance_sign,
        notes

    from {{ ref('gl_account_mapping') }}
),


renamed as (

    select
        trim(gl_account) as gl_account,
        upper(trim(gl_account_name)) as gl_account_name,
        upper(trim(asset_class)) as asset_class,
        upper(trim(recon_scope)) as recon_scope,
        upper(trim(normal_balance_sign)) as normal_balance_sign,
        upper(trim(notes)) as notes,

        case
            when upper(trim(recon_scope)) = 'INCLUDE' then true
            when upper(trim(recon_scope)) = 'EXCLUDE' then false
        end as recon_scope_flag

    from source

)


select *
from renamed
