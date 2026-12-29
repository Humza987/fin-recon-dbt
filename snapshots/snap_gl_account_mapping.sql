{% snapshot snap_gl_account_mapping %}

{{
    config(
        target_schema='snapshots',
        unique_key='gl_account',
        strategy='check',
        check_cols=[
            'gl_account_name',
            'asset_class',
            'recon_scope',
            'normal_balance_sign',
            'notes'
        ]
    )
}}

select
    gl_account,
    gl_account_name,
    asset_class,
    recon_scope,
    normal_balance_sign,
    notes,
    recon_scope_flag
from {{ ref('stg_gl_account_mapping') }}

{% endsnapshot %}
