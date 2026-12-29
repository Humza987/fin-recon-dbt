{% macro classify_recon_status(
    is_in_ledger,
    is_in_holdings,
    gl_amount_local,
    holdings_amount_local,
    gl_amount_functional,
    holdings_amount_functional,
    gl_amount_group,
    holdings_amount_group,
    variance_local,
    variance_functional,
    variance_group
) %}
    case
        when not {{ is_in_ledger }} and {{ is_in_holdings }}
            then 'MISSING_IN_LEDGER'

        when {{ is_in_ledger }} and not {{ is_in_holdings }}
            then 'MISSING_IN_HOLDINGS'

        when {{ is_in_ledger }}
            and {{ is_in_holdings }}
            and {{ var('match_zero_strict', true) }}
            and {{ gl_amount_local }} = 0.00
            and {{ holdings_amount_local }} = 0.00
            and {{ gl_amount_functional }} = 0.00
            and {{ holdings_amount_functional }} = 0.00
            and {{ gl_amount_group }} = 0.00
            and {{ holdings_amount_group }} = 0.00
            then 'MATCH_ZERO'

        when {{ is_in_ledger }}
            and {{ is_in_holdings }}
            and abs({{ variance_local }}) <= {{ var('recon_tolerance_local', 0.01) }}
            and abs({{ variance_functional }}) <= {{ var('recon_tolerance_functional', 0.01) }}
            and abs({{ variance_group }}) <= {{ var('recon_tolerance_group', 0.05) }}
            then 'MATCH'

        else 'DIFF'
    end
{% endmacro %}
