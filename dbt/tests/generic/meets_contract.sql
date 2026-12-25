{# Checks the published rows against the contract once more. This passes unless the filter is broken. #}
{% test meets_contract(model, table) %}
select * from (
    select r.id, {{ contract_violations(table) }} as rejection_reasons from {{ model }} as r
) as checked
where cardinality(rejection_reasons) > 0
{% endtest %}
