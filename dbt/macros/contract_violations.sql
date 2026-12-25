{# The reasons why row "r" breaks the data contract, as a text array. It is empty for a good row.
   The rules come from contracts/building_data.odcs.yaml, through src/kg_demo/contract.py. #}
{% macro contract_violations(table) -%}
    {%- set rules = var('contract_rules', {}) -%}
    {%- if execute and table not in rules -%}
        {{ exceptions.raise_compiler_error("No contract rules for " ~ table ~ ". Run dbt through Dagster (make demo).") }}
    {%- endif -%}
    array_remove(array[
        {%- for rule in rules.get(table, []) %}
        {%- set condition = rule.condition.replace('PARENT', ref(rule.parent ~ '_checked') | string) if rule.parent else rule.condition %}
        case when {{ condition }} then '{{ rule.reason | replace("'", "''") }}' end
        {%- if not loop.last %},{% endif %}
        {%- endfor %}
    ]::text[], null)
{%- endmacro %}
