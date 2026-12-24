{# Use the layer name (bronze, silver, gold) as is, instead of dbt's default public_<layer>. #}
{% macro generate_schema_name(custom_schema_name, node) -%}
    {{ custom_schema_name or target.schema }}
{%- endmacro %}
