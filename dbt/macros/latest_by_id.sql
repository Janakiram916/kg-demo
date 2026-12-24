{# One row per primary key. Repeated labels are kept: they are a quality issue to show. #}
{% macro latest_by_id(relation) -%}
    select distinct on (id) * from {{ relation }} order by id, _dlt_load_id desc
{%- endmacro %}
