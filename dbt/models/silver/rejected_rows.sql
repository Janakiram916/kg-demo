{{ config(materialized='view') }}
{% for table in ['sites', 'buildings', 'storeys', 'spaces', 'materials', 'elements'] %}
select
    '{{ table }}' as table_name,
    id,
    rejection_reasons,
    to_jsonb(r) - 'rejection_reasons' as record
from {{ ref(table) }} as r
where cardinality(rejection_reasons) > 0
{% if not loop.last %}union all{% endif %}
{% endfor %}
