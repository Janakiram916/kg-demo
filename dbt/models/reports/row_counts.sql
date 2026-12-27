{% for table in ['sites', 'buildings', 'storeys', 'spaces', 'elements'] %}
select
    '{{ table }}' as table_name,
    count(*) as total,
    count(*) filter (where cardinality(rejection_reasons) = 0) as published,
    count(*) filter (where cardinality(rejection_reasons) > 0) as rejected
from {{ ref(table) }}
{% if not loop.last %}union all{% endif %}
{% endfor %}
