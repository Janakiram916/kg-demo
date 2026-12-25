{% for table in ['sites', 'buildings', 'storeys', 'spaces', 'materials', 'elements'] %}
select '{{ table }}' as table_name
where (select count(distinct id) from {{ source('bronze', table) }})
    <> (select count(*) from {{ ref(table) }})
    + (select count(*) from {{ ref('rejected_rows') }} where table_name = '{{ table }}')
{% if not loop.last %}union all{% endif %}
{% endfor %}
