select id, storey_id, name, area from {{ ref('spaces') }}
