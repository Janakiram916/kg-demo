select id, building_id, name, elevation from {{ ref('storeys') }}
