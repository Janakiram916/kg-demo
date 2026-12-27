select id, building_id, name, elevation
from {{ ref('storeys') }}
where cardinality(rejection_reasons) = 0
