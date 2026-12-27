select id, storey_id, name, area
from {{ ref('spaces') }}
where cardinality(rejection_reasons) = 0
