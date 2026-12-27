select id, site_id, name
from {{ ref('buildings') }}
where cardinality(rejection_reasons) = 0
