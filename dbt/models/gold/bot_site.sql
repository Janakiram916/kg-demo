select id, name
from {{ ref('sites') }}
where cardinality(rejection_reasons) = 0
