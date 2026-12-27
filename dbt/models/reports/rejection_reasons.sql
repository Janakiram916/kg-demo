select
    table_name,
    id,
    unnest(rejection_reasons) as problem
from {{ ref('rejected_rows') }}
