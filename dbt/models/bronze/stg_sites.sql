select
    id::integer as id,
    name::text as name,
    city::text as city,
    _dlt_load_id
from {{ source('bronze', 'sites') }}
