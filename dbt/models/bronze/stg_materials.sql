select
    id::integer as id,
    name::text as name,
    _dlt_load_id
from {{ source('bronze', 'materials') }}
