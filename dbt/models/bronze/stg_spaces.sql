select
    id::integer as id,
    storey_id::integer as storey_id,
    name::text as name,
    area::numeric(8, 2) as area,
    _dlt_load_id
from {{ source('bronze', 'spaces') }}
