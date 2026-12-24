select
    id::integer as id,
    building_id::integer as building_id,
    name::text as name,
    elevation::numeric(6, 2) as elevation,
    _dlt_load_id
from {{ source('bronze', 'storeys') }}
