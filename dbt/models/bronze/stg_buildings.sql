select
    id::integer as id,
    site_id::integer as site_id,
    name::text as name,
    _dlt_load_id
from {{ source('bronze', 'buildings') }}
