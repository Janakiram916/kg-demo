select
    id::integer as id,
    space_id::integer as space_id,
    name::text as name,
    element_type::text as element_type,
    material_id::integer as material_id,
    _dlt_load_id
from {{ source('bronze', 'elements') }}
