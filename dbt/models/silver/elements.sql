with latest as (
    {{ latest_by_id(ref('stg_elements')) }}
)

select
    id,
    space_id,
    nullif(trim(name), '') as name,
    lower(nullif(trim(element_type), '')) as element_type,
    material_id
from latest
