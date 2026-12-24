with latest as (
    {{ latest_by_id(ref('stg_storeys')) }}
)

select
    id,
    building_id,
    nullif(trim(name), '') as name,
    elevation
from latest
