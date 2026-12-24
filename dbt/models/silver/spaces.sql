with latest as (
    {{ latest_by_id(ref('stg_spaces')) }}
)

select
    id,
    storey_id,
    nullif(trim(name), '') as name,
    area
from latest
