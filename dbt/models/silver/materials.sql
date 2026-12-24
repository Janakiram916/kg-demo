with latest as (
    {{ latest_by_id(ref('stg_materials')) }}
)

select
    id,
    nullif(trim(name), '') as name
from latest
