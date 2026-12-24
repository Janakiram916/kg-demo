with latest as (
    {{ latest_by_id(ref('stg_buildings')) }}
)

select
    id,
    site_id,
    nullif(trim(name), '') as name
from latest
