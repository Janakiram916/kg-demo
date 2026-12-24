with latest as (
    {{ latest_by_id(ref('stg_sites')) }}
)

select
    id,
    nullif(trim(name), '') as name,
    nullif(trim(city), '') as city
from latest
