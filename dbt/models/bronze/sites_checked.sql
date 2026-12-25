with latest as (
    {{ latest_by_id(source('bronze', 'sites')) }}
),

cleaned as (
    select
        id::text as id,
        nullif(trim(name), '') as name,
        nullif(trim(city), '') as city
    from latest
)

select
    r.*,
    {{ contract_violations('sites') }} as rejection_reasons
from cleaned as r
