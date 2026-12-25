with latest as (
    {{ latest_by_id(source('bronze', 'materials')) }}
),

cleaned as (
    select
        id::uuid as id,
        nullif(trim(name), '') as name
    from latest
)

select
    r.*,
    {{ contract_violations('materials') }} as rejection_reasons
from cleaned as r
