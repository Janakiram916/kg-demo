-- depends_on: {{ ref('storeys_checked') }}
with latest as (
    {{ latest_by_id(source('bronze', 'spaces')) }}
),

cleaned as (
    select
        id::uuid as id,
        storey_id::uuid as storey_id,
        nullif(trim(name), '') as name,
        area::numeric(8, 2) as area
    from latest
)

select
    r.*,
    {{ contract_violations('spaces') }} as rejection_reasons
from cleaned as r
