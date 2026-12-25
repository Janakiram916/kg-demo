-- depends_on: {{ ref('buildings_checked') }}
with latest as (
    {{ latest_by_id(source('bronze', 'storeys')) }}
),

cleaned as (
    select
        id::text as id,
        building_id::text as building_id,
        nullif(trim(name), '') as name,
        elevation::numeric(6, 2) as elevation
    from latest
)

select
    r.*,
    {{ contract_violations('storeys') }} as rejection_reasons
from cleaned as r
