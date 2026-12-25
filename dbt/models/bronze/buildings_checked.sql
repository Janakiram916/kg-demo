-- depends_on: {{ ref('sites_checked') }}
with latest as (
    {{ latest_by_id(source('bronze', 'buildings')) }}
),

cleaned as (
    select
        id::uuid as id,
        site_id::uuid as site_id,
        nullif(trim(name), '') as name
    from latest
)

select
    r.*,
    {{ contract_violations('buildings') }} as rejection_reasons
from cleaned as r
