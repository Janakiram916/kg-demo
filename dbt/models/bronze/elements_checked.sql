-- depends_on: {{ ref('spaces_checked') }}
-- depends_on: {{ ref('materials_checked') }}
with latest as (
    {{ latest_by_id(source('bronze', 'elements')) }}
),

cleaned as (
    select
        id::text as id,
        space_id::text as space_id,
        nullif(trim(name), '') as name,
        lower(nullif(trim(element_type), '')) as element_type,
        material_id::text as material_id
    from latest
)

select
    r.*,
    {{ contract_violations('elements') }} as rejection_reasons
from cleaned as r
