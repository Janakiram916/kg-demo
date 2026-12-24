select id, site_id, name from {{ ref('buildings') }}
