select id, site_id, name from {{ ref('buildings_checked') }}
where cardinality(rejection_reasons) = 0
