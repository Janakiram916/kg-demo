select id, name, city from {{ ref('sites_checked') }}
where cardinality(rejection_reasons) = 0
