select id, storey_id, name, area from {{ ref('spaces_checked') }}
where cardinality(rejection_reasons) = 0
