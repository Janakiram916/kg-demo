select id, name from {{ ref('materials_checked') }}
where cardinality(rejection_reasons) = 0
