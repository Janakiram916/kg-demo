select id, building_id, name, elevation from {{ ref('storeys_checked') }}
where cardinality(rejection_reasons) = 0
