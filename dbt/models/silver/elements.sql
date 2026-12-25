select id, space_id, name, element_type, material_id from {{ ref('elements_checked') }}
where cardinality(rejection_reasons) = 0
