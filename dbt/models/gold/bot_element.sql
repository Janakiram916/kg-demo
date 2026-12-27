select
    elements.id,
    elements.space_id,
    elements.name,
    elements.element_type,
    materials.name as material_name
from {{ ref('elements') }} as elements
left join {{ ref('materials') }} as materials on elements.material_id = materials.id
where cardinality(elements.rejection_reasons) = 0
