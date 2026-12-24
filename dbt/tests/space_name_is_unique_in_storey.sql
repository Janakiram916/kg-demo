{{ config(severity='warn') }}
select storey_id, name, count(*) as spaces
from {{ ref('spaces') }}
where storey_id is not null and name is not null
group by storey_id, name
having count(*) > 1
