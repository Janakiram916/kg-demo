{# Gold must hold exactly the silver rows that meet the contract. Fails if the filter is broken. #}
{% test has_all_good_silver_rows_and_no_others(model, silver) %}
select coalesce(gold.id, passed.id) as id
from {{ model }} as gold
full join (
    select id from {{ silver }} where cardinality(rejection_reasons) = 0
) as passed on gold.id = passed.id
where gold.id is null or passed.id is null
{% endtest %}
