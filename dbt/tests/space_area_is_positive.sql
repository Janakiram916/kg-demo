{{ config(severity='warn') }}
select id, area from {{ ref('spaces') }} where area <= 0
