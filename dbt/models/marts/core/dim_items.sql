with lines as (

    select * from {{ ref('stg_pos__order_items') }}

),

prices as (

    select
        item_id,
        percentile_cont(0.5) within group (order by unit_price) as median_unit_price
    from lines
    group by item_id

),

latest as (

    select distinct on (item_id)
        item_id,
        item_name,
        item_family
    from lines
    order by item_id asc, loaded_at desc

)

select
    l.item_id,
    l.item_name,
    l.item_family,
    p.median_unit_price
from latest as l
inner join prices as p on l.item_id = p.item_id
