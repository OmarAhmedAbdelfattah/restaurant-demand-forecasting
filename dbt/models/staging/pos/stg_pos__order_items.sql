with source as (

    select
        payload,
        _loaded_at::timestamptz as loaded_at,
        row_number() over (partition by payload ->> 'order_id' order by _loaded_at, _source_file) as delivery_rank
    from {{ source('raw', 'pos_orders') }}

),

items as (

    select
        s.payload ->> 'order_id' as order_id,
        i.line_number::integer as line_number,
        i.item,
        s.loaded_at
    from source as s
    cross join lateral jsonb_array_elements(s.payload -> 'items') with ordinality as i (item, line_number)
    where s.delivery_rank = 1

)

select
    order_id,
    line_number,
    item ->> 'item_id' as item_id,
    item ->> 'name' as item_name,
    item ->> 'family' as item_family,
    (item ->> 'qty')::integer as qty,
    (item ->> 'unit_price')::numeric(10, 2) as unit_price,
    jsonb_array_length(item -> 'modifiers') as modifier_count,
    coalesce((
        select sum((m ->> 'price')::numeric) from jsonb_array_elements(item -> 'modifiers') as m
    ), 0)::numeric(10, 2) as modifier_price,
    loaded_at
from items
