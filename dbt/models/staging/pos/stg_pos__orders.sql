-- One row per order. The business day ends at 04:00, so late-night (Ramadan suhoor) orders belong to the
-- day the shift started; the same order id re-sent in a later file is kept once.

with source as (

    select
        payload,
        _source_file,
        _loaded_at::timestamptz as loaded_at,
        row_number() over (partition by payload ->> 'order_id' order by _loaded_at, _source_file) as delivery_rank
    from {{ source('raw', 'pos_orders') }}

)

select
    payload ->> 'order_id' as order_id,
    payload -> 'branch' ->> 'id' as branch_id,
    payload -> 'branch' ->> 'name' as branch_name,
    payload -> 'branch' ->> 'city' as city,
    payload ->> 'channel' as channel,
    (payload ->> 'created_at')::timestamp as created_at,
    ((payload ->> 'created_at')::timestamp - {{ var('business_day_cutoff_hour') }} * interval '1 hour')::date
        as business_date,
    payload -> 'payment' ->> 'method' as payment_method,
    (payload -> 'payment' ->> 'delivery_fee')::numeric(10, 2) as delivery_fee,
    jsonb_array_length(payload -> 'items') as item_lines,
    _source_file as source_file,
    loaded_at
from source
where delivery_rank = 1
