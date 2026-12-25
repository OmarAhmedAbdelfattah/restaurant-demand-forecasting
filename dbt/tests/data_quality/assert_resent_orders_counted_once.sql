-- Orders re-sent in a later POS file are counted once: one staged order per distinct order id in raw.

select
    (select count(distinct payload ->> 'order_id') from {{ source('raw', 'pos_orders') }}) as distinct_raw,
    (select count(*) from {{ ref('stg_pos__orders') }}) as staged
where
    (select count(distinct payload ->> 'order_id') from {{ source('raw', 'pos_orders') }})
    <> (select count(*) from {{ ref('stg_pos__orders') }})
