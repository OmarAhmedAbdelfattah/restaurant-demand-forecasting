{{
    config(
        materialized='incremental',
        unique_key=['order_id', 'line_number'],
        incremental_strategy='delete+insert',
    )
}}

-- One row per order line. Incremental on the latest load: a re-delivered POS file moves the watermark
-- and its orders are rebuilt.

with items as (

    select * from {{ ref('stg_pos__order_items') }}
    {% if is_incremental() %}
        where loaded_at > (select max(t.loaded_at) from {{ this }} as t)
    {% endif %}

)

select
    i.order_id,
    i.line_number,
    o.business_date,
    o.branch_id,
    o.channel,
    i.item_id,
    i.item_family,
    i.qty,
    i.unit_price,
    i.modifier_price,
    i.qty * (i.unit_price + i.modifier_price) as line_revenue,
    i.loaded_at
from items as i
inner join {{ ref('stg_pos__orders') }} as o on i.order_id = o.order_id
