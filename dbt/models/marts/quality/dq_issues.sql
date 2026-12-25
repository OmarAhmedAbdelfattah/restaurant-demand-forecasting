-- Source data issues: missing POS exports (a trading branch with no orders for a day) and unit prices far
-- above the item's median (a keying error at the till).

select
    'branch_outage' as issue_type,
    branch_id || '|' || sales_date as entity_key,
    sales_date as issue_date
from {{ ref('fct_sales_daily') }}
where is_data_gap
group by branch_id, sales_date
union all
select distinct
    'price_anomaly' as issue_type,
    l.branch_id || '|' || l.item_id || '|' || l.business_date as entity_key,
    l.business_date as issue_date
from {{ ref('fct_order_lines') }} as l
inner join {{ ref('dim_items') }} as i on l.item_id = i.item_id
where l.unit_price > {{ var('price_anomaly_factor') }} * i.median_unit_price
