-- Complete branch x item x day grid: a day with no sales is a zero, not a missing row, so lags and
-- rolling means line up. A branch-day with no orders at all is a missing export, not zero demand.

with bounds as (

    select
        min(business_date) as first_date,
        max(business_date) as last_date
    from {{ ref('fct_order_lines') }}

),

grid as (

    select
        b.branch_id,
        b.city,
        i.item_id,
        i.item_family,
        d.first_date + n as sales_date
    from bounds as d
    cross join generate_series(0, d.last_date - d.first_date) as n
    cross join {{ ref('dim_branches') }} as b
    cross join {{ ref('dim_items') }} as i

),

sales as (

    select
        business_date,
        branch_id,
        item_id,
        sum(qty) as qty,
        sum(qty) filter (where channel = 'delivery') as qty_delivery,
        sum(line_revenue) as revenue,
        count(distinct order_id) as orders
    from {{ ref('fct_order_lines') }}
    group by business_date, branch_id, item_id

),

branch_days as (

    select
        business_date,
        branch_id
    from {{ ref('fct_order_lines') }}
    group by business_date, branch_id

)

select
    g.sales_date,
    g.branch_id,
    g.city,
    g.item_id,
    g.item_family,
    coalesce(s.qty, 0) as qty,
    coalesce(s.qty_delivery, 0) as qty_delivery,
    coalesce(s.revenue, 0) as revenue,
    coalesce(s.orders, 0) as orders_with_item,
    bd.branch_id is null as is_data_gap
from grid as g
left join sales as s on g.sales_date = s.business_date and g.branch_id = s.branch_id and g.item_id = s.item_id
left join branch_days as bd on g.sales_date = bd.business_date and g.branch_id = bd.branch_id
