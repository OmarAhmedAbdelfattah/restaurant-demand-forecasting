-- Units and revenue in the daily grid add up to the order lines.

with lines as (

    select
        sum(qty) as qty,
        sum(line_revenue) as revenue
    from {{ ref('fct_order_lines') }}

),

grid as (

    select
        sum(qty) as qty,
        sum(revenue) as revenue
    from {{ ref('fct_sales_daily') }}

)

select
    l.qty as line_qty,
    g.qty as grid_qty,
    l.revenue as line_revenue,
    g.revenue as grid_revenue
from lines as l
cross join grid as g
where l.qty <> g.qty or l.revenue <> g.revenue
