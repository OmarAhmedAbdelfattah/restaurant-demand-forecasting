-- lag_7 on a day must equal the units sold 7 days earlier; a shorter lag would leak the target.

select
    f.sales_date,
    f.branch_id,
    f.item_id,
    f.lag_7,
    s.qty
from {{ ref('ml_features') }} as f
inner join {{ ref('fct_sales_daily') }} as s
    on f.branch_id = s.branch_id and f.item_id = s.item_id and s.sales_date = f.sales_date - 7
where not s.is_data_gap and f.lag_7 is distinct from s.qty
