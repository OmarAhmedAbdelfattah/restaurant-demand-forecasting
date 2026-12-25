select
    b.sales_date,
    b.branch_id,
    br.branch_name,
    br.city,
    b.item_id,
    i.item_name,
    b.family,
    b.actual,
    b.forecast_lgbm,
    b.forecast_naive,
    abs(b.actual - b.forecast_lgbm) as abs_error_lgbm,
    abs(b.actual - b.forecast_naive) as abs_error_naive,
    b.run_id,
    b.trained_at
from {{ source('ml', 'forecast_backtest') }} as b
inner join {{ ref('dim_branches') }} as br on b.branch_id = br.branch_id
inner join {{ ref('dim_items') }} as i on b.item_id = i.item_id
