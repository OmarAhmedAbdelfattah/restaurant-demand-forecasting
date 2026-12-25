select
    f.sales_date,
    f.branch_id,
    br.branch_name,
    br.city,
    f.item_id,
    i.item_name,
    f.family,
    f.forecast_lgbm,
    f.forecast_naive,
    f.run_id,
    f.trained_at
from {{ source('ml', 'forecast_future') }} as f
inner join {{ ref('dim_branches') }} as br on f.branch_id = br.branch_id
inner join {{ ref('dim_items') }} as i on f.item_id = i.item_id
