-- Backtest accuracy per branch, item family and model. WAPE = sum |error| / sum actual (robust to the many
-- low-volume days); MAPE = mean |error| / actual over days with sales, reported because people ask for it.

with errors as (

    select
        branch_id,
        branch_name,
        family,
        'lightgbm' as model_name,
        actual,
        abs_error_lgbm as abs_error
    from {{ ref('fct_forecast_backtest') }}
    union all
    select
        branch_id,
        branch_name,
        family,
        'seasonal_naive' as model_name,
        actual,
        abs_error_naive as abs_error
    from {{ ref('fct_forecast_backtest') }}

)

select
    branch_id,
    branch_name,
    family,
    model_name,
    count(*) as day_count,
    sum(actual) as actual_units,
    round(sum(abs_error) / nullif(sum(actual), 0), 4) as wape,
    round(avg(abs_error / actual) filter (where actual > 0), 4) as mape
from errors
group by branch_id, branch_name, family, model_name
