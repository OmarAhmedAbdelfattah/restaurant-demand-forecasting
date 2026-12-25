-- One row per health check. Feeds the status board on the Pipeline Health page.

with as_of as (

    select max(sales_date) as as_of_date from {{ ref('fct_sales_daily') }}

),

freshness as (

    select
        'freshness' as check_group,
        'source_freshness:' || source_name as check_name,
        source_name as subject,
        freshness_status as status,
        hours_since_last_load::text || ' h since last load' as detail,
        last_successful_load_at as observed_at
    from {{ ref('obs_source_freshness') }}

),

volume as (

    select
        'volume' as check_group,
        'ingestion_volume:' || source_name as check_name,
        source_name as subject,
        case volume_status
            when 'failed_load' then 'error'
            when 'low_volume' then 'warn'
            when 'high_volume' then 'warn'
            else 'ok'
        end as status,
        coalesce(rows_loaded, 0)::text || ' rows on ' || file_date::text
        || coalesce(' (x' || volume_ratio::text || ' vs 7-day avg)', '') as detail,
        loaded_at as observed_at
    from (
        select
            *,
            row_number() over (partition by source_name order by file_date desc) as rn
        from {{ ref('obs_ingestion_volume') }}
        -- API responses are monthly or yearly; only the daily POS export has a volume to compare
        where source_name = 'pos_orders'
    ) as v
    where rn = 1

),

last_run as (

    select *
    from {{ ref('obs_dbt_invocations') }}
    where dbt_command = 'build'
    order by started_at desc
    limit 1

),

transformation as (

    select
        'transformation' as check_group,
        'dbt_last_run' as check_name,
        'dbt' as subject,
        case run_status when 'failed' then 'error' when 'warning' then 'warn' else 'ok' end as status,
        nodes_built::text || ' nodes, ' || tests_passed::text || '/' || tests_run::text
        || ' tests passed in ' || duration_seconds::text || ' s' as detail,
        finished_at as observed_at
    from last_run

),

forecast as (

    -- the model has to beat the seasonal-naive baseline on the backtest to be worth running
    select
        'forecast' as check_group,
        'forecast_vs_naive_wape' as check_name,
        'lightgbm' as subject,
        case
            when sum(abs_error_lgbm) > sum(abs_error_naive) then 'error'
            when sum(abs_error_lgbm) > 0.95 * sum(abs_error_naive) then 'warn'
            else 'ok'
        end as status,
        'WAPE ' || round(sum(abs_error_lgbm) / nullif(sum(actual), 0), 3)::text || ' vs naive '
        || round(sum(abs_error_naive) / nullif(sum(actual), 0), 3)::text as detail,
        max(trained_at) as observed_at
    from {{ ref('fct_forecast_backtest') }}

),

data_quality as (

    select
        'data_quality' as check_group,
        'dq:' || s.issue_type as check_name,
        s.issue_type as subject,
        -- history stays visible in the DQ model; only issues seen in the last week of data warn
        case
            when s.last_seen > a.as_of_date - 7 then 'warn'
            else 'ok'
        end as status,
        s.affected::text || ' affected, last on ' || s.last_seen::text as detail,
        now() as observed_at
    from {{ ref('dq_issue_summary') }} as s
    cross join as_of as a

)

select * from freshness
union all
select * from volume
union all
select * from transformation
union all
select * from forecast
union all
select * from data_quality
