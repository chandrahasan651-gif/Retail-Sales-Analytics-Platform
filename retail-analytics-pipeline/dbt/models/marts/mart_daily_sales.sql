-- dbt/models/marts/mart_daily_sales.sql
-- Daily sales mart — primary KPI table for Power BI dashboards

{{ config(
    materialized = 'table',
    sort          = 'date',
    dist          = 'date'
) }}

with daily_txns as (
    select
        date,
        region,
        category,
        count(transaction_id)                   as n_transactions,
        sum(case when not is_return
                 then quantity else 0 end)      as units_sold,
        sum(case when not is_return
                 then revenue else 0 end)       as gross_revenue,
        sum(case when is_return
                 then abs(revenue) else 0 end)  as return_value,
        sum(gross_margin)                       as total_margin,
        avg(case when not is_return
                 then revenue end)              as avg_basket_value,
        count(distinct store_id)                as active_stores,
        count(distinct product_id)              as unique_products
    from {{ ref('stg_transactions') }}
    group by 1, 2, 3
),

with_derived as (
    select
        *,
        gross_revenue - return_value            as net_revenue,
        round(
            return_value / nullif(gross_revenue, 0) * 100, 2
        )                                       as return_rate_pct,
        round(
            total_margin / nullif(gross_revenue - return_value, 0) * 100, 2
        )                                       as margin_pct,
        -- 7-day rolling average (window function)
        avg(gross_revenue) over (
            partition by region, category
            order by date
            rows between 6 preceding and current row
        )                                       as revenue_7d_avg,
        -- WoW growth %
        lag(gross_revenue, 7) over (
            partition by region, category
            order by date
        )                                       as revenue_prev_7d,
        -- MoM growth %
        lag(gross_revenue, 30) over (
            partition by region, category
            order by date
        )                                       as revenue_prev_30d
    from daily_txns
),

final as (
    select
        *,
        round(
            (gross_revenue - revenue_prev_7d)
            / nullif(revenue_prev_7d, 0) * 100, 2
        )                                       as wow_growth_pct,
        round(
            (gross_revenue - revenue_prev_30d)
            / nullif(revenue_prev_30d, 0) * 100, 2
        )                                       as mom_growth_pct,
        current_timestamp                       as _updated_at
    from with_derived
)

select * from final
