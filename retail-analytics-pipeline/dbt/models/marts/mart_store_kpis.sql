-- dbt/models/marts/mart_store_kpis.sql
-- Store-level KPI mart for regional dashboards

{{ config(materialized = 'table') }}

with store_summary as (
    select
        store_id,
        region,
        min(date)                               as first_sale_date,
        max(date)                               as last_sale_date,
        count(distinct date)                    as active_days,
        count(transaction_id)                   as total_transactions,
        sum(case when not is_return
                 then revenue else 0 end)       as total_revenue,
        sum(case when is_return
                 then abs(revenue) else 0 end)  as total_returns,
        sum(gross_margin)                       as total_gross_margin,
        avg(case when not is_return
                 then revenue end)              as avg_basket_value,
        count(distinct product_id)              as unique_products_sold,
        count(distinct category)                as categories_covered
    from {{ ref('stg_transactions') }}
    group by 1, 2
),

final as (
    select
        store_id,
        region,
        first_sale_date,
        last_sale_date,
        active_days,
        total_transactions,
        total_revenue,
        total_returns,
        total_revenue - total_returns           as net_revenue,
        total_gross_margin,
        avg_basket_value,
        unique_products_sold,
        categories_covered,
        round(total_revenue / nullif(active_days, 0), 2)
                                                as avg_daily_revenue,
        round(total_gross_margin / nullif(total_revenue, 0) * 100, 2)
                                                as gross_margin_pct,
        round(total_returns / nullif(total_revenue, 0) * 100, 2)
                                                as return_rate_pct,
        current_timestamp                       as _updated_at
    from store_summary
)

select * from final
