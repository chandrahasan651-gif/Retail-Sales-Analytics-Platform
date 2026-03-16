-- dbt/models/marts/mart_product_performance.sql
-- Product performance mart — top sellers, margin leaders, fast movers

{{ config(materialized = 'table') }}

with product_txns as (
    select
        t.product_id,
        p.product_name,
        p.category,
        p.brand,
        p.unit_price,
        p.gross_margin_pct                          as catalog_margin_pct,
        count(t.transaction_id)                     as n_transactions,
        sum(case when not t.is_return
                 then t.quantity else 0 end)        as units_sold,
        sum(case when is_return
                 then abs(t.quantity) else 0 end)   as units_returned,
        sum(case when not t.is_return
                 then t.revenue else 0 end)         as total_revenue,
        sum(t.gross_margin)                         as total_margin,
        avg(t.discount_pct)                         as avg_discount_pct,
        count(distinct t.store_id)                  as stores_sold_in,
        count(distinct t.date)                      as days_with_sales,
        min(t.date)                                 as first_sale_date,
        max(t.date)                                 as last_sale_date
    from {{ ref('stg_transactions') }}    t
    left join {{ ref('stg_products') }}  p using (product_id)
    group by 1, 2, 3, 4, 5, 6
),

ranked as (
    select
        *,
        units_sold - units_returned                         as net_units,
        round(total_revenue / nullif(units_sold, 0), 2)    as revenue_per_unit,
        round(units_returned / nullif(units_sold, 0) * 100, 2)
                                                            as return_rate_pct,
        round(total_margin / nullif(total_revenue, 0) * 100, 2)
                                                            as actual_margin_pct,
        rank() over (order by total_revenue desc)           as revenue_rank,
        rank() over (order by units_sold desc)              as units_rank,
        rank() over (
            partition by category
            order by total_revenue desc
        )                                                   as category_revenue_rank,
        current_timestamp                                   as _updated_at
    from product_txns
)

select * from ranked
