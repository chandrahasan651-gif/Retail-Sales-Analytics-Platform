-- dbt/models/staging/stg_products.sql
-- Staging model: product catalog → cleaned and typed

{{ config(materialized = 'table') }}

with source as (
    select * from {{ source('raw', 'products') }}
),

cleaned as (
    select
        product_id,
        product_name,
        category,
        brand,
        cast(unit_price  as numeric(10,2))  as unit_price,
        cast(cost_price  as numeric(10,2))  as cost_price,
        round(
            (cast(unit_price as numeric) - cast(cost_price as numeric))
            / nullif(cast(unit_price as numeric), 0), 4
        )                                   as gross_margin_pct,
        cast(is_active as boolean)          as is_active,
        current_timestamp                   as _loaded_at
    from source
    where product_id is not null
)

select * from cleaned
