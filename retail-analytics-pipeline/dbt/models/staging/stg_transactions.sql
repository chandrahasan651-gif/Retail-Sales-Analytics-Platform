-- dbt/models/staging/stg_transactions.sql
-- Staging model: raw POS transactions → cleaned, typed, validated

{{ config(
    materialized = 'incremental',
    unique_key   = 'transaction_id',
    on_schema_change = 'sync_all_columns'
) }}

with source as (
    select * from {{ source('raw', 'transactions') }}

    {% if is_incremental() %}
    -- Only process new records since last run
    where date > (select max(date) from {{ this }})
    {% endif %}
),

cleaned as (
    select
        transaction_id,
        store_id,
        product_id,
        category,
        cast(date as date)                          as date,
        cast(timestamp as timestamp)                as transaction_ts,

        cast(quantity as integer)                   as quantity,
        cast(unit_price as numeric(10,2))           as unit_price,
        cast(discount_pct as numeric(5,4))          as discount_pct,
        cast(revenue as numeric(12,2))              as revenue,
        cast(cost as numeric(12,2))                 as cost,
        round(revenue - cost, 2)                    as gross_margin,

        payment_method,
        cast(is_return as boolean)                  as is_return,
        region,

        -- Data quality flags
        transaction_id is not null                  as dq_has_id,
        revenue is not null and revenue != 0        as dq_has_revenue,
        store_id is not null                        as dq_has_store,
        product_id is not null                      as dq_has_product,

        -- Derived time dimensions
        extract(year  from cast(date as date))      as year,
        extract(month from cast(date as date))      as month,
        extract(week  from cast(date as date))      as week_of_year,
        extract(dow   from cast(date as date))      as day_of_week,
        case
            when extract(dow from cast(date as date)) in (0, 6) then true
            else false
        end                                         as is_weekend,

        current_timestamp                           as _loaded_at

    from source
    where transaction_id is not null
),

validated as (
    select *
    from cleaned
    where dq_has_id
      and dq_has_revenue
      and dq_has_store
      and quantity != 0
)

select * from validated
