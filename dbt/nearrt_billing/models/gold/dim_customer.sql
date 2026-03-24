-- dim_customer: unique customers identified by their MSISDN
-- Only ORIGINATING traffic is considered — these are our telco's own subscribers
-- SCD Type 1 — subscription_type may change, we keep the latest value
-- id_customer: INTEGER surrogate key generated with ROW_NUMBER() — Kimball standard

with customers as (
    select distinct
        calling_party_number,
        customer_segment,
        subscription_type
    from {{ ref('stg_cdr') }}
    where call_direction = 'ORIGINATING'
),

final as (
    select
        row_number() over (order by calling_party_number)   as id_customer,
        calling_party_number,
        customer_segment,
        subscription_type
    from customers
)

select * from final