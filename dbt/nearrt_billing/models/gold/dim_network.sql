-- dim_network: unique combinations of network attributes
-- radio_access_technology excluded — it varies per event, not per network type
-- id_network: INTEGER surrogate key generated with ROW_NUMBER()

with networks as (
    select distinct
        record_type,
        call_direction,
        network_type
    from {{ ref('stg_cdr') }}
),

final as (
    select
        row_number() over (
            order by record_type, call_direction, network_type
        )               as id_network,
        record_type,
        call_direction,
        network_type
    from networks
)

select * from final