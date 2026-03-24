-- fct_cdr: fact table at maximum granularity — one row per CDR event
-- Kimball standard: only FK and metrics, no descriptive attributes
-- Incremental model — appends new records on each pipeline run

{{
    config(
        materialized='incremental',
        incremental_strategy='insert_overwrite',
        partition_by={
            'field': 'event_date',
            'data_type': 'date',
            'granularity': 'day'
        }
    )
}}

with stg as (
    select * from {{ ref('stg_cdr') }}
    {% if is_incremental() %}
        where record_opening_time > (
            select max(record_opening_time) from {{ this }}
        )
    {% endif %}
),

dim_c as (select * from {{ ref('dim_customer') }}),
dim_d as (select * from {{ ref('dim_date') }}),
dim_l as (select * from {{ ref('dim_location') }}),
dim_n as (select * from {{ ref('dim_network') }}),

final as (
    select
        dc.id_customer,
        dd.id_date,
        dl.id_location,
        dn.id_network,
        date(stg.record_opening_time)                       as event_date,
        stg.charge_amount,
        stg.call_duration,
        stg.data_volume_mb,
        stg.data_volume_gb,
        stg.account_balance_before,
        stg.account_balance_after,
        stg.data_bundle_remaining,
        stg.radio_access_technology,
        case
            when stg.billing_alert_code is not null then true
            else false
        end                                                 as has_alert,
        stg.billing_alert_code
    from stg
        left join dim_c as dc
            on stg.calling_party_number = dc.calling_party_number
            and stg.call_direction = 'ORIGINATING'
        left join dim_d as dd
            on cast(format_timestamp('%Y%m%d%H%M', timestamp_trunc(stg.record_opening_time, minute)) as int64) = dd.id_date
        left join dim_l as dl
            on coalesce(stg.serving_location, '')          = coalesce(dl.serving_location, '')
            and coalesce(stg.destination_location, '')     = coalesce(dl.destination_location, '')
            and coalesce(stg.destination_country_code, '') = coalesce(dl.destination_country_code, '')
        left join dim_n as dn
            on coalesce(stg.record_type, '')               = coalesce(dn.record_type, '')
            and coalesce(stg.call_direction, '')           = coalesce(dn.call_direction, '')
            and coalesce(stg.network_type, '')             = coalesce(dn.network_type, '')
)

select * from final