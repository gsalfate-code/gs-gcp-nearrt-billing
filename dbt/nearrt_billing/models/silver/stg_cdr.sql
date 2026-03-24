-- Silver layer: clean, validate and cast fields from bronze.cdr_raw
-- Discards records missing critical fields: record_opening_time, calling_party_number, record_type
-- Adds data_volume_gb as a business transformation from data_volume_mb

with source as (
    select * from {{ source('bronze', 'cdr_raw') }}
),

cleaned as (
    select
        record_sequence_number,
        cast(record_opening_time as timestamp)          as record_opening_time,
        trim(calling_party_number)                      as calling_party_number,
        trim(called_party_number)                       as called_party_number,
        upper(trim(customer_segment))                   as customer_segment,
        upper(trim(subscription_type))                  as subscription_type,
        upper(trim(record_type))                        as record_type,
        upper(trim(call_direction))                     as call_direction,
        upper(trim(network_type))                       as network_type,
        trim(serving_location)                          as serving_location,
        cast(cell_latitude as float64)                  as cell_latitude,
        cast(cell_longitude as float64)                 as cell_longitude,
        trim(destination_location)                      as destination_location,
        trim(destination_region)                        as destination_region,
        upper(trim(destination_country_code))           as destination_country_code,
        cast(call_duration as int64)                    as call_duration,
        cast(data_volume_mb as float64)                 as data_volume_mb,
        round(cast(data_volume_mb as float64) / 1024, 4) as data_volume_gb,
        cast(charge_amount as int64)                    as charge_amount,
        cast(account_balance_before as int64)           as account_balance_before,
        cast(account_balance_after as int64)            as account_balance_after,
        cast(data_bundle_remaining as float64)          as data_bundle_remaining,
        upper(trim(billing_alert_code))                 as billing_alert_code,
        upper(trim(radio_access_technology))            as radio_access_technology

    from source
    where
        record_opening_time is not null
        and calling_party_number is not null
        and record_type is not null
)

select * from cleaned