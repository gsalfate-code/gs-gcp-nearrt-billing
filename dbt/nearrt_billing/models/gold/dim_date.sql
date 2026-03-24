-- dim_date: time dimension generated from record_opening_time in silver
-- Granularity: minute — matches the 15-min pipeline cycle
-- id_date: INTEGER key in format YYYYMMDDHHmi

with dates as (
    select distinct
        record_opening_time
    from {{ ref('stg_cdr') }}
    where record_opening_time is not null
),

final as (
    select
        cast(format_timestamp('%Y%m%d%H%M', record_opening_time) as int64)  as id_date,
        record_opening_time                                                  as full_datetime,
        date(record_opening_time)                                            as date,
        extract(year    from record_opening_time)                            as year,
        extract(month   from record_opening_time)                            as month,
        extract(day     from record_opening_time)                            as day,
        extract(hour    from record_opening_time)                            as hour,
        extract(minute  from record_opening_time)                            as minute,
        format_timestamp('%A', record_opening_time)                          as day_of_week,
        case
            when extract(hour from record_opening_time) between 8 and 19
            and format_timestamp('%A', record_opening_time)
                not in ('Sunday')
            then true
            else false
        end                                                                  as is_business_hour,
        case
            when extract(hour from record_opening_time) between 0  and 5  then 'Dawn'
            when extract(hour from record_opening_time) between 6  and 11 then 'Morning'
            when extract(hour from record_opening_time) between 12 and 17 then 'Afternoon'
            when extract(hour from record_opening_time) between 18 and 23 then 'Night'
        end                                                                  as traffic_band
    from dates
)

select * from final
