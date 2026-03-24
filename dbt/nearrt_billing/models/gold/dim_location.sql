-- dim_location: unique combinations of origin and destination location
-- Includes geo coordinates for Looker Studio map visualization
-- is_international: true when destination_country_code is not CL
-- id_location: INTEGER surrogate key generated with ROW_NUMBER()

with locations as (
    select distinct
        serving_location,
        cell_latitude,
        cell_longitude,
        destination_location,
        destination_region,
        destination_country_code
    from {{ ref('stg_cdr') }}
),

final as (
    select
        row_number() over (
            order by serving_location, destination_country_code
        )                                                       as id_location,
        serving_location,
        cell_latitude,
        cell_longitude,
        destination_location,
        destination_region,
        destination_country_code,
        case
            when destination_country_code != 'CL' then true
            else false
        end                                                     as is_international
    from locations
)

select * from final
