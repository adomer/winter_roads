-- The same forecast is collected several times, so keep each issue once per day.
select
    dt,
    pass_id,
    issued_at,
    valid_hour,
    snowfall_mm / 25.4         as snowfall_in,
    precipitation_mm / 25.4    as precipitation_in,
    precipitation_probability,
    temperature_c * 9 / 5 + 32 as temperature_f,
    wind_gust_kmh / 1.609344   as wind_gust_mph,
    snow_level_m * 3.28084     as snow_level_ft
from {{ source('lake', 'weather') }}
{{ daily_filter() }}
qualify row_number() over (
    partition by dt, pass_id, issued_at, valid_hour
    order by observed_at
) = 1
