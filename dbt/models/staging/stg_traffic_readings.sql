-- One row per segment per reading, with Hanoi local-time columns added.
-- Everything downstream reads this view, never the raw table.

with source as (
    select * from {{ source('raw', 'traffic_readings') }}
),

renamed as (
    select
        segment_id,
        region,
        ts                                                   as reading_at_utc,
        (ts at time zone '{{ var("local_tz") }}')            as reading_at_local,
        speed_kmh::double precision                          as speed_kmh,
        free_flow_speed_kmh::double precision                as free_flow_speed_kmh,
        congestion_ratio::double precision                   as congestion_ratio,
        jam_factor::double precision                         as jam_factor,
        source_jam_factor::double precision                  as source_jam_factor,
        confidence::double precision                         as confidence,
        is_closed
    from source
)

select
    *,
    date_trunc('hour', reading_at_local)                     as hour_start_local,
    reading_at_local::date                                   as local_date,
    extract(hour from reading_at_local)::int                 as local_hour,
    extract(isodow from reading_at_local)::int               as iso_weekday,   -- 1 = Monday ... 7 = Sunday
    extract(isodow from reading_at_local) >= 6               as is_weekend,
    jam_factor >= {{ var("congested_jam_factor") }}          as is_congested
from renamed
