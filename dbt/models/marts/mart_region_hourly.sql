-- Area-level picture, one row per area per local hour: how much of the area is congested.

select
    region,
    hour_start_local,
    min(local_date)                                     as local_date,
    min(local_hour)                                     as local_hour,
    bool_or(is_weekend)                                 as is_weekend,
    count(distinct segment_id)                          as n_segments,
    count(*)                                            as n_readings,
    round(avg(speed_kmh)::numeric, 2)                   as avg_speed_kmh,
    round(avg(jam_factor)::numeric, 2)                  as avg_jam_factor,
    round(avg(is_congested::int)::numeric, 4)           as congested_share,
    count(distinct segment_id) filter (where is_closed) as n_closed_segments
from {{ ref('stg_traffic_readings') }}
group by region, hour_start_local
