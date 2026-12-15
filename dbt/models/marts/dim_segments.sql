-- One row per road segment: where it is and what is normal for it.

select
    segment_id,
    -- a few segments appear in two areas; keep the area they are seen in most
    mode() within group (order by region)                        as region,
    min(reading_at_utc)                                          as first_seen_at_utc,
    max(reading_at_utc)                                          as last_seen_at_utc,
    count(*)                                                     as n_readings,
    percentile_cont(0.5) within group (order by free_flow_speed_kmh) as typical_free_flow_kmh,
    round(avg(speed_kmh)::numeric, 2)                            as avg_speed_kmh,
    round(avg(jam_factor)::numeric, 2)                           as avg_jam_factor,
    count(*) filter (where is_closed)                            as n_closed_readings
from {{ ref('stg_traffic_readings') }}
group by segment_id
