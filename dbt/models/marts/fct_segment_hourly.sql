-- One row per segment per local hour that has data.
-- The base table for analysis and for the forecasting model (hourly target: avg speed / jam factor).

with hourly as (
    select
        segment_id,
        hour_start_local,
        min(local_date)                                  as local_date,
        min(local_hour)                                  as local_hour,
        bool_or(is_weekend)                              as is_weekend,
        count(*)                                         as n_readings,
        avg(speed_kmh)                                   as avg_speed_kmh,
        min(speed_kmh)                                   as min_speed_kmh,
        avg(free_flow_speed_kmh)                         as avg_free_flow_kmh,
        avg(congestion_ratio)                            as avg_congestion_ratio,
        avg(jam_factor)                                  as avg_jam_factor,
        max(jam_factor)                                  as max_jam_factor,
        avg(source_jam_factor)                           as avg_source_jam_factor,
        count(*) filter (where is_closed)                as n_closed_readings
    from {{ ref('stg_traffic_readings') }}
    group by segment_id, hour_start_local
)

select
    h.segment_id,
    s.region,
    h.hour_start_local,
    h.local_date,
    h.local_hour,
    h.is_weekend,
    h.n_readings,
    round(h.avg_speed_kmh::numeric, 2)          as avg_speed_kmh,
    round(h.min_speed_kmh::numeric, 2)          as min_speed_kmh,
    round(h.avg_free_flow_kmh::numeric, 2)      as avg_free_flow_kmh,
    round(h.avg_congestion_ratio::numeric, 4)   as avg_congestion_ratio,
    round(h.avg_jam_factor::numeric, 2)         as avg_jam_factor,
    round(h.max_jam_factor::numeric, 2)         as max_jam_factor,
    round(h.avg_source_jam_factor::numeric, 2)  as avg_source_jam_factor,
    h.n_closed_readings
from hourly h
join {{ ref('dim_segments') }} s using (segment_id)
