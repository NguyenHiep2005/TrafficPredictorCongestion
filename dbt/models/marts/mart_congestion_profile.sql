-- Typical traffic of each segment by hour of day, weekdays vs weekends.
-- Answers "how congested is segment X usually at 17h on a weekday?" and is the
-- baseline any forecasting model must beat. n_days shows how much data backs each cell.

select
    r.segment_id,
    s.region,
    case when r.is_weekend then 'weekend' else 'weekday' end      as day_type,
    r.local_hour,
    count(distinct r.local_date)                                  as n_days,
    count(*)                                                      as n_readings,
    round(avg(r.speed_kmh)::numeric, 2)                           as avg_speed_kmh,
    round(avg(r.jam_factor)::numeric, 2)                          as avg_jam_factor,
    round(avg(r.is_congested::int)::numeric, 4)                   as congested_share,
    count(distinct r.local_date) >= {{ var("min_days_reliable", 3) }} as is_reliable
from {{ ref('stg_traffic_readings') }} r
join {{ ref('dim_segments') }} s using (segment_id)
group by r.segment_id, s.region, r.is_weekend, r.local_hour
