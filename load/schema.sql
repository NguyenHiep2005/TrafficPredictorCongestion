

-- Full history: one row per segment per reading (source for dbt models and model training).
CREATE TABLE IF NOT EXISTS traffic_readings (
    segment_id           text         NOT NULL,
    ts                   timestamptz  NOT NULL,   -- when HERE says the data was updated (UTC)
    region               text,
    speed_kmh            numeric(6,2) NOT NULL CHECK (speed_kmh >= 0),
    free_flow_speed_kmh  numeric(6,2) NOT NULL CHECK (free_flow_speed_kmh > 0),
    congestion_ratio     numeric(5,4) NOT NULL CHECK (congestion_ratio BETWEEN 0 AND 1),
    jam_factor           numeric(4,2) NOT NULL CHECK (jam_factor BETWEEN 0 AND 10),  -- ours, derived from the ratio
    source_jam_factor    numeric(4,2),                                               -- HERE's own value
    confidence           numeric(3,2),
    is_closed            boolean      NOT NULL DEFAULT false,
    loaded_at            timestamptz  NOT NULL DEFAULT now(),
    PRIMARY KEY (segment_id, ts)                  -- the upsert key: re-loading never duplicates
);
CREATE INDEX IF NOT EXISTS traffic_readings_ts_idx ON traffic_readings (ts);

-- Newest reading per segment (what an API/dashboard asks: "speed of segment X now").
CREATE TABLE IF NOT EXISTS latest_readings (
    segment_id           text         PRIMARY KEY,
    ts                   timestamptz  NOT NULL,
    region               text,
    speed_kmh            numeric(6,2) NOT NULL,
    free_flow_speed_kmh  numeric(6,2) NOT NULL,
    congestion_ratio     numeric(5,4) NOT NULL,
    jam_factor           numeric(4,2) NOT NULL,
    source_jam_factor    numeric(4,2),
    confidence           numeric(3,2),
    is_closed            boolean      NOT NULL DEFAULT false,
    loaded_at            timestamptz  NOT NULL DEFAULT now()
);

-- Name and shape of each segment (from the raw snapshots), for maps and routing.
-- geometry: list of polylines (one per HERE "link"), each a list of [lat, lng] in driving order.
CREATE TABLE IF NOT EXISTS segment_geometry (
    segment_id   text         PRIMARY KEY,
    region       text,
    name         text,
    length_m     numeric(9,1),
    geometry     jsonb        NOT NULL,
    center_lat   double precision NOT NULL,
    center_lng   double precision NOT NULL,
    updated_at   timestamptz  NOT NULL DEFAULT now()
);

-- Display name: HERE's name, or for the few segments HERE leaves unnamed (ramps,
-- connectors) a name inferred from the named roads they join (load/segments.py).
ALTER TABLE segment_geometry ADD COLUMN IF NOT EXISTS display_name  text;
ALTER TABLE segment_geometry ADD COLUMN IF NOT EXISTS name_inferred boolean NOT NULL DEFAULT false;
