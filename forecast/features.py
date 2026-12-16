from __future__ import annotations

import pandas as pd

LOCAL_TZ = "Asia/Ho_Chi_Minh"
HORIZONS = (5, 10, 30)          # minutes ahead
LAGS = (5, 10, 15)              # minutes back
TOLERANCE = pd.Timedelta(minutes=2.5)

READING_COLUMNS = ["segment_id", "ts", "speed_kmh", "free_flow_speed_kmh", "jam_factor"]

# Model inputs, in order. "target_*" describe the moment being forecast.
FEATURES = [
    "speed_now",              # speed at the reading
    "speed_lag5",             # speed ~5 minutes earlier (NaN if no reading then)
    "speed_lag10",
    "speed_lag15",
    "n_lags",                 # how many of the three earlier speeds exist
    "jam_now",                # jam factor at the reading
    "free_flow",              # free-flow speed of the segment
    "target_minute_of_day",   # local time of the forecast moment, in minutes since midnight
    "target_is_weekend",      # 1 on Saturday / Sunday
    "profile_speed",          # usual speed of this segment at that hour and day type (training data only)
]


def load_readings(conn, days: int | None = None) -> pd.DataFrame:
    where = "" if days is None else f"WHERE ts >= now() - interval '{int(days)} days'"
    with conn.cursor() as cur:
        cur.execute(f"SELECT {', '.join(READING_COLUMNS)} FROM traffic_readings {where}")
        df = pd.DataFrame(cur.fetchall(), columns=READING_COLUMNS)
    return normalise(df)


def normalise(df: pd.DataFrame) -> pd.DataFrame:
    df = df.copy()
    ts = pd.to_datetime(df["ts"])
    if ts.dt.tz is not None:
        ts = ts.dt.tz_convert(LOCAL_TZ).dt.tz_localize(None)
    df["ts"] = ts.astype("datetime64[ns]")
    for col in ("speed_kmh", "free_flow_speed_kmh", "jam_factor"):
        df[col] = df[col].astype(float)
    return df.sort_values(["segment_id", "ts"]).reset_index(drop=True)


def speed_at_offset(readings: pd.DataFrame, minutes: int) -> pd.Series:
    left = readings[["segment_id", "ts"]].reset_index().sort_values("ts")
    right = readings[["segment_id", "ts", "speed_kmh"]].sort_values("ts").copy()
    right["ts"] = right["ts"] - pd.Timedelta(minutes=minutes)
    matched = pd.merge_asof(left, right, on="ts", by="segment_id", tolerance=TOLERANCE, direction="nearest")
    return matched.set_index("index")["speed_kmh"].reindex(readings.index)


def with_offsets(readings: pd.DataFrame, horizons=HORIZONS) -> pd.DataFrame:
    df = normalise(readings)
    for lag in LAGS:
        df[f"speed_lag{lag}"] = speed_at_offset(df, -lag)
    for h in horizons:
        df[f"target_{h}"] = speed_at_offset(df, h)
    return df


def profile_table(readings: pd.DataFrame) -> pd.DataFrame:
    ts = pd.to_datetime(readings["ts"])
    return (
        pd.DataFrame({
            "segment_id": readings["segment_id"].to_numpy(),
            "is_weekend": (ts.dt.day_of_week >= 5).to_numpy(),
            "local_hour": ts.dt.hour.to_numpy(),
            "profile_speed": readings["speed_kmh"].to_numpy(),
        })
        .groupby(["segment_id", "is_weekend", "local_hour"], as_index=False)["profile_speed"].mean()
    )


def lookup_profile(profile: pd.DataFrame, segment_ids, times) -> pd.Series:
    t = pd.to_datetime(pd.Series(list(times)))
    target = pd.DataFrame({
        "segment_id": list(segment_ids),
        "is_weekend": (t.dt.day_of_week >= 5).to_numpy(),
        "local_hour": t.dt.hour.to_numpy(),
    })
    looked_up = target.merge(profile, on=["segment_id", "is_weekend", "local_hour"], how="left")["profile_speed"]
    segment_mean = target["segment_id"].map(profile.groupby("segment_id")["profile_speed"].mean())
    overall = profile["profile_speed"].mean() if len(profile) else float("nan")
    return looked_up.fillna(segment_mean).fillna(overall)


def build_features(rows: pd.DataFrame, horizon: int, profile: pd.DataFrame) -> pd.DataFrame:
    target_time = rows["ts"] + pd.Timedelta(minutes=horizon)
    lags = rows[[f"speed_lag{lag}" for lag in LAGS]]
    return pd.DataFrame({
        "speed_now": rows["speed_kmh"].to_numpy(),
        "speed_lag5": rows["speed_lag5"].to_numpy(),
        "speed_lag10": rows["speed_lag10"].to_numpy(),
        "speed_lag15": rows["speed_lag15"].to_numpy(),
        "n_lags": lags.notna().sum(axis=1).to_numpy(),
        "jam_now": rows["jam_factor"].to_numpy(),
        "free_flow": rows["free_flow_speed_kmh"].to_numpy(),
        "target_minute_of_day": (target_time.dt.hour * 60 + target_time.dt.minute).to_numpy(),
        "target_is_weekend": (target_time.dt.day_of_week >= 5).astype(int).to_numpy(),
        "profile_speed": lookup_profile(profile, rows["segment_id"], target_time).to_numpy(),
    })[FEATURES]
