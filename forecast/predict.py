from __future__ import annotations

import pandas as pd

from forecast.features import build_features, lookup_profile, normalise, with_offsets

STALE_AFTER = pd.Timedelta(minutes=30)


def forecast_ahead(bundle: dict, recent: pd.DataFrame, now_local: pd.Timestamp,
                   stale_after: pd.Timedelta = STALE_AFTER) -> dict:
    recent = normalise(recent)
    segment_id = recent["segment_id"].iloc[-1]
    updated_at = recent["ts"].iloc[-1]
    stale = now_local - updated_at > stale_after
    latest = with_offsets(recent, horizons=()).iloc[[-1]]  # speed now + speeds 5/10/15 minutes earlier

    forecasts = []
    for horizon, entry in sorted(bundle["models"].items()):
        if stale:
            at = now_local.floor("min") + pd.Timedelta(minutes=horizon)
            speed = float(lookup_profile(bundle["profile"], [segment_id], [at]).iloc[0])
        else:
            at = updated_at + pd.Timedelta(minutes=horizon)
            speed = float(entry["model"].predict(build_features(latest, horizon, bundle["profile"]))[0])
        forecasts.append({
            "minutes_ahead": horizon,
            "at_local": at.isoformat(timespec="minutes"),
            "predicted_speed_kmh": None if pd.isna(speed) else round(speed, 1),
        })

    return {
        "segment_id": segment_id,
        "updated_at_local": updated_at.isoformat(timespec="minutes"),
        "speed_now_kmh": float(recent["speed_kmh"].iloc[-1]),
        "free_flow_kmh": float(recent["free_flow_speed_kmh"].iloc[-1]),
        "basis": "profile" if stale else "model",
        "models": {str(h): e["name"] for h, e in bundle["models"].items()},
        "forecasts": forecasts,
        "model_trained_at": bundle["meta"]["trained_at"],
    }
