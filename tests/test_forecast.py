import math

import joblib
import numpy as np
import pandas as pd
import pytest

from forecast.features import (
    FEATURES, build_features, lookup_profile, normalise, profile_table, speed_at_offset, with_offsets,
)
from forecast.models import ChangeModel
from forecast.predict import forecast_ahead
from forecast.train import evaluate, train_and_save


def readings_data(days=6, segments=("a", "b"), seed=0):
    rng = np.random.default_rng(seed)
    rows = []
    for d in range(days):
        day = pd.Timestamp("2026-12-01") + pd.Timedelta(days=d)  # a Tuesday
        for i, seg in enumerate(segments):
            free = 30 + 10 * i
            for step in range(16 * 12):
                ts = day + pd.Timedelta(hours=6, minutes=5 * step)
                minutes = ts.hour * 60 + ts.minute
                rush = 12 * math.exp(-((minutes - 480) / 45) ** 2) + 12 * math.exp(-((minutes - 1050) / 45) ** 2)
                speed = round(max(free - rush + rng.normal(0, 0.7), 1.0))
                rows.append({"segment_id": seg, "ts": ts, "speed_kmh": float(speed),
                             "free_flow_speed_kmh": float(free), "jam_factor": round(10 * (1 - speed / free), 2)})
    return pd.DataFrame(rows)


def series(times, speeds=None, seg="x"):
    speeds = speeds or [float(10 + i) for i in range(len(times))]
    return pd.DataFrame({"segment_id": seg, "ts": pd.to_datetime(times), "speed_kmh": speeds,
                         "free_flow_speed_kmh": 30.0, "jam_factor": 2.0})


class TestAlignment:
    def test_nearest_reading_within_tolerance(self):
        df = normalise(series(["2026-12-01 08:00", "2026-12-01 08:05", "2026-12-01 08:11", "2026-12-01 08:30"]))
        ahead, back = speed_at_offset(df, 5).tolist(), speed_at_offset(df, -5).tolist()
        assert ahead[0] == 11.0                        # 08:00 + 5 -> the 08:05 reading
        assert ahead[1] == 12.0                        # 08:05 + 5 = 08:10 -> 08:11 is within 2.5 min
        assert math.isnan(ahead[2]) and math.isnan(ahead[3])  # 08:16 and 08:35: nothing close
        assert math.isnan(back[0]) and back[2] == 11.0          # 08:11 - 5 = 08:06 -> the 08:05 reading

    def test_segments_never_mix(self):
        df = pd.concat([series(["2026-12-01 08:00"]), series(["2026-12-01 08:05"], seg="y")])
        assert with_offsets(df)["target_5"].isna().all()

    def test_utc_timestamps_become_hanoi_local_time(self):
        df = normalise(series(["2026-12-15 09:58"]).assign(ts=pd.Timestamp("2026-12-15 09:58", tz="UTC")))
        assert df["ts"].iloc[0] == pd.Timestamp("2026-12-15 16:58")


class TestFeatures:
    def test_columns_and_target_time(self):
        rows = with_offsets(series(["2026-12-01 07:50", "2026-12-01 07:55", "2026-12-01 08:00"]))
        X = build_features(rows, 30, profile_table(rows))
        assert list(X.columns) == FEATURES
        assert X["target_minute_of_day"].tolist() == [500, 505, 510]   # 08:20, 08:25, 08:30
        assert X["n_lags"].tolist() == [0, 1, 2]

    def test_profile_falls_back_to_segment_then_overall_mean(self):
        profile = profile_table(readings_data(days=1, segments=("a",)))
        got = lookup_profile(profile, ["a", "a", "zzz"], pd.to_datetime(
            ["2026-12-07 08:00", "2026-12-07 03:00", "2026-12-07 08:00"])).tolist()
        assert got[1] == pytest.approx(profile["profile_speed"].mean())   # hour never seen
        assert got[2] == pytest.approx(profile["profile_speed"].mean())   # unknown segment
        assert got[0] != got[1]


def test_change_model_predicts_now_plus_change_and_never_negative():
    class Constant:
        def __init__(self, value):
            self.value = value

        def fit(self, X, y):
            return self

        def predict(self, X):
            return np.full(len(X), self.value)

    X = pd.DataFrame({"speed_now": [10.0, 2.0]})
    assert ChangeModel(Constant(-5.0)).fit(X, [5, 0]).predict(X).tolist() == [5.0, 0.0]


class TestEvaluate:
    def test_report_and_models_beat_no_change_at_30_minutes(self):
        report = evaluate(readings_data(days=6), test_days=2, max_train_rows=None)
        assert report["test_from"] == "2026-12-05"
        assert set(report["horizons"]) == {"5", "10", "30"}
        r30 = report["horizons"]["30"]
        assert set(r30["results"]) == {"persistence", "profile", "linear", "xgboost"}
        assert r30["beats_persistence"]   # rush hours move speed within 30 minutes

    def test_too_little_data_is_refused(self):
        with pytest.raises(ValueError, match="more than"):
            evaluate(readings_data(days=2), test_days=2)


@pytest.fixture(scope="module")
def bundle(tmp_path_factory):
    path = tmp_path_factory.mktemp("model") / "m.joblib"
    train_and_save(readings_data(days=6, segments=("x", "y")), path, test_days=2)
    return joblib.load(path)


def test_saved_bundle_has_one_importable_model_per_horizon(bundle):
    assert set(bundle["models"]) == {5, 10, 30}
    # saved models must reference an importable module, never __main__
    assert all(type(e["model"]).__module__ == "forecast.models" for e in bundle["models"].values())


class TestForecastAhead:
    def test_forecasts_are_relative_to_the_latest_reading(self, bundle):
        recent = series(["2026-12-09 16:45", "2026-12-09 16:50", "2026-12-09 16:55", "2026-12-09 17:00"],
                        [30.0, 28.0, 26.0, 24.0])
        out = forecast_ahead(bundle, recent, now_local=pd.Timestamp("2026-12-09 17:03"))
        assert out["basis"] == "model" and out["updated_at_local"] == "2026-12-09T17:00"
        assert [f["at_local"] for f in out["forecasts"]] == ["2026-12-09T17:05", "2026-12-09T17:10", "2026-12-09T17:30"]
        assert [f["minutes_ahead"] for f in out["forecasts"]] == [5, 10, 30]
        assert out["speed_now_kmh"] == 24.0 and all(f["predicted_speed_kmh"] >= 0 for f in out["forecasts"])

    def test_stale_data_falls_back_to_usual_speed_from_now(self, bundle):
        recent = series(["2026-12-09 08:00"])
        out = forecast_ahead(bundle, recent, now_local=pd.Timestamp("2026-12-09 16:21"))
        assert out["basis"] == "profile"
        assert [f["at_local"] for f in out["forecasts"]] == ["2026-12-09T16:26", "2026-12-09T16:31", "2026-12-09T16:51"]
        usual = lookup_profile(bundle["profile"], ["x"], [pd.Timestamp("2026-12-09 16:26")]).iloc[0]
        assert out["forecasts"][0]["predicted_speed_kmh"] == round(usual, 1)
