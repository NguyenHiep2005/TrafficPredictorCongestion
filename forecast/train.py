from __future__ import annotations

import argparse
import json
from datetime import datetime, timezone
from pathlib import Path

import joblib
import numpy as np
import pandas as pd
from forecast.features import FEATURES, HORIZONS, build_features, load_readings, profile_table, with_offsets
from forecast.models import make_model

DEFAULT_MODEL_PATH = Path("models/speed_forecast.joblib")
MAX_TRAIN_ROWS = 600_000  # per horizon; a random sample keeps nightly training to a few minutes


def scores(y_true, y_pred) -> dict[str, float]:
    err = np.asarray(y_pred, dtype=float) - np.asarray(y_true, dtype=float)
    return {"mae_kmh": round(float(np.mean(np.abs(err))), 3), "rmse_kmh": round(float(np.sqrt(np.mean(err**2))), 3)}


def _sample(rows: pd.DataFrame, limit: int | None) -> pd.DataFrame:
    return rows if limit is None or len(rows) <= limit else rows.sample(limit, random_state=0)


def time_split(rows: pd.DataFrame, test_days: int) -> pd.Timestamp:
    days = sorted(rows["ts"].dt.normalize().unique())
    if len(days) <= test_days:
        raise ValueError(f"need more than {test_days} days of data, have {len(days)}")
    return pd.Timestamp(days[-test_days])


def evaluate(readings: pd.DataFrame, test_days: int = 4, horizons=HORIZONS,
             max_train_rows: int | None = MAX_TRAIN_ROWS) -> dict:
    rows = with_offsets(readings, horizons)
    cutoff = time_split(rows, test_days)
    profile = profile_table(rows[rows["ts"] < cutoff])  # only what was known before the test period
    report = {"test_from": str(cutoff.date()), "test_to": str(rows["ts"].max().date()), "horizons": {}}

    for h in horizons:
        target = f"target_{h}"
        usable = rows[rows[target].notna()]
        # a training row must not peek into the test period through its target
        train = _sample(usable[usable["ts"] + pd.Timedelta(minutes=h) < cutoff], max_train_rows)
        test = usable[usable["ts"] >= cutoff]
        X_train, X_test = build_features(train, h, profile), build_features(test, h, profile)
        results = {
            "persistence": scores(test[target], X_test["speed_now"]),
            "profile": scores(test[target], X_test["profile_speed"]),
        }
        for name in ("linear", "xgboost"):
            model = make_model(name).fit(X_train, train[target])
            results[name] = scores(test[target], model.predict(X_test))
        best = min(("linear", "xgboost"), key=lambda n: results[n]["mae_kmh"])
        report["horizons"][str(h)] = {
            "results": results, "best_model": best, "n_train": int(len(train)), "n_test": int(len(test)),
            "beats_persistence": results[best]["mae_kmh"] < results["persistence"]["mae_kmh"],
        }
    return report


def train_and_save(readings: pd.DataFrame, out: Path, test_days: int = 4, horizons=HORIZONS,
                   max_train_rows: int | None = MAX_TRAIN_ROWS) -> dict:
    report = evaluate(readings, test_days, horizons, max_train_rows)

    # refit each horizon's best model on all data, with a profile from all data
    rows = with_offsets(readings, horizons)
    profile = profile_table(rows)
    models = {}
    for h in horizons:
        usable = _sample(rows[rows[f"target_{h}"].notna()], max_train_rows)
        name = report["horizons"][str(h)]["best_model"]
        models[h] = {"name": name, "model": make_model(name).fit(build_features(usable, h, profile), usable[f"target_{h}"])}

    report.update({
        "features": FEATURES,
        "trained_at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
        "data_from": str(rows["ts"].min()),
        "data_to": str(rows["ts"].max()),
        "n_readings": int(len(rows)),
    })
    out.parent.mkdir(parents=True, exist_ok=True)
    joblib.dump({"models": models, "profile": profile, "meta": report}, out)
    out.with_name(out.stem + "_metrics.json").write_text(json.dumps(report, indent=2), encoding="utf-8")
    return report


def print_report(report: dict) -> None:
    print(f"test days {report['test_from']} .. {report['test_to']} (Hanoi time)")
    print(f"{'ahead':<7} {'persistence':>11} {'profile':>8} {'linear':>8} {'xgboost':>8}   MAE km/h, test rows")
    for h, r in report["horizons"].items():
        res = r["results"]
        cells = [f"{res[m]['mae_kmh']:>{w}.3f}" for m, w in (("persistence", 11), ("profile", 8), ("linear", 8), ("xgboost", 8))]
        flag = "" if r["beats_persistence"] else "  WARNING: does not beat persistence"
        print(f"+{h:<3}min {' '.join(cells)}   {r['n_test']:,}  saved: {r['best_model']}{flag}")


def main() -> None:
    parser = argparse.ArgumentParser(description="Train the 5/10/30-minute speed forecasts.")
    parser.add_argument("--test-days", type=int, default=4)
    parser.add_argument("--out", type=Path, default=DEFAULT_MODEL_PATH)
    args = parser.parse_args()

    from load.postgres_loader import connect

    with connect() as conn:
        readings = load_readings(conn)
    report = train_and_save(readings, args.out, args.test_days)
    print_report(report)
    print(f"saved {args.out}")


if __name__ == "__main__":
    main()
