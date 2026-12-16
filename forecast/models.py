from __future__ import annotations

import numpy as np
import pandas as pd
from sklearn.linear_model import LinearRegression
from sklearn.pipeline import make_pipeline
from sklearn.preprocessing import FunctionTransformer
from xgboost import XGBRegressor


def fill_missing_lags(X: pd.DataFrame) -> pd.DataFrame:
    X = X.copy()
    for col in ("speed_lag5", "speed_lag10", "speed_lag15"):
        X[col] = X[col].fillna(X["speed_now"])
    return X


class ChangeModel:
    def __init__(self, model) -> None:
        self.model = model

    def fit(self, X: pd.DataFrame, y) -> "ChangeModel":
        self.model.fit(X, np.asarray(y, dtype=float) - X["speed_now"].to_numpy())
        return self

    def predict(self, X: pd.DataFrame) -> np.ndarray:
        return np.clip(self.model.predict(X) + X["speed_now"].to_numpy(), 0, None)


def make_model(name: str) -> ChangeModel:
    if name == "linear":
        return ChangeModel(make_pipeline(FunctionTransformer(fill_missing_lags), LinearRegression()))
    if name == "xgboost":
        # absolute-error objective; XGBoost handles the NaN in the lag columns itself
        return ChangeModel(XGBRegressor(
            n_estimators=300, max_depth=7, learning_rate=0.08, subsample=0.8,
            colsample_bytree=0.8, random_state=0, n_jobs=4, objective="reg:absoluteerror",
        ))
    raise ValueError(f"unknown model {name!r}")
