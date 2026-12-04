"""Win probability for the team in possession, from the game state before the snap."""
from __future__ import annotations

import numpy as np
import pandas as pd
from sklearn.ensemble import HistGradientBoostingClassifier
from sklearn.linear_model import LogisticRegression

STATE = ["score_differential", "game_seconds_remaining", "down", "ydstogo", "yardline_100",
         "posteam_timeouts_remaining", "defteam_timeouts_remaining", "pos_home", "pos_spread"]


def features(d: pd.DataFrame) -> pd.DataFrame:
    t = d.game_seconds_remaining.clip(lower=1)
    f = d[STATE].copy().astype(float)
    f["diff_over_sqrt_t"] = d.score_differential / np.sqrt(t / 60 + 1)      # a lead matters more as time runs out
    f["spread_x_time"] = d.pos_spread * t / 3600                             # the pre-game line fades during the game
    f["field_x_time"] = (100 - d.yardline_100) * (t < 300)
    return f


class WPModel:
    def __init__(self, kind="gbm"):
        self.kind = kind
        self.m = (HistGradientBoostingClassifier(max_iter=300, learning_rate=.08, max_leaf_nodes=31, random_state=0)
                  if kind == "gbm" else LogisticRegression(max_iter=2000))

    def fit(self, d):
        X = features(d)
        if self.kind == "logit":
            self.mu, self.sd = X.mean(), X.std() + 1e-9; X = (X - self.mu) / self.sd
        self.m.fit(X, d.win)
        return self

    def predict(self, d):
        X = features(d)
        if self.kind == "logit":
            X = (X - self.mu) / self.sd
        return self.m.predict_proba(X)[:, 1]
