"""B3: effect of the spread change on model outputs, and a check that /4 restores them.
Usage: python scripts/b3_score_impact.py [models/artifacts/model.pkl]"""
import pickle
import sys

import numpy as np
import pandas as pd

FEATS = ["midprice_returns", "spread_normalized", "order_book_imbalance", "trade_intensity"]
path = sys.argv[1] if len(sys.argv) > 1 else "models/artifacts/model.pkl"
bundle = pickle.load(open(path, "rb"))
model, scaler = bundle["model"], bundle["scaler"]
ref = pd.read_csv("data/challenges/b3_reference_features.csv")
cur = pd.read_csv("data/challenges/b3_current_features.csv")
score = lambda d: model.predict_proba(scaler.transform(d[FEATS]))[:, 1]

s_ref, s_cur = score(ref), score(cur)
fixed = cur.copy()
fixed["spread_normalized"] = fixed["spread_normalized"] / 4
s_fix = score(fixed)

flip = (s_ref >= 0.5) != (s_cur >= 0.5)
print(f"model coefficients: {dict(zip(FEATS, model.coef_[0].round(3)))}")
print(f"spike rate: reference {np.mean(s_ref >= .5):.3f}, current {np.mean(s_cur >= .5):.3f}")
print(f"decisions changed: {flip.sum()} of {len(flip)} "
      f"(alerts lost {np.sum((s_ref >= .5) & (s_cur < .5))}, new alerts {np.sum((s_ref < .5) & (s_cur >= .5))})")
print(f"score change: max {np.abs(s_cur - s_ref).max():.4f}, median {np.median(np.abs(s_cur - s_ref)):.2e}")
print(f"after dividing spread by 4: max difference {np.abs(s_fix - s_ref).max():.2e}, "
      f"decisions changed {np.sum((s_fix >= .5) != (s_ref >= .5))}")
