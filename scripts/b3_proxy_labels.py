"""B3: proxy accuracy check. The files carry no labels, but the starter kit defines a
spike label from future volatility (models/train_baseline.py: rolling std of the next 20
midprice_returns >= the 90th percentile). midprice_returns is identical in both files,
so both share one label vector; we compare PR-AUC of the deployed model on each.
Usage: python scripts/b3_proxy_labels.py [models/artifacts/model.pkl]"""
import pickle
import sys

import pandas as pd
from sklearn.metrics import average_precision_score

FEATS = ["midprice_returns", "spread_normalized", "order_book_imbalance", "trade_intensity"]
path = sys.argv[1] if len(sys.argv) > 1 else "models/artifacts/model.pkl"
bundle = pickle.load(open(path, "rb"))
model, scaler = bundle["model"], bundle["scaler"]
ref = pd.read_csv("data/challenges/b3_reference_features.csv")
cur = pd.read_csv("data/challenges/b3_current_features.csv")

future_vol = ref["midprice_returns"].rolling(20).std().shift(-20)
tau = future_vol.quantile(0.90)
ok = future_vol.notna()
y = (future_vol >= tau).astype(int)[ok]
print(f"proxy labels: horizon 20 rows, tau = 90th pct = {tau:.3e}; rows {ok.sum()}, positives {int(y.sum())}")
for name, df in [("reference", ref), ("current", cur)]:
    s = model.predict_proba(scaler.transform(df[FEATS]))[:, 1][ok.values]
    print(f"PR-AUC {name}: {average_precision_score(y, s):.4f}")
print("note: few positives, so this is weak evidence; it does not replace matured labels")
